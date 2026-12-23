package store

import (
	"context"
	"errors"
	"fmt"
	"runtime"
	"strconv"
	"sync"
	"time"

	pb "cloud.google.com/go/firestore/apiv1/firestorepb"
	"github.com/jackc/pgx/v5"

	"github.com/omelas-tech/kor/internal/index"
	"github.com/omelas-tech/kor/internal/value"
	"github.com/omelas-tech/kor/internal/vector"
)

// Vector indexes live in memory. Postgres stays the only source of truth: an
// index is loaded from it once and then follows the change feed, and queries use
// it to choose candidates, never to decide a result.

// feedGrace is how long an index may go without reading the change feed before
// it is loaded again instead. Rows it has not read may have been pruned by then,
// and a pruned row leaves no trace. Prune with a retention well above this.
const feedGrace = 10 * time.Minute

type vectorRegistry struct {
	mu   sync.Mutex
	defs map[index.VectorDef]*vectorIndex
}

// vectorIndex is one loaded index and its position in the change feed.
//
// state is what makes the index usable for exact results. Whoever holds it for
// reading knows the index does not move; opening a snapshot at that point and
// finding no unread change means index and snapshot describe the same moment.
type vectorIndex struct {
	def  index.VectorDef
	path value.FieldPath

	loaded chan struct{} // closed when loading has ended, well or badly
	err    error         // why it failed; read after loaded

	state sync.RWMutex
	ix    *vector.Index
	// cursor is the last change read below the feed's low-water mark. Changes
	// above the mark are read as well, or a commit would stay invisible for as
	// long as any older transaction runs; above remembers those, because the
	// cursor cannot pass them yet.
	cursor Cursor
	above  map[int64]bool
	readAt time.Time

	staleMu sync.Mutex
	stale   bool
}

func (vi *vectorIndex) markStale() {
	vi.staleMu.Lock()
	vi.stale = true
	vi.staleMu.Unlock()
}

// broken reports whether the index has to be loaded again.
func (vi *vectorIndex) broken() bool {
	select {
	case <-vi.loaded:
	default:
		return false
	}
	vi.staleMu.Lock()
	defer vi.staleMu.Unlock()
	return vi.err != nil || vi.stale
}

// RegisterVectorIndexes records definitions. A running kord loads them the next
// time it calls LoadVectorIndexes.
func (s *Store) RegisterVectorIndexes(ctx context.Context, defs []index.VectorDef) error {
	for _, d := range defs {
		if _, err := s.Pool.Exec(ctx,
			`INSERT INTO vector_index_defs (spec) VALUES ($1) ON CONFLICT DO NOTHING`, d.Spec()); err != nil {
			return fmt.Errorf("store: register vector index %s: %w", d.Spec(), err)
		}
	}
	return nil
}

// DropVectorIndex removes a definition. Queries keep working, by scanning.
func (s *Store) DropVectorIndex(ctx context.Context, d index.VectorDef) (bool, error) {
	tag, err := s.Pool.Exec(ctx, `DELETE FROM vector_index_defs WHERE spec = $1`, d.Spec())
	if err != nil {
		return false, fmt.Errorf("store: drop vector index: %w", err)
	}
	return tag.RowsAffected() > 0, nil
}

// ListVectorIndexes returns the registered definitions.
func (s *Store) ListVectorIndexes(ctx context.Context) ([]index.VectorDef, error) {
	rows, err := s.Pool.Query(ctx, `SELECT spec FROM vector_index_defs ORDER BY spec`)
	if err != nil {
		return nil, fmt.Errorf("store: list vector indexes: %w", err)
	}
	specs, err := pgx.CollectRows(rows, pgx.RowTo[string])
	if err != nil {
		return nil, fmt.Errorf("store: list vector indexes: %w", err)
	}
	var out []index.VectorDef
	var bad []string
	for _, spec := range specs {
		if d, ok := index.ParseVectorSpec(spec); ok {
			out = append(out, d)
		} else {
			bad = append(bad, spec)
		}
	}
	if len(bad) > 0 {
		return out, fmt.Errorf("store: vector index definitions could not be parsed and were ignored: %q", bad)
	}
	return out, nil
}

// LoadVectorIndexes brings the loaded indexes in line with the registered
// definitions, starting a background load for each that is new or has to be
// rebuilt. It is meant to be called periodically.
func (s *Store) LoadVectorIndexes(ctx context.Context) error {
	defs, listErr := s.ListVectorIndexes(ctx)
	if defs == nil && listErr != nil {
		return listErr
	}
	want := map[index.VectorDef]bool{}
	for _, d := range defs {
		want[d] = true
	}

	s.vectors.mu.Lock()
	defer s.vectors.mu.Unlock()
	if s.vectors.defs == nil {
		s.vectors.defs = map[index.VectorDef]*vectorIndex{}
	}
	for d := range s.vectors.defs {
		if !want[d] {
			delete(s.vectors.defs, d)
			forgetVectorMetrics(d)
		}
	}
	for d := range want {
		if old := s.vectors.defs[d]; old != nil && !old.broken() {
			continue
		}
		path, err := value.ParseFieldPath(d.Path)
		if err != nil {
			listErr = errors.Join(listErr, fmt.Errorf("store: vector index %s: %w", d.Spec(), err))
			continue
		}
		vi := &vectorIndex{def: d, path: path, loaded: make(chan struct{})}
		s.vectors.defs[d] = vi
		s.background.Add(1)
		go func() {
			defer s.background.Done()
			defer close(vi.loaded)
			if vi.err = s.loadVectorIndex(s.life, vi); vi.err == nil {
				vi.report()
			}
		}()
	}
	return listErr
}

// CatchUpVectorIndexes applies the changes made since the last query or call.
// Queries do this themselves; calling it periodically keeps the first query
// after a burst of writes fast, and keeps the indexes ahead of feed pruning.
func (s *Store) CatchUpVectorIndexes(ctx context.Context) error {
	s.vectors.mu.Lock()
	all := make([]*vectorIndex, 0, len(s.vectors.defs))
	for _, vi := range s.vectors.defs {
		all = append(all, vi)
	}
	s.vectors.mu.Unlock()
	var errs []error
	for _, vi := range all {
		select {
		case <-vi.loaded:
		default:
			continue
		}
		if vi.broken() {
			continue
		}
		if err := s.catchUp(ctx, vi); err != nil {
			errs = append(errs, err)
		}
	}
	return errors.Join(errs...)
}

// vectorIndexFor returns the loaded index that can serve a vector field, waiting
// for a load in progress: scanning instead would read the same vectors, once per
// waiting query. A stale index is loaded again right away; one that failed to
// load is left to the next periodic LoadVectorIndexes.
func (s *Store) vectorIndexFor(ctx context.Context, d index.VectorDef) (*vectorIndex, error) {
	for reloaded := false; ; reloaded = true {
		s.vectors.mu.Lock()
		vi := s.vectors.defs[d]
		s.vectors.mu.Unlock()
		if vi == nil {
			return nil, nil
		}
		select {
		case <-vi.loaded:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
		if !vi.broken() {
			return vi, nil
		}
		if vi.err != nil || reloaded {
			return nil, nil
		}
		if err := s.LoadVectorIndexes(ctx); err != nil {
			return nil, err
		}
	}
}

// snapshot starts a read-only transaction whose statements all see one moment.
func (s *Store) snapshot(ctx context.Context) (pgx.Tx, error) {
	tx, err := s.Pool.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.RepeatableRead, AccessMode: pgx.ReadOnly})
	if err != nil {
		return nil, fmt.Errorf("store: begin snapshot: %w", err)
	}
	return tx, nil
}

func (s *Store) loadVectorIndex(ctx context.Context, vi *vectorIndex) error {
	tx, err := s.snapshot(ctx)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback(ctx) }()

	vi.ix, vi.above = vector.New(vi.def.Dim), map[int64]bool{}
	vi.readAt = time.Now()
	// Everything visible now is in the load, so the feed is followed from here.
	var xid string
	err = tx.QueryRow(ctx, `
		SELECT xid::text, seq FROM changelog
		WHERE xid < pg_snapshot_xmin(pg_current_snapshot())
		ORDER BY xid DESC, seq DESC LIMIT 1`).Scan(&xid, &vi.cursor.Seq)
	if err != nil && err != pgx.ErrNoRows {
		return fmt.Errorf("store: load vector index: %w", err)
	}
	if err == nil {
		if vi.cursor.XID, err = strconv.ParseUint(xid, 10, 64); err != nil {
			return fmt.Errorf("store: load vector index: %w", err)
		}
	}
	unread, err := vi.unread(ctx, tx)
	if err != nil {
		return err
	}
	for _, c := range unread {
		vi.above[c.seq] = true
	}

	// Reading is serial; quantizing is not.
	type item struct {
		name string
		data []byte
	}
	items := make(chan item, 256)
	var wg sync.WaitGroup
	var once sync.Once
	var bad error
	for range max(1, min(4, runtime.GOMAXPROCS(0)/2)) {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for it := range items {
				x, err := value.VectorComponents(it.data)
				if err != nil {
					once.Do(func() { bad = fmt.Errorf("store: document %s: %w", it.name, err) })
				} else if len(x) == vi.def.Dim {
					vi.ix.Upsert(it.name, parentOf(it.name), x)
				}
			}
		}()
	}
	rows, err := tx.Query(ctx,
		`SELECT doc_name, data FROM document_vectors WHERE collection_id = $1 AND field_path = $2`,
		vi.def.CollectionID, vi.def.Path)
	if err == nil {
		for rows.Next() {
			var it item
			if err = rows.Scan(&it.name, &it.data); err != nil {
				break
			}
			items <- it
		}
		rows.Close()
		err = errors.Join(err, rows.Err())
	}
	close(items)
	wg.Wait()
	if err = errors.Join(err, bad); err != nil {
		return fmt.Errorf("store: load vector index: %w", err)
	}

	// Documents from before migration 0006 that nobody has written since.
	probe, err := value.ContainmentJSON(append(vi.path[:len(vi.path):len(vi.path)], "__type__"),
		&pb.Value{ValueType: &pb.Value_StringValue{StringValue: "__vector__"}})
	if err != nil {
		return err
	}
	rows, err = tx.Query(ctx,
		`SELECT `+docColumns+` FROM documents WHERE collection_id = $1 AND data @> $2`, vi.def.CollectionID, probe)
	if err != nil {
		return fmt.Errorf("store: load vector index: %w", err)
	}
	defer rows.Close()
	for rows.Next() {
		doc, err := scanDoc(rows)
		if err != nil {
			return err
		}
		vi.put(doc.Name, doc)
	}
	return rows.Err()
}

// put stores what a document now holds, which may be nothing. doc is nil when it
// does not exist.
func (vi *vectorIndex) put(name string, doc *Doc) {
	if doc != nil {
		if v, ok := value.GetField(doc.Fields, vi.path); ok {
			if x, ok := value.Vector(v); ok && len(x) == vi.def.Dim {
				vi.ix.Upsert(name, parentOf(name), x)
				return
			}
		}
	}
	vi.ix.Delete(name)
}

type feedRow struct {
	seq     int64
	xid     uint64
	name    string
	settled bool // below the low-water mark
}

// unread returns the changes visible in tx that the index has not applied.
func (vi *vectorIndex) unread(ctx context.Context, tx pgx.Tx) ([]feedRow, error) {
	rows, err := tx.Query(ctx, `
		SELECT seq, xid::text, doc_name, xid < pg_snapshot_xmin(pg_current_snapshot())
		FROM changelog
		WHERE collection_id = $1 AND (xid, seq) > ($2::text::xid8, $3::bigint)
		ORDER BY xid, seq`,
		vi.def.CollectionID, strconv.FormatUint(vi.cursor.XID, 10), vi.cursor.Seq)
	if err != nil {
		return nil, fmt.Errorf("store: read changes for vector index: %w", err)
	}
	defer rows.Close()
	var out []feedRow
	for rows.Next() {
		var r feedRow
		var xid string
		if err := rows.Scan(&r.seq, &xid, &r.name, &r.settled); err != nil {
			return nil, err
		}
		if vi.above[r.seq] {
			continue
		}
		if r.xid, err = strconv.ParseUint(xid, 10, 64); err != nil {
			return nil, err
		}
		out = append(out, r)
	}
	return out, rows.Err()
}

// apply makes the index equal to tx. The caller holds state for writing.
func (s *Store) apply(ctx context.Context, tx pgx.Tx, vi *vectorIndex, changes []feedRow) error {
	const batch = 500
	seen := map[string]bool{}
	var names []string
	for _, c := range changes {
		if !seen[c.name] {
			seen[c.name] = true
			names = append(names, c.name)
		}
	}
	for len(names) > 0 {
		part := names[:min(batch, len(names))]
		names = names[len(part):]
		docs, err := getDocuments(ctx, tx, part)
		if err != nil {
			return err
		}
		for _, n := range part {
			vi.put(n, docs[n])
		}
	}
	// Only now: a failure above leaves the position alone and the same changes
	// are applied again, which is harmless.
	for _, c := range changes {
		if c.settled {
			vi.cursor = Cursor{XID: c.xid, Seq: c.seq}
		} else {
			vi.above[c.seq] = true
		}
	}
	return nil
}

// settle moves the cursor over changes that were applied while they were still
// above the low-water mark, so that above does not grow. The caller holds state
// for writing.
func (vi *vectorIndex) settle(ctx context.Context, tx pgx.Tx) error {
	if len(vi.above) == 0 {
		return nil
	}
	var xid string
	var seq int64
	err := tx.QueryRow(ctx, `
		SELECT xid::text, seq FROM changelog
		WHERE collection_id = $1 AND (xid, seq) > ($2::text::xid8, $3::bigint)
		  AND xid < pg_snapshot_xmin(pg_current_snapshot())
		ORDER BY xid DESC, seq DESC LIMIT 1`,
		vi.def.CollectionID, strconv.FormatUint(vi.cursor.XID, 10), vi.cursor.Seq).Scan(&xid, &seq)
	switch {
	case err == pgx.ErrNoRows: // apply may have moved the cursor already
	case err != nil:
		return fmt.Errorf("store: settle vector index: %w", err)
	default:
		x, err := strconv.ParseUint(xid, 10, 64)
		if err != nil {
			return err
		}
		vi.cursor = Cursor{XID: x, Seq: seq}
	}
	rows, err := tx.Query(ctx, `
		SELECT seq FROM changelog
		WHERE collection_id = $1 AND (xid, seq) > ($2::text::xid8, $3::bigint)`,
		vi.def.CollectionID, strconv.FormatUint(vi.cursor.XID, 10), vi.cursor.Seq)
	if err != nil {
		return fmt.Errorf("store: settle vector index: %w", err)
	}
	later, err := pgx.CollectRows(rows, pgx.RowTo[int64])
	if err != nil {
		return err
	}
	above := make(map[int64]bool, len(later))
	for _, seq := range later {
		if vi.above[seq] {
			above[seq] = true
		}
	}
	vi.above = above
	return nil
}

// catchUp applies every change visible now.
func (s *Store) catchUp(ctx context.Context, vi *vectorIndex) error {
	vi.state.Lock()
	defer vi.state.Unlock()
	tx, err := s.snapshot(ctx)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback(ctx) }()
	return s.catchUpIn(ctx, tx, vi)
}

func (s *Store) catchUpIn(ctx context.Context, tx pgx.Tx, vi *vectorIndex) error {
	now := time.Now()
	if now.Sub(vi.readAt) > feedGrace {
		vi.markStale()
		return nil
	}
	changes, err := vi.unread(ctx, tx)
	if err != nil {
		return err
	}
	if err := s.apply(ctx, tx, vi, changes); err != nil {
		return err
	}
	if err := vi.settle(ctx, tx); err != nil {
		return err
	}
	vi.readAt = now
	if len(changes) > 0 {
		vi.report()
	}
	return nil
}

// pin returns a snapshot that the index matches exactly, and a function that
// lets the index move again. The transaction outlives the pin and has to be
// rolled back separately. A nil transaction means the index cannot be used.
func (s *Store) pin(ctx context.Context, vi *vectorIndex) (tx pgx.Tx, unpin func(), err error) {
	// Usually nothing has changed and readers share the index. After a few
	// losses against a steady stream of writes, take it exclusively.
	for attempt := range 4 {
		exclusive := attempt == 3
		if exclusive {
			vi.state.Lock()
			unpin = sync.OnceFunc(vi.state.Unlock)
		} else {
			vi.state.RLock()
			unpin = sync.OnceFunc(vi.state.RUnlock)
		}
		if tx, err = s.snapshot(ctx); err != nil {
			unpin()
			return nil, nil, err
		}
		if exclusive {
			err = s.catchUpIn(ctx, tx, vi)
			if err == nil && !vi.broken() {
				return tx, unpin, nil
			}
		} else {
			var changes []feedRow
			fresh := time.Since(vi.readAt) <= feedGrace
			if changes, err = vi.unread(ctx, tx); err == nil && len(changes) == 0 && fresh {
				return tx, unpin, nil
			}
		}
		_ = tx.Rollback(ctx)
		unpin()
		if err != nil {
			return nil, nil, err
		}
		if vi.broken() {
			return nil, nil, nil
		}
		if !exclusive {
			if err := s.catchUp(ctx, vi); err != nil {
				return nil, nil, err
			}
		}
	}
	return nil, nil, nil
}

func (vi *vectorIndex) report() {
	l := []string{vi.def.CollectionID, vi.def.Path, strconv.Itoa(vi.def.Dim)}
	vectorIndexRows.WithLabelValues(l...).Set(float64(vi.ix.Len()))
	vectorIndexBytes.WithLabelValues(l...).Set(float64(vi.ix.Bytes()))
}

func forgetVectorMetrics(d index.VectorDef) {
	l := []string{d.CollectionID, d.Path, strconv.Itoa(d.Dim)}
	vectorIndexRows.DeleteLabelValues(l...)
	vectorIndexBytes.DeleteLabelValues(l...)
}
