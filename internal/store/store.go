// Package store is Kor's PostgreSQL persistence layer.
package store

import (
	"context"
	"embed"
	"fmt"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	pb "cloud.google.com/go/firestore/apiv1/firestorepb"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	"github.com/omelas-tech/kor/internal/value"
	"github.com/omelas-tech/kor/internal/writes"
)

//go:embed migrations/*.sql
var migrationsFS embed.FS

// Store wraps a Postgres pool holding Kor's document data.
type Store struct {
	Pool    *pgxpool.Pool
	txns    txnRegistry
	indexes indexRegistry
	// indexedQueries counts queries served from index_entries. See
	// IndexedQueries: registered and actually-used are different claims.
	indexedQueries atomic.Int64
	// indexedMerged counts index-served queries that had to merge several
	// ranges (an `in` filter). Separate because "an index was used" and "the
	// merge path was exercised" are different claims.
	indexedMerged atomic.Int64
	// indexedContains counts index-served queries whose definition fans a
	// document out per array element.
	indexedContains atomic.Int64
	// nearestIndexed counts vector queries served from a vector index.
	nearestIndexed atomic.Int64
	// feedImages is the set of collections whose change-feed rows carry
	// before/after documents (see RegisterFeedImages). nil = none.
	feedImages atomic.Pointer[map[string]bool]
	vectors    vectorRegistry
	// life ends when the store closes, and background counts the goroutines
	// that have to stop before the pool can.
	life       context.Context
	end        context.CancelFunc
	background sync.WaitGroup
}

// Doc is a stored document.
type Doc struct {
	Name       string
	Fields     map[string]*pb.Value
	CreateTime time.Time
	UpdateTime time.Time

	// Distance is set on the results of a vector query.
	Distance float64

	vectors int // how many of its vectors are in document_vectors
}

// docColumns is the select list scanDocs and scanDoc read. The vectors come
// from the same statement as the JSON that refers to them, so both belong to one
// snapshot; a second query could pair a document with another version's vectors.
//
// FOR UPDATE does not extend that to a statement that waited for a row lock:
// Postgres re-reads the locked row but not the subquery. applyCommit is safe
// because its advisory locks have already serialized writers of the document.
const docColumns = `name, data, create_time, update_time,
	CASE WHEN has_vectors THEN ARRAY(
		SELECT v.data FROM document_vectors v WHERE v.doc_name = documents.name ORDER BY v.ord) END`

// Open connects, applies migrations, and returns the store.
func Open(ctx context.Context, dsn string) (*Store, error) {
	cfg, err := pgxpool.ParseConfig(dsn)
	if err != nil {
		return nil, fmt.Errorf("store: parse dsn: %w", err)
	}
	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		return nil, fmt.Errorf("store: connect: %w", err)
	}
	s := &Store{Pool: pool}
	s.life, s.end = context.WithCancel(context.Background())
	if err := s.migrate(ctx); err != nil {
		pool.Close()
		return nil, err
	}
	if _, err := s.LoadFeedImages(ctx); err != nil {
		pool.Close()
		return nil, err
	}
	return s, nil
}

func (s *Store) Close() {
	s.end()
	s.background.Wait()
	s.Pool.Close()
}

func (s *Store) migrate(ctx context.Context) error {
	_, err := s.Pool.Exec(ctx, `CREATE TABLE IF NOT EXISTS schema_migrations (
		version int PRIMARY KEY, applied_at timestamptz NOT NULL DEFAULT now())`)
	if err != nil {
		return fmt.Errorf("store: init migrations table: %w", err)
	}
	entries, err := migrationsFS.ReadDir("migrations")
	if err != nil {
		return err
	}
	names := make([]string, 0, len(entries))
	for _, e := range entries {
		names = append(names, e.Name())
	}
	sort.Strings(names)
	for i, name := range names {
		version := i + 1
		var exists bool
		if err := s.Pool.QueryRow(ctx,
			`SELECT EXISTS(SELECT 1 FROM schema_migrations WHERE version=$1)`, version).Scan(&exists); err != nil {
			return err
		}
		if exists {
			continue
		}
		sql, err := migrationsFS.ReadFile("migrations/" + name)
		if err != nil {
			return err
		}
		tx, err := s.Pool.Begin(ctx)
		if err != nil {
			return err
		}
		if _, err := tx.Exec(ctx, string(sql)); err != nil {
			_ = tx.Rollback(ctx)
			return fmt.Errorf("store: migration %s: %w", name, err)
		}
		if _, err := tx.Exec(ctx, `INSERT INTO schema_migrations (version) VALUES ($1)`, version); err != nil {
			_ = tx.Rollback(ctx)
			return err
		}
		if err := tx.Commit(ctx); err != nil {
			return err
		}
	}
	return nil
}

// DocPath is a parsed document resource name.
type DocPath struct {
	Name         string // full resource name
	ParentPath   string // resource name of the parent (database root or parent document)
	CollectionID string
	DocID        string
}

// ParseDocumentName validates and splits a document resource name of the form
// projects/{p}/databases/{d}/documents/{coll}/{doc}(/{coll}/{doc})*.
func ParseDocumentName(name string) (DocPath, error) {
	segs := strings.Split(name, "/")
	if len(segs) < 7 || segs[0] != "projects" || segs[2] != "databases" || segs[4] != "documents" {
		return DocPath{}, status.Errorf(codes.InvalidArgument, "invalid document name %q", name)
	}
	rel := segs[5:]
	if len(rel)%2 != 0 {
		return DocPath{}, status.Errorf(codes.InvalidArgument, "document name %q refers to a collection", name)
	}
	for _, s := range rel {
		if s == "" {
			return DocPath{}, status.Errorf(codes.InvalidArgument, "document name %q has empty segment", name)
		}
	}
	parent := strings.Join(segs[:len(segs)-2], "/")
	return DocPath{
		Name:         name,
		ParentPath:   parent,
		CollectionID: segs[len(segs)-2],
		DocID:        segs[len(segs)-1],
	}, nil
}

// GetDocuments fetches the named documents. Missing names are simply absent
// from the result map.
func (s *Store) GetDocuments(ctx context.Context, names []string) (map[string]*Doc, error) {
	return getDocuments(ctx, s.Pool, names)
}

// querier is a pool or a transaction.
type querier interface {
	Query(ctx context.Context, sql string, args ...any) (pgx.Rows, error)
}

func getDocuments(ctx context.Context, db querier, names []string) (map[string]*Doc, error) {
	if len(names) == 0 {
		return map[string]*Doc{}, nil
	}
	rows, err := db.Query(ctx,
		`SELECT `+docColumns+` FROM documents WHERE name = ANY($1)`, names)
	if err != nil {
		return nil, fmt.Errorf("store: get documents: %w", err)
	}
	defer rows.Close()
	return scanDocs(rows)
}

func scanDocs(rows pgx.Rows) (map[string]*Doc, error) {
	defer rows.Close()
	out := map[string]*Doc{}
	for rows.Next() {
		doc, err := scanDoc(rows)
		if err != nil {
			return nil, err
		}
		out[doc.Name] = doc
	}
	return out, rows.Err()
}

// Commit applies a list of writes atomically and returns their results plus
// the commit time. Writes apply in order; later writes in the same commit
// observe the effects of earlier ones (required by SDKs that pair an update
// with a separate transform write for the same document).
func (s *Store) Commit(ctx context.Context, ws []*pb.Write) ([]*pb.WriteResult, time.Time, error) {
	return s.applyCommit(ctx, ws, nil, nil, nil)
}

// CommitGuarded is Commit with a guard that may veto the batch (security
// rules). The guard runs inside the commit's transaction, after the writes
// are applied in memory and before anything persists.
func (s *Store) CommitGuarded(ctx context.Context, ws []*pb.Write, guard Guard) ([]*pb.WriteResult, time.Time, error) {
	return s.applyCommit(ctx, ws, nil, nil, guard)
}

// GuardDoc is one document a commit touches. Before and After are nil when
// the document does not exist on that side of the commit.
type GuardDoc struct {
	Name          string
	Before, After *Doc
}

// GuardReader reads other documents for a guard: Get as committed before
// this batch, GetAfter as the batch would leave them. Both run inside the
// commit's transaction. nil means the document does not exist.
type GuardReader interface {
	Get(ctx context.Context, name string) (*Doc, error)
	GetAfter(ctx context.Context, name string) (*Doc, error)
}

// Guard decides a commit; a non-nil error aborts it and is returned as is.
type Guard func(ctx context.Context, commitTime time.Time, docs []GuardDoc, r GuardReader) error

type guardReader struct {
	tx     pgx.Tx
	states map[string]*writes.DocState
}

func (g *guardReader) Get(ctx context.Context, name string) (*Doc, error) {
	rows, err := g.tx.Query(ctx, `SELECT `+docColumns+` FROM documents WHERE name = $1`, name)
	if err != nil {
		return nil, fmt.Errorf("store: guard read %s: %w", name, err)
	}
	docs, err := scanDocs(rows)
	if err != nil {
		return nil, err
	}
	return docs[name], nil
}

func (g *guardReader) GetAfter(ctx context.Context, name string) (*Doc, error) {
	if st, ok := g.states[name]; ok {
		return stateDoc(st), nil
	}
	return g.Get(ctx, name)
}

func stateDoc(st *writes.DocState) *Doc {
	if !st.Exists {
		return nil
	}
	return &Doc{Name: st.Name, Fields: st.Fields, CreateTime: st.CreateTime, UpdateTime: st.UpdateTime}
}

// applyCommit is the shared core of Commit and CommitTxn: lock the union of
// write targets and extraLocks in canonical order, verify recorded read
// versions (ABORTED on drift), apply writes, persist.
func (s *Store) applyCommit(ctx context.Context, ws []*pb.Write, extraLocks []string, verify map[string]time.Time, guard Guard) ([]*pb.WriteResult, time.Time, error) {
	commitTime := time.Now().UTC().Truncate(time.Microsecond)

	// Collect and lock target documents in canonical order (deadlock safety).
	targets := make([]string, 0, len(ws))
	paths := map[string]DocPath{}
	for _, w := range ws {
		name, err := writes.TargetName(w)
		if err != nil {
			return nil, time.Time{}, err
		}
		if _, seen := paths[name]; !seen {
			p, err := ParseDocumentName(name)
			if err != nil {
				return nil, time.Time{}, err
			}
			paths[name] = p
			targets = append(targets, name)
		}
	}
	lockSet := append([]string(nil), targets...)
	for _, name := range extraLocks {
		if _, isTarget := paths[name]; !isTarget {
			lockSet = append(lockSet, name)
		}
	}
	sort.Strings(targets)
	sort.Strings(lockSet)

	tx, err := s.Pool.Begin(ctx)
	if err != nil {
		return nil, time.Time{}, fmt.Errorf("store: begin: %w", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()

	// Row locks (FOR UPDATE) cannot cover documents that do not exist yet, so
	// concurrent creates of the same name would race past version checks and
	// preconditions. Transaction-scoped advisory locks on the (sorted) name
	// set serialize commits touching the same documents, present or not.
	if len(lockSet) > 0 {
		if _, err := tx.Exec(ctx,
			`SELECT pg_advisory_xact_lock(hashtext(n)) FROM unnest($1::text[]) AS n`, lockSet); err != nil {
			return nil, time.Time{}, fmt.Errorf("store: advisory locks: %w", err)
		}
	}

	states := map[string]*writes.DocState{}
	rows, err := tx.Query(ctx,
		`SELECT `+docColumns+` FROM documents WHERE name = ANY($1) FOR UPDATE`, lockSet)
	if err != nil {
		return nil, time.Time{}, fmt.Errorf("store: lock documents: %w", err)
	}
	existing, err := scanDocs(rows)
	if err != nil {
		return nil, time.Time{}, err
	}

	// Optimistic-transaction validation: every read version must be unchanged
	// between the transactional read and this commit.
	for name, want := range verify {
		var current time.Time
		if doc, ok := existing[name]; ok {
			current = doc.UpdateTime
		}
		if !current.Equal(want) {
			return nil, time.Time{}, status.Errorf(codes.Aborted,
				"transaction contention on %s: read version %v, current %v", name, want, current)
		}
	}
	for _, name := range targets {
		if doc, ok := existing[name]; ok {
			states[name] = &writes.DocState{
				Name: name, Exists: true, Fields: doc.Fields,
				CreateTime: doc.CreateTime, UpdateTime: doc.UpdateTime,
			}
		} else {
			states[name] = &writes.DocState{Name: name}
		}
	}

	// Before-images for collections that capture them, taken before any write
	// applies: writes.Apply mutates the state in place.
	befores := map[string]*pb.Document{}
	for _, name := range targets {
		if !s.capturesImages(paths[name].CollectionID) {
			continue
		}
		if doc, ok := existing[name]; ok {
			// Clone: the write state below shares doc.Fields, and Apply may
			// mutate it in place — which would turn this into the after-image.
			befores[name] = proto.Clone(imageOf(name, true, doc.Fields, doc.CreateTime, doc.UpdateTime)).(*pb.Document)
		}
	}
	imagesFor := func(name string, st *writes.DocState) *changeImages {
		if !s.capturesImages(paths[name].CollectionID) {
			return nil
		}
		return &changeImages{
			before: befores[name],
			after:  imageOf(name, st.Exists, st.Fields, st.CreateTime, st.UpdateTime),
		}
	}

	// The guard's before-state, deep-copied for the same reason as the images.
	var guardBefore map[string]*Doc
	if guard != nil {
		guardBefore = make(map[string]*Doc, len(targets))
		for _, name := range targets {
			if doc, ok := existing[name]; ok {
				img := proto.Clone(imageOf(name, true, doc.Fields, doc.CreateTime, doc.UpdateTime)).(*pb.Document)
				guardBefore[name] = &Doc{Name: name, Fields: img.GetFields(), CreateTime: doc.CreateTime, UpdateTime: doc.UpdateTime}
			}
		}
	}

	results := make([]*pb.WriteResult, 0, len(ws))
	for _, w := range ws {
		name, _ := writes.TargetName(w)
		res, err := writes.Apply(states[name], w, commitTime)
		if err != nil {
			return nil, time.Time{}, err
		}
		results = append(results, res)
	}

	if guard != nil {
		gds := make([]GuardDoc, 0, len(targets))
		for _, name := range targets {
			gds = append(gds, GuardDoc{Name: name, Before: guardBefore[name], After: stateDoc(states[name])})
		}
		if err := guard(ctx, commitTime, gds, &guardReader{tx: tx, states: states}); err != nil {
			return nil, time.Time{}, err
		}
	}

	for _, name := range targets {
		st := states[name]
		if !st.Dirty {
			continue
		}
		if st.Exists {
			if err := value.CheckVectors(st.Fields); err != nil {
				return nil, time.Time{}, status.Errorf(codes.InvalidArgument, "document %s: %v", name, err)
			}
			data, vecs, err := value.SplitFields(st.Fields)
			if err != nil {
				return nil, time.Time{}, status.Errorf(codes.InvalidArgument, "document %s: %v", name, err)
			}
			p := paths[name]
			if _, err := tx.Exec(ctx, `
				INSERT INTO documents (name, parent_path, collection_id, doc_id, data, create_time, update_time, has_vectors)
				VALUES ($1, $2, $3, $4, $5, $6, $7, $8)
				ON CONFLICT (name) DO UPDATE SET data = $5, update_time = $7, has_vectors = $8`,
				name, p.ParentPath, p.CollectionID, p.DocID, data, st.CreateTime, st.UpdateTime, len(vecs) > 0); err != nil {
				return nil, time.Time{}, fmt.Errorf("store: upsert %s: %w", name, err)
			}
			stored := 0
			if doc, ok := existing[name]; ok {
				stored = doc.vectors
			}
			if err := writeVectors(ctx, tx, name, p.CollectionID, vecs, stored); err != nil {
				return nil, time.Time{}, err
			}
			if _, err := tx.Exec(ctx, `
				INSERT INTO collections (parent_path, collection_id) VALUES ($1, $2)
				ON CONFLICT DO NOTHING`, p.ParentPath, p.CollectionID); err != nil {
				return nil, time.Time{}, fmt.Errorf("store: register collection: %w", err)
			}
			if err := s.refreshIndexEntries(ctx, tx, name, p.CollectionID, st.Fields, false); err != nil {
				return nil, time.Time{}, err
			}
			if err := appendChange(ctx, tx, name, p.CollectionID, "write", imagesFor(name, st)); err != nil {
				return nil, time.Time{}, err
			}
		} else {
			if _, err := tx.Exec(ctx, `DELETE FROM documents WHERE name = $1`, name); err != nil {
				return nil, time.Time{}, fmt.Errorf("store: delete %s: %w", name, err)
			}
			if err := s.refreshIndexEntries(ctx, tx, name, paths[name].CollectionID, nil, true); err != nil {
				return nil, time.Time{}, err
			}
			if err := appendChange(ctx, tx, name, paths[name].CollectionID, "delete", imagesFor(name, st)); err != nil {
				return nil, time.Time{}, err
			}
		}
	}

	if err := tx.Commit(ctx); err != nil {
		return nil, time.Time{}, fmt.Errorf("store: commit: %w", err)
	}
	return results, commitTime, nil
}
