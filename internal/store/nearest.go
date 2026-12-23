package store

import (
	"context"
	"fmt"
	"math"
	"slices"
	"strings"

	pb "cloud.google.com/go/firestore/apiv1/firestorepb"
	"github.com/jackc/pgx/v5"

	"github.com/omelas-tech/kor/internal/index"
	"github.com/omelas-tech/kor/internal/query"
	"github.com/omelas-tech/kor/internal/value"
	"github.com/omelas-tech/kor/internal/vector"
)

// Vector queries.
//
// runNearestScan is the reference: score every matching document, keep the best.
// runNearestIndexed gives the same answer from an in-memory index, which only
// ever proposes candidates: distances and filters are evaluated on the stored
// documents, in one snapshot. It hands over to the scan whenever it cannot
// prove its result complete.

// neighbour is a scored document.
type neighbour struct {
	name     string
	distance float64
	key      float64 // vector.Key of distance: smaller is nearer
	order    []*pb.Value
	doc      *Doc
}

// nearestList keeps the best q.Limit documents in result order: by distance,
// undefined distances last, ties by the query's own order.
type nearestList struct {
	q *query.Query
	v []neighbour
}

func (l *nearestList) compare(a, b neighbour) int {
	an, bn := math.IsNaN(a.key), math.IsNaN(b.key)
	switch {
	case an != bn:
		if bn {
			return -1
		}
		return 1
	case !an && a.key < b.key:
		return -1
	case !an && a.key > b.key:
		return 1
	}
	return l.q.CompareKeys(a.order, b.order)
}

func (l *nearestList) offer(n neighbour) {
	i, _ := slices.BinarySearchFunc(l.v, n, l.compare)
	limit := int(l.q.Limit)
	if i >= limit {
		return
	}
	if len(l.v) == limit {
		l.v = l.v[:limit-1]
	}
	l.v = slices.Insert(l.v, i, n)
}

// bound is the largest key that could still enter the list.
func (l *nearestList) bound() float64 {
	b := math.Inf(1)
	if t := l.q.Nearest.Threshold; t != nil {
		b = vector.Key(l.q.Nearest.Measure, *t)
	}
	if len(l.v) == int(l.q.Limit) {
		if k := l.v[len(l.v)-1].key; k < b { // false for NaN
			b = k
		}
	}
	return b
}

func (l *nearestList) yield(f func(*Doc) error) error {
	for _, n := range l.v {
		n.doc.Distance = n.distance
		if err := f(n.doc); err != nil {
			if err == ErrStop {
				return nil
			}
			return err
		}
	}
	return nil
}

func (s *Store) runNearest(ctx context.Context, q *query.Query, yield func(*Doc) error) error {
	if q.Limit <= 0 {
		return nil // a count capped at zero
	}
	vi, err := s.vectorIndexFor(ctx, index.VectorDef{
		CollectionID: q.CollectionID, Path: q.Nearest.Path.String(), Dim: len(q.Nearest.Vector)})
	if err != nil {
		return err
	}
	if vi != nil {
		list, err := s.runNearestIndexed(ctx, q, vi)
		if err != nil {
			return err
		}
		if list != nil {
			s.nearestIndexed.Add(1)
			queryPath.WithLabelValues("vector").Inc()
			return list.yield(yield)
		}
	}
	queryPath.WithLabelValues("vector_scan").Inc()
	list, err := s.runNearestScan(ctx, q)
	if err != nil {
		return err
	}
	return list.yield(yield)
}

// IndexedNearestQueries counts vector queries served from an index, so that a
// test can tell a correct index from an unused one.
func (s *Store) IndexedNearestQueries() int64 { return s.nearestIndexed.Load() }

func (s *Store) runNearestScan(ctx context.Context, q *query.Query) (*nearestList, error) {
	where, args, _ := s.narrow(q)
	rows, err := s.Pool.Query(ctx, `SELECT `+docColumns+` FROM documents WHERE `+where, args...)
	if err != nil {
		return nil, fmt.Errorf("store: query: %w", err)
	}
	defer rows.Close()
	list := &nearestList{q: q}
	for rows.Next() {
		doc, err := scanDoc(rows)
		if err != nil {
			return nil, err
		}
		d, ok := q.Nearest.Distance(doc.Fields)
		if !ok || !q.Nearest.Within(d) || !q.Matches(doc.Name, doc.Fields) {
			continue
		}
		list.offer(neighbour{doc.Name, d, vector.Key(q.Nearest.Measure, d), q.OrderKey(doc.Name, doc.Fields), doc})
	}
	return list, rows.Err()
}

// scanInstead is how many candidates are too many to look up by name, for an
// index of n vectors: past it, reading the collection in order is no slower.
func scanInstead(n int) int { return max(4096, n/3) }

// runNearestIndexed returns nil when the query has to be scanned.
func (s *Store) runNearestIndexed(ctx context.Context, q *query.Query, vi *vectorIndex) (*nearestList, error) {
	tx, unpin, err := s.pin(ctx, vi)
	if err != nil || tx == nil {
		return nil, err
	}
	defer func() { _ = tx.Rollback(ctx) }()
	defer unpin()

	limit := int(q.Limit)
	search := vector.Query{Measure: q.Nearest.Measure, Vector: q.Nearest.Vector, K: limit}
	if q.AllDescendants {
		search.Under = &q.Parent
	} else {
		search.Scope = &q.Parent
	}
	_, nameOnly := q.NameOnlyOrder()
	r := &nearestReader{tx: tx, q: q, vi: vi, scored: map[string]*scored{}, needDocs: q.Where != nil || !nameOnly}
	if r.needDocs {
		// Some of the nearest will be filtered out. Asking for more is cheap;
		// asking again is not.
		search.K = max(64, 4*limit)
	}
	where, args, narrowed := s.narrow(q)
	for {
		cands, all := vi.ix.Search(search)
		if len(cands) > scanInstead(vi.ix.Len()) {
			return nil, nil
		}
		if !r.needDocs {
			unpin() // this was the only search
		}
		list, nearer, err := r.read(ctx, cands)
		if err != nil {
			return nil, err
		}
		if list == nil {
			vi.markStale()
			return nil, nil
		}
		// Without filters the candidates always hold the answer. With them,
		// what is known is that every row left out is farther than K rows that
		// were not. If fewer than K are nearer than the last result, no row left
		// out can be either.
		if !r.needDocs || all || nearer < search.K {
			return list, r.fill(ctx, list)
		}
		if narrowed && search.IDs == nil {
			// The filter turned out to be selective: let Postgres name the
			// documents that can pass it, and search only those.
			rows, err := tx.Query(ctx, `SELECT name FROM documents WHERE `+where, args...)
			if err != nil {
				return nil, fmt.Errorf("store: query: %w", err)
			}
			if search.IDs, err = pgx.CollectRows(rows, pgx.RowTo[string]); err != nil {
				return nil, fmt.Errorf("store: query: %w", err)
			}
			if search.IDs == nil {
				search.IDs = []string{} // none, as opposed to no restriction
			}
			continue
		}
		search.K *= 8
	}
}

// scored is what reading a candidate established.
type scored struct {
	key, distance float64
	doc           *Doc // nil until needed
	matches       bool
}

// nearestReader evaluates candidates on the stored documents. It remembers them,
// so a wider search only reads what is new.
type nearestReader struct {
	tx       pgx.Tx
	q        *query.Query
	vi       *vectorIndex
	needDocs bool
	scored   map[string]*scored
}

// read scores candidates, nearest possible first, until none left can enter the
// result. nearer counts those strictly nearer than the result's bound. A nil list
// means a candidate is not what the index says: something changed the tables
// without going through the change feed.
func (r *nearestReader) read(ctx context.Context, cands []vector.Candidate) (list *nearestList, nearer int, err error) {
	list = &nearestList{q: r.q}
	chunk := max(64, int(r.q.Limit))
	read := 0
	for read < len(cands) && cands[read].Lower <= list.bound() {
		part := cands[read:min(len(cands), read+chunk)]
		read += len(part)
		ok, err := r.score(ctx, part)
		if err != nil || !ok {
			return nil, 0, err
		}
		for _, c := range part {
			sc := r.scored[c.ID]
			if sc.key < c.Lower {
				return nil, 0, nil
			}
			if !r.q.Nearest.Within(sc.distance) || !sc.matches {
				continue
			}
			var fields map[string]*pb.Value
			if sc.doc != nil {
				fields = sc.doc.Fields
			}
			list.offer(neighbour{c.ID, sc.distance, sc.key, r.q.OrderKey(c.ID, fields), sc.doc})
		}
	}
	bound := list.bound()
	for _, c := range cands[:read] {
		if r.scored[c.ID].key < bound {
			nearer++
		}
	}
	return list, nearer, nil
}

// score reads the candidates not seen yet. ok is false when one has no vector.
func (r *nearestReader) score(ctx context.Context, cands []vector.Candidate) (ok bool, err error) {
	var names []string
	for _, c := range cands {
		if r.scored[c.ID] == nil {
			names = append(names, c.ID)
		}
	}
	if len(names) == 0 {
		return true, nil
	}
	n := r.q.Nearest
	vecs := make(map[string][]float64, len(names))
	rows, err := r.tx.Query(ctx,
		`SELECT doc_name, data FROM document_vectors WHERE doc_name = ANY($1) AND field_path = $2`,
		names, r.vi.def.Path)
	if err != nil {
		return false, fmt.Errorf("store: read vectors: %w", err)
	}
	defer rows.Close()
	for rows.Next() {
		var name string
		var data []byte
		if err := rows.Scan(&name, &data); err != nil {
			return false, err
		}
		if vecs[name], err = value.VectorComponents(data); err != nil {
			return false, fmt.Errorf("store: document %s: %w", name, err)
		}
	}
	if err := rows.Err(); err != nil {
		return false, err
	}

	var docs map[string]*Doc
	if r.needDocs || len(vecs) < len(names) { // the latter: vectors still inline
		if docs, err = getDocuments(ctx, r.tx, names); err != nil {
			return false, err
		}
	}
	for _, name := range names {
		doc := docs[name]
		sc := &scored{doc: doc, matches: !r.needDocs}
		if x := vecs[name]; len(x) == len(n.Vector) {
			sc.distance = vector.Distance(n.Measure, n.Vector, x)
		} else if doc == nil {
			return false, nil
		} else if sc.distance, ok = n.Distance(doc.Fields); !ok {
			return false, nil
		}
		if r.needDocs {
			if doc == nil {
				return false, nil
			}
			sc.matches = r.q.Matches(name, doc.Fields)
		}
		sc.key = vector.Key(n.Measure, sc.distance)
		r.scored[name] = sc
	}
	return true, nil
}

// fill loads the documents of a result that only its vectors were read for.
func (r *nearestReader) fill(ctx context.Context, list *nearestList) error {
	var names []string
	for _, n := range list.v {
		if n.doc == nil {
			names = append(names, n.name)
		}
	}
	docs, err := getDocuments(ctx, r.tx, names)
	if err != nil {
		return err
	}
	for i := range list.v {
		if n := &list.v[i]; n.doc == nil {
			if n.doc = docs[n.name]; n.doc == nil {
				return fmt.Errorf("store: document %s has a vector but does not exist", n.name)
			}
		}
	}
	return nil
}

// parentOf is the parent path of a stored document's name.
func parentOf(name string) string {
	i := strings.LastIndexByte(name, '/')
	return name[:strings.LastIndexByte(name[:i], '/')]
}
