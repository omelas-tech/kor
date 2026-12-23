package store

import (
	"context"
	"fmt"
	"math"
	"math/rand/v2"
	"os"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	pb "cloud.google.com/go/firestore/apiv1/firestorepb"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/wrapperspb"

	"github.com/omelas-tech/kor/internal/index"
	"github.com/omelas-tech/kor/internal/query"
	"github.com/omelas-tech/kor/internal/value"
)

const (
	euclidean = pb.StructuredQuery_FindNearest_EUCLIDEAN
	cosine    = pb.StructuredQuery_FindNearest_COSINE
	dotProd   = pb.StructuredQuery_FindNearest_DOT_PRODUCT
)

func loadVectorIndex(t testing.TB, s *Store, coll, path string, dim int) *vectorIndex {
	t.Helper()
	ctx := context.Background()
	d := index.VectorDef{CollectionID: coll, Path: path, Dim: dim}
	if err := s.RegisterVectorIndexes(ctx, []index.VectorDef{d}); err != nil {
		t.Fatal(err)
	}
	if err := s.LoadVectorIndexes(ctx); err != nil {
		t.Fatal(err)
	}
	vi, err := s.vectorIndexFor(ctx, d)
	if err != nil || vi == nil {
		t.Fatalf("index did not load: %v", err)
	}
	return vi
}

type nearestSpec struct {
	parent    string
	coll      string
	group     bool
	field     string
	q         []float64
	limit     int32
	measure   pb.StructuredQuery_FindNearest_DistanceMeasure
	threshold *float64
	where     *pb.StructuredQuery_Filter
	order     []*pb.StructuredQuery_Order
}

func (n nearestSpec) parse(t testing.TB) *query.Query {
	t.Helper()
	fn := &pb.StructuredQuery_FindNearest{
		VectorField: &pb.StructuredQuery_FieldReference{FieldPath: n.field},
		QueryVector: vec(n.q...), DistanceMeasure: n.measure, Limit: wrapperspb.Int32(n.limit),
	}
	if n.threshold != nil {
		fn.DistanceThreshold = wrapperspb.Double(*n.threshold)
	}
	parent := n.parent
	if parent == "" {
		parent = vecParent
	}
	q, err := query.Parse(parent, &pb.StructuredQuery{
		From:  []*pb.StructuredQuery_CollectionSelector{{CollectionId: n.coll, AllDescendants: n.group}},
		Where: n.where, OrderBy: n.order, FindNearest: fn,
	})
	if err != nil {
		t.Fatal(err)
	}
	return q
}

func showNearest(l *nearestList) string {
	var b strings.Builder
	for _, n := range l.v {
		fmt.Fprintf(&b, "%s=%v ", strings.TrimPrefix(n.name, vecParent), n.distance)
	}
	return b.String()
}

func fieldFilter(field string, op pb.StructuredQuery_FieldFilter_Operator, v *pb.Value) *pb.StructuredQuery_Filter {
	return &pb.StructuredQuery_Filter{FilterType: &pb.StructuredQuery_Filter_FieldFilter{
		FieldFilter: &pb.StructuredQuery_FieldFilter{Field: &pb.StructuredQuery_FieldReference{FieldPath: field}, Op: op, Value: v}}}
}

func composite(op pb.StructuredQuery_CompositeFilter_Operator, fs ...*pb.StructuredQuery_Filter) *pb.StructuredQuery_Filter {
	return &pb.StructuredQuery_Filter{FilterType: &pb.StructuredQuery_Filter_CompositeFilter{
		CompositeFilter: &pb.StructuredQuery_CompositeFilter{Op: op, Filters: fs}}}
}

// The index must give the scan's answer for every shape of query, in every kind
// of data, including rows it cannot bound and documents it does not hold.
func TestIndexedNearestEqualsScan(t *testing.T) {
	s := openStore(t)
	ctx := context.Background()
	seed := uint64(7)
	if v := os.Getenv("KOR_FUZZ_SEED"); v != "" {
		fmt.Sscan(v, &seed)
	}
	t.Logf("seed %d (KOR_FUZZ_SEED reproduces)", seed)
	r := rand.New(rand.NewPCG(seed, 7))
	const dim = 24
	centres := make([][]float64, 12)
	randomVec := func() []float64 {
		x := make([]float64, dim)
		for i := range x {
			x[i] = r.NormFloat64()
		}
		return x
	}
	for i := range centres {
		centres[i] = randomVec()
	}
	near := func() []float64 {
		x := slices.Clone(centres[r.IntN(len(centres))])
		if r.IntN(4) != 0 { // the rest are exact duplicates, so ties are common
			for i := range x {
				x[i] += 0.3 * r.NormFloat64()
			}
		}
		return x
	}
	var ws []*pb.Write
	for i := range 900 {
		f := map[string]*pb.Value{
			"rare":   integer(int64(r.IntN(200))),
			"common": integer(int64(r.IntN(2))),
			"n":      integer(int64(r.IntN(1000))),
		}
		switch r.IntN(25) {
		case 0: // no vector
		case 1:
			f["e"] = vec(1, 2, 3) // another dimension
		case 2:
			f["e"] = vec(make([]float64, dim)...) // undefined cosine distance
		case 3:
			x := near()
			x[0] = math.Inf(1)
			f["e"] = vec(x...)
		case 4:
			f["e"] = str("not a vector")
		default:
			f["e"] = vec(near()...)
		}
		if r.IntN(10) == 0 {
			delete(f, "n") // ordering by n leaves the document out
		}
		parent := "/art/"
		if r.IntN(3) == 0 {
			parent = fmt.Sprintf("/museums/m%d/art/", r.IntN(5))
		}
		ws = append(ws, setWrite(fmt.Sprintf("%s%sd%04d", vecParent, parent, i), f))
	}
	for part := range slices.Chunk(ws, 300) {
		mustCommit(t, s, part...)
	}
	vi := loadVectorIndex(t, s, "art", "e", dim)

	eq := pb.StructuredQuery_FieldFilter_EQUAL
	gt := pb.StructuredQuery_FieldFilter_GREATER_THAN
	and, or := pb.StructuredQuery_CompositeFilter_AND, pb.StructuredQuery_CompositeFilter_OR
	served := 0
	const trials = 500
	for trial := range trials {
		n := nearestSpec{coll: "art", field: "e", q: near(),
			limit:   []int32{1, 3, 10, 50, 1000}[r.IntN(5)],
			measure: []pb.StructuredQuery_FindNearest_DistanceMeasure{euclidean, cosine, dotProd}[r.IntN(3)]}
		if r.IntN(30) == 0 {
			n.q = make([]float64, dim)
		}
		switch r.IntN(4) {
		case 0:
			n.group = true
		case 1:
			n.parent = vecParent + "/museums/m1"
		case 2:
			n.parent, n.group = vecParent+"/museums/m1", true
		}
		if r.IntN(3) == 0 {
			th := map[pb.StructuredQuery_FindNearest_DistanceMeasure]float64{euclidean: 6, cosine: 1, dotProd: 5}[n.measure] * r.Float64()
			n.threshold = &th
		}
		rare := fieldFilter("rare", eq, integer(int64(r.IntN(200))))
		common := fieldFilter("common", eq, integer(1))
		high := fieldFilter("n", gt, integer(int64(r.IntN(1000))))
		n.where = []*pb.StructuredQuery_Filter{nil, nil, rare, common, high,
			composite(and, common, high), composite(or, rare, high), fieldFilter("rare", eq, integer(-1))}[r.IntN(8)]
		if r.IntN(5) == 0 {
			n.order = []*pb.StructuredQuery_Order{{Field: &pb.StructuredQuery_FieldReference{FieldPath: "n"},
				Direction: pb.StructuredQuery_DESCENDING}}
		}
		q := n.parse(t)
		want, err := s.runNearestScan(ctx, q)
		if err != nil {
			t.Fatal(err)
		}
		got, err := s.runNearestIndexed(ctx, q, vi)
		if err != nil {
			t.Fatal(err)
		}
		if vi.broken() {
			t.Fatalf("trial %d: a healthy index was declared stale: %+v", trial, n)
		}
		if got == nil {
			continue
		}
		served++
		if g, w := showNearest(got), showNearest(want); g != w {
			t.Fatalf("trial %d: %+v\nindex %s\n scan %s", trial, n, g, w)
		}
		for _, d := range got.v {
			if d.doc == nil || d.doc.Name != d.name {
				t.Fatalf("trial %d: %s came without its document", trial, d.name)
			}
		}
	}
	if served < trials*9/10 {
		t.Errorf("the index served only %d of %d queries, so this proves little", served, trials)
	}
}

func nearestOne(t testing.TB, s *Store, q ...float64) string {
	t.Helper()
	spec := nearestSpec{coll: "art", field: "e", q: q, limit: 1, measure: euclidean}
	var got string
	before := s.IndexedNearestQueries()
	if err := s.RunQuery(context.Background(), spec.parse(t), func(d *Doc) error {
		got = d.Name[strings.LastIndexByte(d.Name, '/')+1:]
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if s.IndexedNearestQueries() == before {
		t.Fatal("the query was not served from the index")
	}
	return got
}

// A query that starts after a commit returns must see it, for every kind of
// change and with an older transaction holding back the change feed.
func TestNearestSeesEveryCommit(t *testing.T) {
	s := openStore(t)
	ctx := context.Background()
	mustCommit(t, s,
		setWrite(vecName("a"), map[string]*pb.Value{"e": vec(0, 0)}),
		setWrite(vecName("b"), map[string]*pb.Value{"e": vec(10, 0)}))
	vi := loadVectorIndex(t, s, "art", "e", 2)

	steps := func(label string) {
		t.Helper()
		expect := func(what, want string, q ...float64) {
			t.Helper()
			if got := nearestOne(t, s, q...); got != want {
				t.Fatalf("%s: after %s: got %s want %s", label, what, got, want)
			}
		}
		mustCommit(t, s, setWrite(vecName("c"), map[string]*pb.Value{"e": vec(5, 5)}))
		expect("create", "c", 5, 5)
		mustCommit(t, s, setWrite(vecName("c"), map[string]*pb.Value{"e": vec(-9, -9)}))
		expect("move", "c", -9, -9)
		expect("move away", "b", 9, 1)
		mustCommit(t, s, setWrite(vecName("c"), map[string]*pb.Value{"t": str("no vector")}))
		expect("dropping the field", "a", -9, -9)
		mustCommit(t, s, setWrite(vecName("c"), map[string]*pb.Value{"e": vec(-9, -9)}))
		mustCommit(t, s, &pb.Write{Operation: &pb.Write_Delete{Delete: vecName("c")}})
		expect("delete", "a", -9, -9)
	}
	steps("plain")

	// An open transaction that has written keeps the feed's low-water mark
	// below every later commit.
	tx, err := s.Pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	// Closing the pool waits for this connection, also after a failure.
	defer func() { _ = tx.Rollback(ctx) }()
	if _, err := tx.Exec(ctx, `SELECT pg_current_xact_id()`); err != nil {
		t.Fatal(err)
	}
	steps("feed held back")
	if len(vi.above) == 0 {
		t.Fatal("the feed was not held back, so this tested nothing")
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	steps("feed released")
	if err := s.CatchUpVectorIndexes(ctx); err != nil {
		t.Fatal(err)
	}
	if len(vi.above) != 0 {
		t.Fatalf("%d changes are still held above the mark", len(vi.above))
	}
}

// Writers check their own writes while others keep writing.
func TestNearestUnderConcurrentWrites(t *testing.T) {
	s := openStore(t)
	mustCommit(t, s, setWrite(vecName("seed"), map[string]*pb.Value{"e": vec(-1000, 0)}))
	loadVectorIndex(t, s, "art", "e", 2)
	var wg sync.WaitGroup
	for g := range 6 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			id := fmt.Sprintf("w%d", g)
			for i := range 40 {
				x := []float64{float64(g * 1000), float64(i * 10)}
				if _, _, err := s.Commit(context.Background(), []*pb.Write{
					setWrite(vecName(id), map[string]*pb.Value{"e": vec(x...)})}); err != nil {
					t.Error(err)
					return
				}
				spec := nearestSpec{coll: "art", field: "e", q: x, limit: 1, measure: euclidean}
				list, err := s.nearestForTest(spec.parse(t))
				if err != nil {
					t.Error(err)
					return
				}
				if len(list) != 1 || list[0].Name != vecName(id) || list[0].Distance != 0 {
					t.Errorf("writer %d step %d did not find its own write: %+v", g, i, list)
					return
				}
				if e, _ := value.Vector(list[0].Fields["e"]); !slices.Equal(e, x) {
					t.Errorf("distance and document disagree: %v at distance 0 from %v", e, x)
					return
				}
			}
		}()
	}
	wg.Wait()
	if s.IndexedNearestQueries() < 200 {
		t.Errorf("only %d of 240 queries used the index", s.IndexedNearestQueries())
	}
}

func (s *Store) nearestForTest(q *query.Query) (out []*Doc, err error) {
	err = s.RunQuery(context.Background(), q, func(d *Doc) error { out = append(out, d); return nil })
	return out, err
}

// Deleting a collection leaves no trace in the change feed. The index notices
// when a candidate is not there, answers from the tables, and reloads.
func TestIndexRecoversFromUnloggedChanges(t *testing.T) {
	s := openStore(t)
	ctx := context.Background()
	var ws []*pb.Write
	for i := range 50 {
		ws = append(ws, setWrite(vecName(fmt.Sprintf("d%02d", i)), map[string]*pb.Value{"e": vec(float64(i), 0)}))
	}
	mustCommit(t, s, ws...)
	old := loadVectorIndex(t, s, "art", "e", 2)
	if _, err := s.Pool.Exec(ctx, `DELETE FROM documents WHERE name < $1`, vecName("d40")); err != nil {
		t.Fatal(err)
	}
	spec := nearestSpec{coll: "art", field: "e", q: []float64{0, 0}, limit: 2, measure: euclidean}
	docs, err := s.nearestForTest(spec.parse(t))
	if err != nil {
		t.Fatal(err)
	}
	if len(docs) != 2 || docs[0].Name != vecName("d40") || docs[1].Name != vecName("d41") {
		t.Fatalf("got %+v", docs)
	}
	if !old.broken() {
		t.Fatal("the index still counts as good")
	}
	if got := nearestOne(t, s, 0, 0); got != "d40" { // also asserts that it is indexed again
		t.Fatalf("after reload: %s", got)
	}
}

func TestIndexReloadsWhenItLosesTheFeed(t *testing.T) {
	s := openStore(t)
	ctx := context.Background()
	mustCommit(t, s, setWrite(vecName("a"), map[string]*pb.Value{"e": vec(0, 0)}))
	vi := loadVectorIndex(t, s, "art", "e", 2)
	mustCommit(t, s, setWrite(vecName("b"), map[string]*pb.Value{"e": vec(5, 5)}))
	if _, err := s.Pool.Exec(ctx, `DELETE FROM changelog`); err != nil {
		t.Fatal(err)
	}
	vi.readAt = time.Now().Add(-2 * feedGrace)
	spec := nearestSpec{coll: "art", field: "e", q: []float64{5, 5}, limit: 1, measure: euclidean}
	docs, err := s.nearestForTest(spec.parse(t))
	if err != nil || len(docs) != 1 || docs[0].Name != vecName("b") {
		t.Fatalf("got %+v, %v", docs, err)
	}
	if got := nearestOne(t, s, 5, 5); got != "b" {
		t.Fatalf("after reload: %s", got)
	}
}

func TestIndexLoadsInlineAndNestedVectors(t *testing.T) {
	s := openStore(t)
	ctx := context.Background()
	mustCommit(t, s, setWrite(vecName("new"), map[string]*pb.Value{"m": mapOf(map[string]*pb.Value{"e v": vec(1, 1)})}))
	mustCommit(t, s, setWrite(vecName("old"), map[string]*pb.Value{"t": str("x")}))
	inline, err := value.MarshalFields(map[string]*pb.Value{"m": mapOf(map[string]*pb.Value{"e v": vec(2, 2)})})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := s.Pool.Exec(ctx, `UPDATE documents SET data = $1 WHERE name = $2`, inline, vecName("old")); err != nil {
		t.Fatal(err)
	}
	loadVectorIndex(t, s, "art", "m.`e v`", 2)
	spec := nearestSpec{coll: "art", field: "m.`e v`", q: []float64{2, 2}, limit: 5, measure: euclidean}
	docs, err := s.nearestForTest(spec.parse(t))
	if err != nil || len(docs) != 2 || docs[0].Name != vecName("old") || docs[0].Distance != 0 {
		t.Fatalf("got %+v, %v", docs, err)
	}
	if s.IndexedNearestQueries() != 1 {
		t.Fatal("not served from the index")
	}
}

func TestDroppedVectorIndexStopsServing(t *testing.T) {
	s := openStore(t)
	ctx := context.Background()
	mustCommit(t, s, setWrite(vecName("a"), map[string]*pb.Value{"e": vec(1, 1)}))
	vi := loadVectorIndex(t, s, "art", "e", 2)
	if found, err := s.DropVectorIndex(ctx, vi.def); err != nil || !found {
		t.Fatal(found, err)
	}
	if err := s.LoadVectorIndexes(ctx); err != nil {
		t.Fatal(err)
	}
	spec := nearestSpec{coll: "art", field: "e", q: []float64{1, 1}, limit: 1, measure: euclidean}
	if docs, err := s.nearestForTest(spec.parse(t)); err != nil || len(docs) != 1 {
		t.Fatalf("got %+v, %v", docs, err)
	}
	if s.IndexedNearestQueries() != 0 {
		t.Fatal("a dropped index still served")
	}
}

func TestInvalidVectorsAreRefused(t *testing.T) {
	s := openStore(t)
	extra := vec(1)
	extra.GetMapValue().Fields["more"] = integer(1)
	ints := vec(1)
	ints.GetMapValue().Fields["value"].GetArrayValue().Values[0] = integer(1)
	for name, v := range map[string]*pb.Value{
		"empty": vec(), "NaN": vec(1, math.NaN()), "too long": vec(make([]float64, 2049)...),
		"extra key": extra, "integer": ints, "in an array": arrayOf(vec(math.NaN())),
		"in a map": mapOf(map[string]*pb.Value{"x": vec()}),
	} {
		_, _, err := s.Commit(context.Background(), []*pb.Write{setWrite(vecName("a"), map[string]*pb.Value{"v": v})})
		if status.Code(err) != codes.InvalidArgument {
			t.Errorf("%s: got %v, want InvalidArgument", name, err)
		}
	}
}

func TestCountOfAVectorQuery(t *testing.T) {
	s := openStore(t)
	for i := range 5 {
		mustCommit(t, s, setWrite(vecName(fmt.Sprint(i)), map[string]*pb.Value{"e": vec(float64(i))}))
	}
	mustCommit(t, s, setWrite(vecName("none"), map[string]*pb.Value{"t": str("no vector")}))
	for _, c := range []struct {
		limit      int32
		upTo, want int64
	}{{3, 0, 3}, {10, 0, 5}, {10, 2, 2}} {
		spec := nearestSpec{coll: "art", field: "e", q: []float64{0}, limit: c.limit, measure: euclidean}
		if n, err := s.RunCount(context.Background(), spec.parse(t), c.upTo); err != nil || n != c.want {
			t.Errorf("limit %d up to %d: counted %d (%v), want %d", c.limit, c.upTo, n, err, c.want)
		}
	}
}
