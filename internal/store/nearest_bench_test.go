package store

import (
	"context"
	"fmt"
	"math/rand/v2"
	"os"
	"runtime"
	"slices"
	"sync"
	"testing"
	"time"

	pb "cloud.google.com/go/firestore/apiv1/firestorepb"
	"github.com/jackc/pgx/v5"

	"github.com/omelas-tech/kor/internal/value"
)

// TestNearestLatencyReport measures whole vector queries, from RunQuery to
// decoded documents, on synthetic embeddings. It is a measurement, not a check,
// so it only runs when asked:
//
//	KOR_VECTOR_BENCH=222707x1280 go test ./internal/store -run NearestLatencyReport -v
func TestNearestLatencyReport(t *testing.T) {
	var n, dim int
	if _, err := fmt.Sscanf(os.Getenv("KOR_VECTOR_BENCH"), "%dx%d", &n, &dim); err != nil {
		t.Skip("set KOR_VECTOR_BENCH=<rows>x<dim>")
	}
	s := openStore(t)
	ctx := context.Background()

	// Clusters in a 64-dimensional subspace plus noise, as in internal/vector.
	r := rand.New(rand.NewPCG(1, 2))
	gauss := func(r *rand.Rand, k int, scale float64) []float64 {
		x := make([]float64, k)
		for i := range x {
			x[i] = scale * r.NormFloat64()
		}
		return x
	}
	basis, centres := make([][]float64, 64), make([][]float64, 2000)
	for i := range basis {
		basis[i] = gauss(r, dim, 1)
	}
	for i := range centres {
		centres[i] = gauss(r, 64, 1)
	}
	embed := func(r *rand.Rand) []float64 {
		x, c := gauss(r, dim, 1.5), centres[r.IntN(len(centres))]
		for l, b := range basis {
			a := c[l] + 0.6*r.NormFloat64()
			for i := range x {
				x[i] += a * b[i]
			}
		}
		for i := range x {
			x[i] = float64(float32(x[i]))
		}
		return x
	}

	// COPY instead of commits: the write path is measured elsewhere.
	start := time.Now()
	const writers = 6
	var wg sync.WaitGroup
	for w := range writers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			r := rand.New(rand.NewPCG(uint64(w), 3))
			var docs, vecs [][]any
			now := time.Now()
			flush := func() error {
				return pgx.BeginFunc(ctx, s.Pool, func(tx pgx.Tx) error {
					if _, err := tx.CopyFrom(ctx, pgx.Identifier{"documents"},
						[]string{"name", "parent_path", "collection_id", "doc_id", "data", "create_time", "update_time", "has_vectors"},
						pgx.CopyFromRows(docs)); err != nil {
						return err
					}
					_, err := tx.CopyFrom(ctx, pgx.Identifier{"document_vectors"},
						[]string{"doc_name", "ord", "collection_id", "field_path", "data"}, pgx.CopyFromRows(vecs))
					docs, vecs = nil, nil
					return err
				})
			}
			for i := w; i < n; i += writers {
				id := fmt.Sprintf("d%07d", i)
				data, vs, err := value.SplitFields(map[string]*pb.Value{
					"title": str("Artwork " + id), "artist": str(fmt.Sprintf("a%d", i%5000)), "museum": integer(int64(i % 40)),
					"year": integer(int64(1400 + i%600)), "e": vec(embed(r)...)})
				if err != nil {
					t.Error(err)
					return
				}
				docs = append(docs, []any{vecName(id), vecParent, "art", id, string(data), now, now, true})
				vecs = append(vecs, []any{vecName(id), int32(0), "art", vs[0].Path, vs[0].Data})
				if len(docs) == 1000 {
					if err := flush(); err != nil {
						t.Error(err)
						return
					}
				}
			}
			if err := flush(); err != nil {
				t.Error(err)
			}
		}()
	}
	wg.Wait()
	if _, err := s.Pool.Exec(ctx, `ANALYZE documents, document_vectors`); err != nil {
		t.Fatal(err)
	}
	t.Logf("stored %d documents in %.1fs", n, time.Since(start).Seconds())

	start = time.Now()
	vi := loadVectorIndex(t, s, "art", "e", dim)
	t.Logf("index of %d vectors loaded in %.1fs, %d MB", vi.ix.Len(), time.Since(start).Seconds(), vi.ix.Bytes()>>20)

	queries := make([][]float64, 40)
	for i := range queries {
		queries[i] = embed(r)
	}
	eq := pb.StructuredQuery_FieldFilter_EQUAL
	run := func(q []float64, limit int32, where *pb.StructuredQuery_Filter) {
		spec := nearestSpec{coll: "art", field: "e", q: q, limit: limit, measure: cosine, where: where}
		if _, err := s.nearestForTest(spec.parse(t)); err != nil {
			t.Error(err)
		}
	}
	for _, c := range []struct {
		label string
		limit int32
		where *pb.StructuredQuery_Filter
	}{
		{"limit 20", 20, nil},
		{"limit 20, filter keeps 2.5%", 20, fieldFilter("museum", eq, integer(7))},
		{"limit 20, filter keeps 0.02%", 20, fieldFilter("artist", eq, str("a77"))},
		{"limit 20, range keeps 50%", 20, fieldFilter("year", pb.StructuredQuery_FieldFilter_GREATER_THAN, integer(1700))},
		{"limit 1000", 1000, nil},
	} {
		// The first pass is not measured: this is about a server that has been
		// running, not about the first read of a page from disk.
		var before int64
		var took []time.Duration
		for pass := range 2 {
			before, took = s.IndexedNearestQueries(), nil
			until := time.Now().Add(3 * time.Second)
			for _, q := range queries {
				t0 := time.Now()
				run(q, c.limit, c.where)
				took = append(took, time.Since(t0))
				if time.Now().After(until) {
					t.Logf("%s: pass %d stopped after %d queries", c.label, pass+1, len(took))
					break
				}
			}
		}
		slices.Sort(took)
		t.Logf("%-30s p50 %7.2fms  p95 %7.2fms  from the index: %d of %d", c.label,
			took[len(took)/2].Seconds()*1e3, took[len(took)*95/100].Seconds()*1e3, s.IndexedNearestQueries()-before, len(took))
	}
	for _, clients := range []int{4, 8} {
		const per = 40
		t0 := time.Now()
		for c := range clients {
			wg.Add(1)
			go func() {
				defer wg.Done()
				for i := range per {
					run(queries[(c*7+i)%len(queries)], 20, nil)
				}
			}()
		}
		wg.Wait()
		t.Logf("%d clients: %.0f queries/s (GOMAXPROCS %d)", clients, float64(clients*per)/time.Since(t0).Seconds(), runtime.GOMAXPROCS(0))
	}
	t0 := time.Now()
	spec := nearestSpec{coll: "art", field: "e", q: queries[0], limit: 20, measure: cosine}
	if _, err := s.runNearestScan(ctx, spec.parse(t)); err != nil {
		t.Fatal(err)
	}
	t.Logf("the same query without an index: %.1fs", time.Since(t0).Seconds())
}
