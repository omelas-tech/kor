package vector

import (
	"fmt"
	"math"
	"math/rand/v2"
	"os"
	"slices"
	"strconv"
	"sync"
	"testing"
	"time"
)

var measures = []Measure{Euclidean, Cosine, DotProduct}

func TestKernelMatchesGeneric(t *testing.T) {
	r := rand.New(rand.NewPCG(1, 1))
	for n := blockSize; n <= 2048; n += blockSize {
		a, b := make([]int8, n), make([]int8, n)
		for _, fill := range []func() int8{
			func() int8 { return int8(r.IntN(255) - 127) },
			func() int8 { return 127 }, // largest pair sums: saturation would show here
			func() int8 { return -127 },
			func() int8 { return int8(127 - 254*r.IntN(2)) },
		} {
			for i := range a {
				a[i], b[i] = fill(), fill()
			}
			if got, want := dot(a, b), dotGeneric(a, b); got != want {
				t.Fatalf("%s kernel, n=%d: got %d want %d", kernelName, n, got, want)
			}
		}
	}
	t.Logf("kernel: %s", kernelName)
}

type scored struct {
	id  string
	key float64
}

// reference scores every vector, the definition of the right answer.
func reference(m Measure, q []float64, vecs map[string][]float64, keep func(string) bool) []scored {
	var out []scored
	for id, x := range vecs {
		if keep == nil || keep(id) {
			out = append(out, scored{id, Key(m, Distance(m, q, x))})
		}
	}
	slices.SortFunc(out, func(a, b scored) int {
		// Undefined distances rank last.
		if an, bn := math.IsNaN(a.key), math.IsNaN(b.key); an || bn {
			switch {
			case an && !bn:
				return 1
			case bn && !an:
				return -1
			}
			return 0
		}
		if a.key != b.key {
			if a.key < b.key {
				return -1
			}
			return 1
		}
		if a.id < b.id {
			return -1
		}
		return 1
	})
	return out
}

// generators for data the bound finds easy, and data chosen to defeat it.
var shapes = map[string]func(r *rand.Rand, dim, i int, prev [][]float64) []float64{
	"gaussian": func(r *rand.Rand, dim, _ int, _ [][]float64) []float64 {
		return fill(dim, func(int) float64 { return r.NormFloat64() })
	},
	"mixed-norms": func(r *rand.Rand, dim, _ int, _ [][]float64) []float64 {
		s := math.Pow(10, r.Float64()*12-6)
		return fill(dim, func(int) float64 { return s * r.NormFloat64() })
	},
	"near-duplicates": func(r *rand.Rand, dim, i int, prev [][]float64) []float64 {
		if i < 5 {
			return fill(dim, func(int) float64 { return r.NormFloat64() })
		}
		base := prev[i%5]
		return fill(dim, func(k int) float64 { return base[k] + 1e-9*r.NormFloat64() })
	},
	"one-spike": func(r *rand.Rand, dim, _ int, _ [][]float64) []float64 {
		// A single huge component leaves every other one below the code step.
		x := fill(dim, func(int) float64 { return 1e-3 * r.NormFloat64() })
		x[r.IntN(dim)] = 100 * (1 + r.Float64())
		return x
	},
	"exact-ties": func(r *rand.Rand, dim, _ int, _ [][]float64) []float64 {
		return fill(dim, func(int) float64 { return float64(r.IntN(2)) })
	},
	"extremes": func(r *rand.Rand, dim, _ int, _ [][]float64) []float64 {
		s := []float64{1, 1e-200, 1e160, 1e-310, 0}[r.IntN(5)]
		return fill(dim, func(int) float64 { return s * r.NormFloat64() })
	},
}

func fill(dim int, f func(int) float64) []float64 {
	x := make([]float64, dim)
	for i := range x {
		x[i] = f(i)
	}
	return x
}

// checkComplete asserts the package's contract: scoring only the candidates
// gives exactly the answer that scoring everything gives.
func checkComplete(t *testing.T, label string, ix *Index, q Query, vecs map[string][]float64, keep func(string) bool) int {
	t.Helper()
	cands, all := ix.Search(q)
	got := map[string][]float64{}
	for _, c := range cands {
		x, ok := vecs[c.ID]
		if !ok {
			t.Fatalf("%s: candidate %q is not stored", label, c.ID)
		}
		if keep != nil && !keep(c.ID) {
			t.Fatalf("%s: candidate %q is outside the filter", label, c.ID)
		}
		if k := Key(q.Measure, Distance(q.Measure, q.Vector, x)); k < c.Lower {
			t.Fatalf("%s: %q has key %v below its lower bound %v", label, c.ID, k, c.Lower)
		}
		got[c.ID] = x
	}
	want := reference(q.Measure, q.Vector, vecs, keep)
	have := reference(q.Measure, q.Vector, got, nil)
	for i := 0; i < min(q.K, len(want)); i++ {
		if math.IsNaN(want[i].key) {
			return len(cands) // undefined distances have no order to compare
		}
		// Compare keys: rows tied at the cut are interchangeable here.
		if i >= len(have) || have[i].key != want[i].key {
			t.Fatalf("%s: rank %d: got %+v want %+v", label, i, have[min(i, len(have)-1)], want[i])
		}
	}
	if all != (len(cands) == len(want)) {
		t.Fatalf("%s: all=%v with %d candidates of %d rows", label, all, len(cands), len(want))
	}
	return len(cands)
}

func TestSearchNeverMissesANeighbour(t *testing.T) {
	for name, gen := range shapes {
		for _, dim := range []int{1, 3, 64, 100, 768} {
			r := rand.New(rand.NewPCG(uint64(dim), 42))
			ix := New(dim)
			vecs := map[string][]float64{}
			var all [][]float64
			for i := range 700 {
				x := gen(r, dim, i, all)
				all = append(all, x)
				id := fmt.Sprintf("d%04d", i)
				vecs[id] = x
				ix.Upsert(id, "p", x)
			}
			for _, m := range measures {
				for _, k := range []int{1, 10, 1000} {
					for trial := range 4 {
						q := all[r.IntN(len(all))]
						if trial%2 == 1 {
							q = gen(r, dim, r.IntN(700)+5, all)
						}
						label := fmt.Sprintf("%s dim=%d measure=%d k=%d", name, dim, m, k)
						checkComplete(t, label, ix, Query{Measure: m, Vector: q, K: k}, vecs, nil)
						keep := func(id string) bool { return id[len(id)-1] == '7' }
						var ids []string
						for id := range vecs {
							if keep(id) {
								ids = append(ids, id, id) // a duplicate must not count twice
							}
						}
						ids = append(ids, "unknown")
						checkComplete(t, label+" filtered", ix, Query{Measure: m, Vector: q, K: k, IDs: ids}, vecs, keep)
					}
				}
			}
		}
	}
}

func TestNonFiniteRowsAreAlwaysReturned(t *testing.T) {
	ix := New(2)
	ix.Upsert("near", "p", []float64{1, 0})
	ix.Upsert("nan", "p", []float64{math.NaN(), 0})
	ix.Upsert("inf", "p", []float64{math.Inf(1), 0})
	ix.Upsert("far", "p", []float64{1000, 0})
	seen := map[string]bool{}
	cands, _ := ix.Search(Query{Measure: Euclidean, Vector: []float64{1, 0}, K: 1})
	for _, c := range cands {
		seen[c.ID] = true
	}
	if !seen["near"] || !seen["nan"] || !seen["inf"] || seen["far"] {
		t.Fatalf("got %v", seen)
	}
}

func TestUpsertDeleteReuse(t *testing.T) {
	r := rand.New(rand.NewPCG(3, 3))
	const dim = 70
	ix := New(dim)
	vecs := map[string][]float64{}
	for step := range 12000 {
		id := fmt.Sprintf("d%d", r.IntN(6000))
		if r.IntN(3) == 0 {
			ix.Delete(id)
			delete(vecs, id)
		} else {
			x := shapes["gaussian"](r, dim, 0, nil)
			ix.Upsert(id, "p", x)
			vecs[id] = x
		}
		if step%1500 == 0 {
			checkComplete(t, "churn", ix, Query{Measure: Cosine, Vector: shapes["gaussian"](r, dim, 0, nil), K: 10}, vecs, nil)
		}
	}
	if ix.Len() != len(vecs) {
		t.Fatalf("len %d want %d", ix.Len(), len(vecs))
	}
	if len(ix.rows) > 6000 {
		t.Fatalf("slots leak: %d rows for at most 6000 ids", len(ix.rows))
	}
}

func TestScopeAndEmpty(t *testing.T) {
	ix := New(2)
	search := func(q Query) string {
		q.Measure, q.Vector, q.K = Euclidean, []float64{0, 0}, 5
		cands, _ := ix.Search(q)
		ids := make([]string, len(cands))
		for i, c := range cands {
			ids[i] = c.ID
		}
		return fmt.Sprint(ids)
	}
	if got := search(Query{}); got != "[]" {
		t.Fatalf("empty index returned %v", got)
	}
	for i, scope := range []string{"a", "a/x/b", "ab"} {
		ix.Upsert(scope+"!", scope, []float64{float64(i), 0})
	}
	ptr := func(s string) *string { return &s }
	for _, c := range []struct {
		q    Query
		want string
	}{
		{Query{}, "[a! a/x/b! ab!]"},
		{Query{Scope: ptr("a")}, "[a!]"},
		{Query{Under: ptr("a")}, "[a! a/x/b!]"}, // not "ab"
		{Query{Scope: ptr("nowhere")}, "[]"},
		{Query{Under: ptr("a"), IDs: []string{"ab!", "a!"}}, "[a!]"},
	} {
		if got := search(c.q); got != c.want {
			t.Errorf("%+v: got %s want %s", c.q, got, c.want)
		}
	}
	if got, _ := ix.Search(Query{Measure: Euclidean, Vector: []float64{1}, K: 1}); got != nil {
		t.Fatalf("wrong dimension returned %v", got)
	}
}

func TestParallelVectorsAreAtDistanceZero(t *testing.T) {
	r := rand.New(rand.NewPCG(5, 5))
	for range 2000 {
		x := fill(1+r.IntN(64), func(int) float64 { return r.NormFloat64() })
		if d := Distance(Cosine, x, x); d != 0 {
			t.Fatalf("distance to itself is %v", d)
		}
	}
}

func TestConcurrentUse(t *testing.T) {
	ix := New(64)
	var wg sync.WaitGroup
	for g := range 8 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			r := rand.New(rand.NewPCG(uint64(g), 0))
			for range 300 {
				x := shapes["gaussian"](r, 64, 0, nil)
				switch id := strconv.Itoa(r.IntN(200)); r.IntN(3) {
				case 0:
					ix.Upsert(id, "p", x)
				case 1:
					ix.Delete(id)
				default:
					ix.Search(Query{Measure: Cosine, Vector: x, K: 5})
				}
			}
		}()
	}
	wg.Wait()
}

// TestLatencyReport prints search latency on synthetic data. It is a
// measurement, not a check, so it only runs when asked:
//
//	KOR_VECTOR_BENCH=222707x1280 go test ./internal/vector -run LatencyReport -v
//
// Compiled with `go test -c` it runs anywhere, with no other files needed.
func TestLatencyReport(t *testing.T) {
	var n, dim int
	if _, err := fmt.Sscanf(os.Getenv("KOR_VECTOR_BENCH"), "%dx%d", &n, &dim); err != nil {
		t.Skip("set KOR_VECTOR_BENCH=<rows>x<dim>")
	}
	r := rand.New(rand.NewPCG(1, 2))
	// Clusters in a 64-dimensional subspace plus noise: closer to real
	// embeddings than isotropic noise, though still not a substitute for them.
	basis := make([][]float64, 64)
	for i := range basis {
		basis[i] = shapes["gaussian"](r, dim, 0, nil)
	}
	centres := make([][]float64, 2000)
	for i := range centres {
		centres[i] = shapes["gaussian"](r, 64, 0, nil)
	}
	vec := func(r *rand.Rand, c int) []float64 {
		x := fill(dim, func(int) float64 { return 1.5 * r.NormFloat64() })
		for l, b := range basis {
			a := centres[c][l] + 0.6*r.NormFloat64()
			for i := range x {
				x[i] += a * b[i]
			}
		}
		return x
	}
	ix := New(dim)
	start := time.Now()
	var wg sync.WaitGroup
	const gen = 8
	for g := range gen {
		wg.Add(1)
		go func() {
			defer wg.Done()
			r := rand.New(rand.NewPCG(uint64(g), 9))
			for i := g; i < n; i += gen {
				ix.Upsert(strconv.Itoa(i), "p", vec(r, r.IntN(len(centres))))
			}
		}()
	}
	wg.Wait()
	t.Logf("kernel=%s rows=%d dim=%d codes=%dMB built in %.1fs", Kernel(), n, dim, ix.Bytes()>>20, time.Since(start).Seconds())

	queries := make([][]float64, 40)
	for i := range queries {
		queries[i] = vec(r, r.IntN(len(centres)))
	}
	report := func(label string, q Query) {
		var took []time.Duration
		cands := 0
		for _, v := range queries {
			q.Vector = v
			t0 := time.Now()
			c, _ := ix.Search(q)
			took = append(took, time.Since(t0))
			cands += len(c)
		}
		slices.Sort(took)
		t.Logf("%-28s p50 %8.2fms  p95 %8.2fms  candidates/query %d", label,
			took[len(took)/2].Seconds()*1e3, took[len(took)*95/100].Seconds()*1e3, cands/len(queries))
	}
	for _, w := range []int{1, 2, 4, 6, 8} {
		report(fmt.Sprintf("cosine k=20 workers=%d", w), Query{Measure: Cosine, K: 20, Workers: w})
	}
	report("cosine k=1000 workers=4", Query{Measure: Cosine, K: 1000, Workers: 4})
	report("euclidean k=20 workers=4", Query{Measure: Euclidean, K: 20, Workers: 4})
	var ids []string
	for i := 0; i < n; i += 40 {
		ids = append(ids, strconv.Itoa(i))
	}
	report("cosine k=20, 2.5% of ids", Query{Measure: Cosine, K: 20, IDs: ids})

	for _, clients := range []int{4, 8} {
		t0 := time.Now()
		const per = 30
		for c := range clients {
			wg.Add(1)
			go func() {
				defer wg.Done()
				for i := range per {
					ix.Search(Query{Measure: Cosine, K: 20, Vector: queries[(c+i)%len(queries)], Workers: 1})
				}
			}()
		}
		wg.Wait()
		t.Logf("%d clients, 1 worker each: %.0f queries/s", clients, float64(clients*per)/time.Since(t0).Seconds())
	}
}
