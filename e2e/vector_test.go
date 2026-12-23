package e2e

import (
	"context"
	"fmt"
	"math"
	"math/rand"
	"os"
	"testing"

	"cloud.google.com/go/firestore"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/omelas-tech/kor/internal/index"
)

const (
	euclidean = firestore.DistanceMeasureEuclidean
	cosine    = firestore.DistanceMeasureCosine
	dotProd   = firestore.DistanceMeasureDotProduct
)

func withDistance(threshold *float64) *firestore.FindNearestOptions {
	return &firestore.FindNearestOptions{DistanceResultField: "dist", DistanceThreshold: threshold}
}

func nearest(t *testing.T, q firestore.VectorQuery) ([]*firestore.DocumentSnapshot, error) {
	t.Helper()
	return q.Documents(context.Background()).GetAll()
}

// Every expectation here was read off Google's emulator with the same client.
func TestSDKVectorQueries(t *testing.T) {
	for _, indexed := range []bool{false, true} {
		t.Run(fmt.Sprintf("indexed=%v", indexed), func(t *testing.T) {
			client, st := startKordConn(t)
			ctx := context.Background()
			coll := client.Collection("art")
			for id, d := range map[string]map[string]any{
				"a":    {"e": firestore.Vector64{1, 0}, "g": "x", "n": 1},
				"a2":   {"e": firestore.Vector32{1, 0}, "g": "x", "n": 4},
				"b":    {"e": firestore.Vector64{0, 1}, "g": "x", "n": 2},
				"c":    {"e": firestore.Vector64{2, 0}, "g": "y", "n": 3},
				"d3":   {"e": firestore.Vector64{1, 0, 0}, "g": "x"},
				"none": {"g": "x"},
				"arr":  {"e": []float64{1, 0}, "g": "x"},
				"zero": {"e": firestore.Vector64{0, 0}, "g": "x"},
				"inf":  {"e": firestore.Vector64{math.Inf(1), 0}, "g": "x"},
			} {
				if _, err := coll.Doc(id).Set(ctx, d); err != nil {
					t.Fatal(err)
				}
			}
			if indexed {
				if err := st.RegisterVectorIndexes(ctx, []index.VectorDef{{CollectionID: "art", Path: "e", Dim: 2}}); err != nil {
					t.Fatal(err)
				}
				if err := st.LoadVectorIndexes(ctx); err != nil {
					t.Fatal(err)
				}
			}
			v := firestore.Vector64{1, 0}
			f := func(x float64) *float64 { return &x }
			for _, c := range []struct {
				name string
				q    firestore.VectorQuery
				want string
			}{
				{"euclidean", coll.FindNearest("e", v, 10, euclidean, withDistance(nil)), "a:0 a2:0 c:1 zero:1 b:1.4142135623730951 inf:+Inf"},
				{"cosine", coll.FindNearest("e", v, 10, cosine, withDistance(nil)), "a:0 a2:0 c:0 b:1 inf:NaN zero:NaN"},
				{"dot product", coll.FindNearest("e", v, 10, dotProd, withDistance(nil)), "inf:+Inf c:2 a:1 a2:1 b:0 zero:0"},
				{"euclidean from zero", coll.FindNearest("e", firestore.Vector64{0, 0}, 10, euclidean, withDistance(nil)), "zero:0 a:1 a2:1 b:1 c:2 inf:+Inf"},
				{"cosine from zero", coll.FindNearest("e", firestore.Vector64{0, 0}, 3, cosine, withDistance(nil)), "a:NaN a2:NaN b:NaN"},
				{"limit", coll.FindNearest("e", v, 3, euclidean, withDistance(nil)), "a:0 a2:0 c:1"},
				{"threshold is inclusive", coll.FindNearest("e", v, 10, euclidean, withDistance(f(1))), "a:0 a2:0 c:1 zero:1"},
				{"zero threshold", coll.FindNearest("e", v, 10, cosine, withDistance(f(0))), "a:0 a2:0 c:0"},
				{"nothing within", coll.FindNearest("e", v, 10, euclidean, withDistance(f(-1))), ""},
				{"dot threshold keeps larger", coll.FindNearest("e", v, 10, dotProd, withDistance(f(1))), "inf:+Inf c:2 a:1 a2:1"},
				{"filter", coll.Where("g", "==", "x").FindNearest("e", v, 10, euclidean, withDistance(nil)), "a:0 a2:0 zero:1 b:1.4142135623730951 inf:+Inf"},
				{"inequality", coll.Where("n", ">", 1).FindNearest("e", v, 10, euclidean, withDistance(nil)), "a2:0 c:1 b:1.4142135623730951"},
				{"order breaks ties", coll.OrderBy("n", firestore.Desc).FindNearest("e", v, 10, euclidean, withDistance(nil)), "a2:0 a:0 c:1 b:1.4142135623730951"},
				{"collection group", client.CollectionGroup("art").FindNearest("e", v, 2, euclidean, withDistance(nil)), "a:0 a2:0"},
				{"projection", coll.Select("g", "dist").FindNearest("e", v, 1, euclidean, withDistance(nil)), "a:0"},
				{"projection drops distance", coll.Select("g").FindNearest("e", v, 1, euclidean, withDistance(nil)), "a:<nil>"},
				{"no distance field", coll.FindNearest("e", v, 1, euclidean, nil), "a:<nil>"},
				{"unknown field", coll.FindNearest("zz", v, 5, euclidean, nil), ""},
			} {
				docs, err := nearest(t, c.q)
				if err != nil {
					t.Errorf("%s: %v", c.name, err)
					continue
				}
				got := ""
				for i, d := range docs {
					if i > 0 {
						got += " "
					}
					got += fmt.Sprintf("%s:%v", d.Ref.ID, d.Data()["dist"])
				}
				if got != c.want {
					t.Errorf("%s:\n got %s\nwant %s", c.name, got, c.want)
				}
			}

			// The distance field is a name, not a path, and replaces a field.
			for _, name := range []string{"a.b", "g"} {
				docs, err := nearest(t, coll.FindNearest("e", v, 1, euclidean, &firestore.FindNearestOptions{DistanceResultField: name}))
				if err != nil || len(docs) != 1 || docs[0].Data()[name] != 0.0 {
					t.Errorf("distance field %q: %v %v", name, docs, err)
				}
			}
			for name, q := range map[string]firestore.VectorQuery{
				"limit 0":        coll.FindNearest("e", v, 0, euclidean, nil),
				"limit 1001":     coll.FindNearest("e", v, 1001, euclidean, nil),
				"outer limit":    coll.Limit(1).FindNearest("e", v, 1, euclidean, nil),
				"outer offset":   coll.Offset(1).FindNearest("e", v, 1, euclidean, nil),
				"cursor":         coll.OrderBy("n", firestore.Asc).StartAt(1).FindNearest("e", v, 1, euclidean, nil),
				"empty vector":   coll.FindNearest("e", firestore.Vector64{}, 1, euclidean, nil),
				"long vector":    coll.FindNearest("e", make(firestore.Vector64, 2049), 1, euclidean, nil),
				"no measure":     coll.FindNearest("e", v, 1, firestore.DistanceMeasure(0), nil),
				"reserved field": coll.FindNearest("e", v, 1, euclidean, &firestore.FindNearestOptions{DistanceResultField: "__x__"}),
			} {
				if _, err := nearest(t, q); status.Code(err) != codes.InvalidArgument {
					t.Errorf("%s: got %v, want InvalidArgument", name, err)
				}
			}
			if served := st.IndexedNearestQueries(); (served > 0) != indexed {
				t.Errorf("%d queries were served from an index", served)
			}
		})
	}
}

// TestVectorQueriesAgainstFirestoreEmulator sends the same random vector
// queries to Kor and to Google's emulator through the same client.
//
// Distances are compared with a tolerance: the emulator sums in a different
// order, which moves the last digit. Documents whose distances agree within it
// may swap places.
func TestVectorQueriesAgainstFirestoreEmulator(t *testing.T) {
	emu := dial(t, emulatorAddr(t))
	seed := int64(20261223)
	if v := os.Getenv("KOR_FUZZ_SEED"); v != "" {
		fmt.Sscan(v, &seed)
	}
	t.Logf("seed %d (KOR_FUZZ_SEED reproduces)", seed)
	for _, indexed := range []bool{false, true} {
		t.Run(fmt.Sprintf("indexed=%v", indexed), func(t *testing.T) { vectorFuzz(t, emu, seed, indexed) })
	}
}

func vectorFuzz(t *testing.T, emu *firestore.Client, seed int64, indexed bool) {
	kor, st := startKordConn(t)
	ctx := context.Background()
	rnd := rand.New(rand.NewSource(seed))
	coll := fmt.Sprintf("vec_%d_%v", seed, indexed)
	const dim = 6
	randomVec := func() firestore.Vector64 {
		x := make(firestore.Vector64, dim)
		small := rnd.Intn(2) == 0 // whole numbers, for exact ties
		for i := range x {
			if small {
				x[i] = float64(rnd.Intn(3) - 1)
			} else {
				x[i] = rnd.NormFloat64()
			}
		}
		return x
	}
	docs := make([]map[string]any, 200)
	for i := range docs {
		d := map[string]any{"n": rnd.Intn(20), "g": string(rune('a' + rnd.Intn(4)))}
		switch rnd.Intn(12) {
		case 0:
		case 1:
			d["e"] = firestore.Vector64{1, 2}
		case 2:
			d["e"] = "text"
		default:
			d["e"] = randomVec()
		}
		if rnd.Intn(8) == 0 {
			delete(d, "n")
		}
		docs[i] = d
	}
	writeCorpus(t, kor, coll, docs)
	writeCorpus(t, emu, coll, docs)
	if indexed {
		if err := st.RegisterVectorIndexes(ctx, []index.VectorDef{{CollectionID: coll, Path: "e", Dim: dim}}); err != nil {
			t.Fatal(err)
		}
		if err := st.LoadVectorIndexes(ctx); err != nil {
			t.Fatal(err)
		}
	}

	const queries = 500
	bad, results := 0, 0
	for i := range queries {
		v, limit := randomVec(), []int{1, 5, 20, 300}[rnd.Intn(4)]
		m := []firestore.DistanceMeasure{euclidean, cosine, dotProd}[rnd.Intn(3)]
		opts := withDistance(nil)
		if rnd.Intn(3) == 0 {
			x := rnd.Float64()*3 - 0.5
			opts = withDistance(&x)
		}
		filter, order := rnd.Intn(5), rnd.Intn(4)
		g, n := string(rune('a'+rnd.Intn(4))), rnd.Intn(20)
		build := func(c *firestore.Client) firestore.VectorQuery {
			q := c.Collection(coll).Query
			switch filter {
			case 0:
				q = q.Where("g", "==", g)
			case 1:
				q = q.Where("n", ">=", n)
			case 2:
				q = q.Where("g", "==", g).Where("n", "<", n)
			}
			switch order {
			case 0:
				q = q.OrderBy("n", firestore.Desc)
			case 1:
				q = q.OrderBy("n", firestore.Asc)
			}
			return q.FindNearest("e", v, limit, m, opts)
		}
		got, err := nearest(t, build(kor))
		if err != nil {
			t.Fatalf("query %d: kor: %v", i, err)
		}
		want, err := nearest(t, build(emu))
		if err != nil {
			t.Fatalf("query %d: emulator: %v", i, err)
		}
		results += len(want)
		if why := differs(got, want); why != "" {
			if bad++; bad <= 5 {
				t.Errorf("query %d (measure %v limit %d filter %d order %d threshold %v from %v): %s",
					i, m, limit, filter, order, opts.DistanceThreshold, v, why)
			}
		}
	}
	t.Logf("%d queries, %d results, %d served from the index, %d differences", queries, results, st.IndexedNearestQueries(), bad)
	if indexed && st.IndexedNearestQueries() < queries*9/10 {
		t.Error("too few queries used the index for this to prove anything about it")
	}
}

func differs(got, want []*firestore.DocumentSnapshot) string {
	dist := func(d *firestore.DocumentSnapshot) float64 { return d.Data()["dist"].(float64) }
	same := func(a, b float64) bool {
		return a == b || (math.IsNaN(a) && math.IsNaN(b)) || math.Abs(a-b) < 1e-12
	}
	if len(got) != len(want) {
		return fmt.Sprintf("%d results, emulator has %d", len(got), len(want))
	}
	place := map[string]int{}
	for i, d := range want {
		place[d.Ref.ID] = i
	}
	for i := range got {
		if !same(dist(got[i]), dist(want[i])) {
			return fmt.Sprintf("rank %d: %s at %v, emulator has %s at %v", i, got[i].Ref.ID, dist(got[i]), want[i].Ref.ID, dist(want[i]))
		}
		if got[i].Ref.ID == want[i].Ref.ID {
			continue
		}
		if dist(got[i]) == dist(want[i]) && dist(got[i]) == math.Trunc(dist(got[i])) {
			return fmt.Sprintf("rank %d: exact tie at %v broken towards %s, emulator says %s", i, dist(got[i]), got[i].Ref.ID, want[i].Ref.ID)
		}
		// A near tie: the document must be in the emulator's answer at the same
		// distance, or tied with its last one.
		if j, ok := place[got[i].Ref.ID]; ok && !same(dist(want[j]), dist(got[i])) {
			return fmt.Sprintf("rank %d: %s is at %v in the emulator", i, got[i].Ref.ID, dist(want[j]))
		} else if !ok && !same(dist(got[i]), dist(want[len(want)-1])) {
			return fmt.Sprintf("rank %d: %s is missing from the emulator's answer", i, got[i].Ref.ID)
		}
	}
	return ""
}
