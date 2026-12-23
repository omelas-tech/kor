// Package vector is an in-memory index for EXACT nearest-neighbour search.
//
// Firestore's vector search is exact, so an approximate structure would be a
// divergence from the API Kor implements. A plain exact scan is limited by
// memory bandwidth: it reads four or eight bytes per dimension of every vector.
// This index reads one.
//
// Each vector x is held as int8 codes c and a scale s, so x = s*c + r, where r
// is the rounding residual. With the query quantized the same way
// (q = t*d + u), the Cauchy-Schwarz inequality bounds what the codes got wrong:
//
//	|<q,x> - t*s*<d,c>|  <=  |t*d|*|r| + |u|*|x|
//
// Every row therefore gets an interval that is guaranteed to contain its true
// distance. A row whose best case is worse than the k-th best worst case cannot
// be in the answer and is dropped; Search returns all the others. The caller
// computes true distances for those few, from the stored vectors, and the
// result is identical to scoring the whole collection.
//
// The residual is around one percent of the norm, so the survivors are usually
// a small multiple of k. Data that defeats the bound (many near-identical
// vectors) costs more survivors, never a wrong answer.
package vector

import (
	"math"
	"runtime"
	"slices"
	"strings"
	"sync"
)

// Measure is a distance measure. The values match Firestore's enum.
type Measure int

const (
	Euclidean  Measure = 1
	Cosine     Measure = 2
	DotProduct Measure = 3
)

// Distance is the value Firestore reports for a document. x and q must have
// the same length. Cosine distance is NaN when either vector is zero.
func Distance(m Measure, q, x []float64) float64 {
	x = x[:len(q)]
	switch m {
	case Euclidean:
		var s float64
		for i, v := range q {
			d := v - x[i]
			s += d * d
		}
		return math.Sqrt(s)
	case Cosine:
		var d, nq, nx float64
		for i, v := range q {
			d += v * x[i]
			nq += v * v
			nx += x[i] * x[i]
		}
		// The root of the product, not the product of the roots: it makes the
		// distance between parallel vectors exactly 0 far more often, and a
		// threshold of 0 is a reasonable thing to ask for.
		n := nq * nx
		if n < 1e-290 || n > 1e290 {
			return 1 - d/(math.Sqrt(nq)*math.Sqrt(nx))
		}
		return 1 - d/math.Sqrt(n)
	default:
		var d float64
		for i, v := range q {
			d += v * x[i]
		}
		return d
	}
}

// Key maps a distance to a value where smaller is always nearer. Dot product
// is the one measure that grows with similarity.
func Key(m Measure, distance float64) float64 {
	if m == DotProduct {
		return -distance
	}
	return distance
}

// chunkRows is how many rows share one code allocation. Growing never copies
// existing codes and never needs twice the memory.
const chunkRows = 4096

// slack covers float64 rounding in the bound arithmetic itself, relative to
// the magnitudes involved. The accumulated error of a 2048-term sum is below
// 1e-12.
const slack = 1e-11

type row struct {
	scale float64 // s
	resid float64 // |r|, rounded up
	norm  float64 // |x|
	scope uint32  // interned parent path
	live  bool
	// wild marks a row whose bound arithmetic is not finite (NaN, infinite or
	// overflowing components). It is never pruned, so the caller judges it on
	// its real value.
	wild bool
}

// Index holds vectors of one dimension. It is safe for concurrent use.
type Index struct {
	dim, stride int

	mu     sync.RWMutex
	chunks [][]int8
	rows   []row
	ids    []string
	byID   map[string]int32
	free   []int32
	scopes map[string]uint32
}

// New returns an empty index for vectors of dim components.
func New(dim int) *Index {
	return &Index{
		dim:    dim,
		stride: (dim + blockSize - 1) / blockSize * blockSize,
		byID:   map[string]int32{},
		scopes: map[string]uint32{},
	}
}

// Dim is the dimension of the indexed vectors.
func (ix *Index) Dim() int { return ix.dim }

// Len is the number of vectors held.
func (ix *Index) Len() int {
	ix.mu.RLock()
	defer ix.mu.RUnlock()
	return len(ix.byID)
}

// Bytes is the memory held by codes, the part that scales with the dimension.
func (ix *Index) Bytes() int64 {
	ix.mu.RLock()
	defer ix.mu.RUnlock()
	return int64(len(ix.chunks)) * chunkRows * int64(ix.stride)
}

func (ix *Index) code(slot int32) []int8 {
	off := int(slot%chunkRows) * ix.stride
	return ix.chunks[slot/chunkRows][off : off+ix.stride : off+ix.stride]
}

// quantized is a vector prepared for the index. Preparing is the expensive
// part of an insert and needs no lock.
type quantized struct {
	code               []int8
	scale, resid, norm float64
	wild               bool
}

func quantize(x []float64, stride int) quantized {
	z := quantized{code: make([]int8, stride)}
	var peak, sum float64
	for _, v := range x {
		peak = max(peak, math.Abs(v)) // max propagates NaN
		sum += v * v
	}
	z.norm = math.Sqrt(sum)
	z.scale = peak / 127
	if math.IsNaN(sum) || math.IsInf(sum, 0) || (peak > 0 && (sum == 0 || z.scale < 1e-150)) {
		z.wild = true
		return z
	}
	if peak == 0 {
		return z
	}
	var err float64
	for i, v := range x {
		c := math.RoundToEven(v / z.scale)
		z.code[i] = int8(max(-127, min(127, c)))
		d := v - float64(z.code[i])*z.scale
		err += d * d
	}
	z.resid = math.Sqrt(err) * (1 + 1e-9)
	return z
}

// Upsert stores or replaces the vector of id. scope is the path of the
// document's parent, for queries limited to part of the hierarchy. x must have Dim
// components.
func (ix *Index) Upsert(id, scope string, x []float64) {
	z := quantize(x, ix.stride)

	ix.mu.Lock()
	defer ix.mu.Unlock()
	slot, ok := ix.byID[id]
	if !ok {
		if n := len(ix.free); n > 0 {
			slot = ix.free[n-1]
			ix.free = ix.free[:n-1]
		} else {
			slot = int32(len(ix.rows))
			if int(slot)%chunkRows == 0 {
				ix.chunks = append(ix.chunks, make([]int8, chunkRows*ix.stride))
			}
			ix.rows = append(ix.rows, row{})
			ix.ids = append(ix.ids, "")
		}
		ix.byID[id] = slot
		ix.ids[slot] = id
	}
	sc, ok := ix.scopes[scope]
	if !ok {
		sc = uint32(len(ix.scopes))
		ix.scopes[scope] = sc
	}
	copy(ix.code(slot), z.code)
	ix.rows[slot] = row{scale: z.scale, resid: z.resid, norm: z.norm, scope: sc, live: true, wild: z.wild}
}

// Delete removes id. Removing an id that is not there is a no-op.
func (ix *Index) Delete(id string) {
	ix.mu.Lock()
	defer ix.mu.Unlock()
	slot, ok := ix.byID[id]
	if !ok {
		return
	}
	delete(ix.byID, id)
	ix.rows[slot] = row{}
	ix.ids[slot] = ""
	ix.free = append(ix.free, slot)
}

// Query is one nearest-neighbour search.
type Query struct {
	Measure Measure
	Vector  []float64
	K       int
	// Scope limits the search to one parent path, and Under to a parent path
	// and everything below it. nil does not limit.
	Scope, Under *string
	// IDs, when non-nil, limits the search to these ids. Unknown ids are
	// ignored.
	IDs []string
	// Workers caps the goroutines used. Zero picks from the amount of work.
	Workers int
}

// Candidate is a row that may be in the answer. Lower is the smallest Key its
// true distance can have.
type Candidate struct {
	ID    string
	Lower float64
}

// Search returns every row that can be among the K nearest, best case first.
// Rows that are not returned are provably not in the answer. all reports that no
// eligible row was left out.
func (ix *Index) Search(q Query) (out []Candidate, all bool) {
	if q.K <= 0 || len(q.Vector) != ix.dim {
		return nil, false
	}
	z := quantize(q.Vector, ix.stride)

	ix.mu.RLock()
	defer ix.mu.RUnlock()

	s := scan{ix: ix, q: &q, z: &z}
	if q.Scope != nil || q.Under != nil {
		s.scopes = make([]bool, len(ix.scopes))
		if q.Scope != nil {
			if sc, ok := ix.scopes[*q.Scope]; ok {
				s.scopes[sc] = true
			}
		} else {
			for path, sc := range ix.scopes {
				rest, ok := strings.CutPrefix(path, *q.Under)
				s.scopes[sc] = ok && (rest == "" || rest[0] == '/')
			}
		}
	}
	n := len(ix.rows)
	if q.IDs != nil {
		s.slots = make([]int32, 0, len(q.IDs))
		for _, id := range q.IDs {
			if slot, ok := ix.byID[id]; ok {
				s.slots = append(s.slots, slot)
			}
		}
		// Memory order, and no row twice.
		slices.Sort(s.slots)
		s.slots = slices.Compact(s.slots)
		n = len(s.slots)
	}
	if n == 0 {
		return nil, true
	}

	w := q.Workers
	if w <= 0 {
		w = min(max(1, runtime.GOMAXPROCS(0)/2), 4)
	}
	w = max(1, min(w, n*ix.stride/minWorkerBytes))
	parts := make([]part, w)
	if w == 1 {
		s.run(&parts[0], 0, n)
	} else {
		var wg sync.WaitGroup
		for i := range parts {
			wg.Add(1)
			go func() {
				defer wg.Done()
				s.run(&parts[i], n*i/w, n*(i+1)/w)
			}()
		}
		wg.Wait()
	}

	// The k-th best worst case over all workers is the cut.
	worst := parts[0].worst
	for _, p := range parts[1:] {
		for _, u := range p.worst.v {
			worst.offer(u, q.K)
		}
	}
	cut := worst.cut(q.K)
	total, seen := 0, 0
	for _, p := range parts {
		total += len(p.hits)
		seen += p.seen
	}
	hits := make([]hit, 0, min(total, 4*q.K))
	for _, p := range parts {
		for _, h := range p.hits {
			if h.lower <= cut {
				hits = append(hits, h)
			}
		}
	}
	slices.SortFunc(hits, func(a, b hit) int {
		switch {
		case a.lower < b.lower:
			return -1
		case a.lower > b.lower:
			return 1
		}
		return int(a.slot) - int(b.slot)
	})
	out = make([]Candidate, len(hits))
	for i, h := range hits {
		out[i] = Candidate{ID: ix.ids[h.slot], Lower: s.key(h.lower)}
	}
	return out, len(hits) == seen
}

// minWorkerBytes is the least code worth handing to another goroutine: a few
// hundred microseconds of scanning.
const minWorkerBytes = 8 << 20

type hit struct {
	slot  int32
	lower float64
}

type part struct {
	hits  []hit
	worst maxHeap
	seen  int // eligible rows
}

type scan struct {
	ix    *Index
	q     *Query
	z     *quantized
	slots []int32
	// scopes, when not nil, says for each interned scope whether it is searched.
	scopes []bool
}

// run scores rows [lo, hi) in "cost" space, a monotone stand-in for the
// distance that needs no division or square root per row:
//
//	dot product  -<q,x>
//	cosine       -<q,x>/|x|
//	euclidean    |x|^2 - 2<q,x>
func (s *scan) run(p *part, lo, hi int) {
	ix, z, k := s.ix, s.z, s.q.K
	qhat := z.norm + z.resid // bounds |t*d|
	cut := math.Inf(1)
	for i := lo; i < hi; i++ {
		slot := int32(i)
		if s.slots != nil {
			slot = s.slots[i]
		}
		r := &ix.rows[slot]
		if !r.live || (s.scopes != nil && !s.scopes[r.scope]) {
			continue
		}
		p.seen++
		if r.wild || z.wild {
			p.hits = append(p.hits, hit{slot, math.Inf(-1)})
			continue
		}
		approx := float64(dot(z.code, ix.code(slot))) * z.scale * r.scale
		e := qhat*r.resid + z.resid*r.norm + slack*z.norm*r.norm
		var lower, upper float64
		switch s.q.Measure {
		case Cosine:
			if r.norm == 0 || z.norm == 0 {
				// Undefined distance: the caller decides, never the bound.
				p.hits = append(p.hits, hit{slot, math.Inf(-1)})
				continue
			}
			inv := 1 / r.norm
			lower, upper = -(approx+e)*inv, -(approx-e)*inv
		case Euclidean:
			n2 := r.norm * r.norm
			g := slack * (n2 + z.norm*z.norm)
			lower, upper = n2-2*(approx+e)-g, n2-2*(approx-e)+g
		default:
			lower, upper = -(approx + e), -(approx - e)
		}
		if lower > cut {
			continue
		}
		p.hits = append(p.hits, hit{slot, lower})
		if upper < cut {
			p.worst.offer(upper, k)
			cut = p.worst.cut(k)
		}
	}
}

// key turns a lower bound on the cost into a lower bound on Key(distance).
func (s *scan) key(cost float64) float64 {
	if math.IsInf(cost, -1) {
		return cost
	}
	n := s.z.norm
	switch s.q.Measure {
	case Cosine:
		return 1 + cost/n - slack
	case Euclidean:
		return math.Sqrt(max(0, cost+n*n)) * (1 - slack)
	default:
		return cost
	}
}

// maxHeap keeps the k smallest values offered, largest on top.
type maxHeap struct{ v []float64 }

func (h *maxHeap) cut(k int) float64 {
	if len(h.v) < k {
		return math.Inf(1)
	}
	return h.v[0]
}

func (h *maxHeap) offer(x float64, k int) {
	if len(h.v) < k {
		h.v = append(h.v, x)
		for i := len(h.v) - 1; i > 0; {
			up := (i - 1) / 2
			if h.v[up] >= h.v[i] {
				break
			}
			h.v[up], h.v[i] = h.v[i], h.v[up]
			i = up
		}
		return
	}
	if x >= h.v[0] {
		return
	}
	h.v[0] = x
	for i := 0; ; {
		c := 2*i + 1
		if c >= k {
			return
		}
		if c+1 < k && h.v[c+1] > h.v[c] {
			c++
		}
		if h.v[i] >= h.v[c] {
			return
		}
		h.v[i], h.v[c] = h.v[c], h.v[i]
		i = c
	}
}
