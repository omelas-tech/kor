package value

import (
	"math"
	"math/rand/v2"
	"testing"

	pb "cloud.google.com/go/firestore/apiv1/firestorepb"
	"google.golang.org/protobuf/proto"
)

func testVector(xs ...float64) *pb.Value {
	elems := make([]*pb.Value, len(xs))
	for i, x := range xs {
		elems[i] = &pb.Value{ValueType: &pb.Value_DoubleValue{DoubleValue: x}}
	}
	return testMap(map[string]*pb.Value{
		"__type__": {ValueType: &pb.Value_StringValue{StringValue: "__vector__"}},
		"value":    {ValueType: &pb.Value_ArrayValue{ArrayValue: &pb.ArrayValue{Values: elems}}},
	})
}

func testMap(fields map[string]*pb.Value) *pb.Value {
	return &pb.Value{ValueType: &pb.Value_MapValue{MapValue: &pb.MapValue{Fields: fields}}}
}

func TestPackVectorIsBitExact(t *testing.T) {
	r := rand.New(rand.NewPCG(1, 1))
	special := []float64{0, math.Copysign(0, -1), math.Inf(1), math.Inf(-1), math.NaN(),
		math.MaxFloat64, math.SmallestNonzeroFloat64, math.MaxFloat32, math.SmallestNonzeroFloat32, 0.1, 1e-40}
	for trial := range 3000 {
		xs := make([]float64, 1+r.IntN(40))
		for i := range xs {
			switch trial % 3 {
			case 0:
				xs[i] = float64(float32(r.NormFloat64()))
			case 1:
				xs[i] = math.Float64frombits(r.Uint64())
			default:
				xs[i] = special[r.IntN(len(special))]
			}
		}
		data, ok := PackVector(testVector(xs...))
		if !ok {
			t.Fatalf("%v was not packed", xs)
		}
		if trial%3 == 0 && len(data) != 1+4*len(xs) {
			t.Fatalf("float32 vector of %d took %d bytes", len(xs), len(data))
		}
		got, err := VectorComponents(data)
		if err != nil {
			t.Fatal(err)
		}
		for i := range xs {
			if math.Float64bits(got[i]) != math.Float64bits(xs[i]) {
				t.Fatalf("component %d: %x became %x", i, math.Float64bits(xs[i]), math.Float64bits(got[i]))
			}
		}
	}
}

func TestSplitFieldsPathsAndOrder(t *testing.T) {
	fields := map[string]*pb.Value{
		"z": testVector(1),
		"a": testMap(map[string]*pb.Value{"we ird": testVector(2), "b": testVector(3)}),
	}
	for range 20 { // map iteration order must not leak into the numbering
		data, vecs, err := SplitFields(fields)
		if err != nil {
			t.Fatal(err)
		}
		if len(vecs) != 3 || vecs[0].Path != "a.b" || vecs[1].Path != "a.`we ird`" || vecs[2].Path != "z" {
			t.Fatalf("got %v", vecs)
		}
		got, err := JoinFields(data, [][]byte{vecs[0].Data, vecs[1].Data, vecs[2].Data})
		if err != nil {
			t.Fatal(err)
		}
		if !proto.Equal(testMap(got), testMap(fields)) {
			t.Fatalf("got %v", got)
		}
		// A lost vector is an error, never a document without its field.
		if _, err := JoinFields(data, [][]byte{vecs[0].Data}); err == nil {
			t.Fatal("a missing vector went unnoticed")
		}
	}
}

func TestLookalikesStayInline(t *testing.T) {
	str := func(s string) *pb.Value { return &pb.Value{ValueType: &pb.Value_StringValue{StringValue: s}} }
	extra := testVector(1)
	extra.GetMapValue().Fields["more"] = str("x")
	ints := testVector(1)
	ints.GetMapValue().Fields["value"].GetArrayValue().Values[0] = &pb.Value{ValueType: &pb.Value_IntegerValue{IntegerValue: 1}}
	notArray := testVector(1)
	notArray.GetMapValue().Fields["value"] = str("x")
	for name, v := range map[string]*pb.Value{
		"extra key": extra, "integer component": ints, "value is no array": notArray,
		"empty": testVector(), "string": str("x"),
	} {
		fields := map[string]*pb.Value{"f": v}
		data, vecs, err := SplitFields(fields)
		if err != nil || len(vecs) != 0 {
			t.Fatalf("%s: vecs=%v err=%v", name, vecs, err)
		}
		if got, err := UnmarshalFields(data); err != nil || !proto.Equal(testMap(got), testMap(fields)) {
			t.Fatalf("%s: got %v, %v", name, got, err)
		}
	}
}

func TestVectorComponentsRejectsCorruptData(t *testing.T) {
	for _, b := range [][]byte{nil, {4}, {4, 1, 2, 3}, {8, 1, 2, 3, 4}, {5, 1, 2, 3, 4, 5}} {
		if _, err := VectorComponents(b); err == nil {
			t.Errorf("%v was accepted", b)
		}
	}
}
