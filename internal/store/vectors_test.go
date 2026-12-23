package store

import (
	"context"
	"fmt"
	"math"
	"testing"

	pb "cloud.google.com/go/firestore/apiv1/firestorepb"
	"google.golang.org/protobuf/proto"

	"github.com/omelas-tech/kor/internal/query"
	"github.com/omelas-tech/kor/internal/value"
)

const vecParent = "projects/p/databases/(default)/documents"

func vecName(id string) string { return vecParent + "/art/" + id }

func double(f float64) *pb.Value {
	return &pb.Value{ValueType: &pb.Value_DoubleValue{DoubleValue: f}}
}

func mapOf(fields map[string]*pb.Value) *pb.Value {
	return &pb.Value{ValueType: &pb.Value_MapValue{MapValue: &pb.MapValue{Fields: fields}}}
}

func arrayOf(vs ...*pb.Value) *pb.Value {
	return &pb.Value{ValueType: &pb.Value_ArrayValue{ArrayValue: &pb.ArrayValue{Values: vs}}}
}

func vec(xs ...float64) *pb.Value {
	vs := make([]*pb.Value, len(xs))
	for i, x := range xs {
		vs[i] = double(x)
	}
	return mapOf(map[string]*pb.Value{"__type__": str("__vector__"), "value": arrayOf(vs...)})
}

func mustCommit(t *testing.T, s *Store, ws ...*pb.Write) {
	t.Helper()
	if _, _, err := s.Commit(context.Background(), ws); err != nil {
		t.Fatal(err)
	}
}

func wantFields(t *testing.T, s *Store, name string, want map[string]*pb.Value) {
	t.Helper()
	docs, err := s.GetDocuments(context.Background(), []string{name})
	if err != nil {
		t.Fatal(err)
	}
	if docs[name] == nil {
		t.Fatalf("%s is missing", name)
	}
	if got := docs[name].Fields; !proto.Equal(mapOf(got), mapOf(want)) {
		t.Fatalf("%s:\n got %v\nwant %v", name, got, want)
	}
}

func countRows(t *testing.T, s *Store, sql string, args ...any) int {
	t.Helper()
	var n int
	if err := s.Pool.QueryRow(context.Background(), sql, args...).Scan(&n); err != nil {
		t.Fatal(err)
	}
	return n
}

func sideRows(t *testing.T, s *Store, name string) int {
	return countRows(t, s, `SELECT count(*) FROM document_vectors WHERE doc_name = $1`, name)
}

func TestVectorsLiveOutsideTheJSON(t *testing.T) {
	s := openStore(t)
	name := vecName("a")
	fields := map[string]*pb.Value{
		"title":     str("x"),
		"embedding": vec(0.5, -0.25, 3),                                              // exact as float32
		"precise":   vec(0.1, math.Inf(1), math.Copysign(0, -1)),                     // needs float64
		"nested":    mapOf(map[string]*pb.Value{"deep": vec(1, 2), "n": integer(1)}), // inside a map
		"list":      arrayOf(vec(7, 8), str("y")),                                    // inside an array: stays inline
		"empty":     vec(),
		"odd key.":  vec(4),
	}
	mustCommit(t, s, setWrite(name, fields))
	wantFields(t, s, name, fields)
	if n := sideRows(t, s, name); n != 4 {
		t.Fatalf("%d vectors outside the JSON, want 4", n)
	}
	if n := countRows(t, s, `SELECT count(*) FROM documents WHERE name = $1 AND data::text LIKE '%0.25%'`, name); n != 0 {
		t.Fatal("components are still in the JSON")
	}
}

func TestVectorsFollowTheirDocument(t *testing.T) {
	s := openStore(t)
	name := vecName("a")
	two := map[string]*pb.Value{"a": vec(1, 2), "b": vec(3, 4), "t": str("x")}
	mustCommit(t, s, setWrite(name, two))

	// Dropping the first vector renumbers the second.
	one := map[string]*pb.Value{"b": vec(3, 4), "t": str("y")}
	mustCommit(t, s, setWrite(name, one))
	wantFields(t, s, name, one)
	if n := sideRows(t, s, name); n != 1 {
		t.Fatalf("%d side rows after dropping a vector, want 1", n)
	}

	// A merge that does not mention the vector keeps it.
	mustCommit(t, s, &pb.Write{
		Operation:  &pb.Write_Update{Update: &pb.Document{Name: name, Fields: map[string]*pb.Value{"t": str("z")}}},
		UpdateMask: &pb.DocumentMask{FieldPaths: []string{"t"}},
	})
	wantFields(t, s, name, map[string]*pb.Value{"b": vec(3, 4), "t": str("z")})

	none := map[string]*pb.Value{"t": str("w")}
	mustCommit(t, s, setWrite(name, none))
	wantFields(t, s, name, none)
	if n := sideRows(t, s, name); n != 0 {
		t.Fatalf("%d side rows after dropping every vector", n)
	}

	mustCommit(t, s, setWrite(name, two))
	mustCommit(t, s, &pb.Write{Operation: &pb.Write_Delete{Delete: name}})
	if n := sideRows(t, s, name); n != 0 {
		t.Fatalf("%d side rows outlived the document", n)
	}

	mustCommit(t, s, setWrite(name, two))
	if _, err := s.DropCollection(context.Background(), "art", 10, nil); err != nil {
		t.Fatal(err)
	}
	if n := sideRows(t, s, name); n != 0 {
		t.Fatalf("%d side rows outlived the collection", n)
	}
}

// An unchanged vector must not be rewritten when another field changes: it is
// by far the largest part of the document.
func TestUnchangedVectorIsNotRewritten(t *testing.T) {
	s := openStore(t)
	name := vecName("a")
	version := func() (v string) {
		if err := s.Pool.QueryRow(context.Background(),
			`SELECT ctid::text FROM document_vectors WHERE doc_name = $1`, name).Scan(&v); err != nil {
			t.Fatal(err)
		}
		return v
	}
	mustCommit(t, s, setWrite(name, map[string]*pb.Value{"v": vec(1, 2), "t": str("x")}))
	before := version()
	mustCommit(t, s, setWrite(name, map[string]*pb.Value{"v": vec(1, 2), "t": str("y")}))
	if version() != before {
		t.Fatal("an unchanged vector was rewritten")
	}
	mustCommit(t, s, setWrite(name, map[string]*pb.Value{"v": vec(1, 3), "t": str("y")}))
	if version() == before {
		t.Fatal("a changed vector was not rewritten")
	}
}

// Rows written before vectors had their own table keep their components in the
// JSON, and both forms must behave the same in every read path.
func TestInlineAndSplitVectorsBehaveAlike(t *testing.T) {
	s := openStore(t)
	ctx := context.Background()
	mustCommit(t, s,
		setWrite(vecName("new"), map[string]*pb.Value{"v": vec(1, 2), "m": mapOf(map[string]*pb.Value{"v": vec(5)})}),
		setWrite(vecName("old"), map[string]*pb.Value{"x": integer(1)}),
		setWrite(vecName("other"), map[string]*pb.Value{"v": vec(9, 9)}))
	fields := map[string]*pb.Value{"v": vec(1, 2), "m": mapOf(map[string]*pb.Value{"v": vec(5)})}
	inline, err := value.MarshalFields(fields)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := s.Pool.Exec(ctx, `UPDATE documents SET data = $1 WHERE name = $2`, inline, vecName("old")); err != nil {
		t.Fatal(err)
	}
	wantFields(t, s, vecName("old"), fields)
	wantFields(t, s, vecName("new"), fields)

	run := func(field string, op pb.StructuredQuery_FieldFilter_Operator, operand *pb.Value) string {
		t.Helper()
		q, err := query.Parse(vecParent, &pb.StructuredQuery{
			From: []*pb.StructuredQuery_CollectionSelector{{CollectionId: "art"}},
			Where: &pb.StructuredQuery_Filter{FilterType: &pb.StructuredQuery_Filter_FieldFilter{
				FieldFilter: &pb.StructuredQuery_FieldFilter{
					Field: &pb.StructuredQuery_FieldReference{FieldPath: field}, Op: op, Value: operand}}},
		})
		if err != nil {
			t.Fatal(err)
		}
		var ids []string
		if err := s.RunQuery(ctx, q, func(d *Doc) error {
			ids = append(ids, d.Name[len(vecParent+"/art/"):])
			if !proto.Equal(mapOf(d.Fields), mapOf(fields)) {
				t.Errorf("%s came back as %v", d.Name, d.Fields)
			}
			return nil
		}); err != nil {
			t.Fatal(err)
		}
		return fmt.Sprint(ids)
	}
	eq := pb.StructuredQuery_FieldFilter_EQUAL
	if got := run("v", eq, vec(1, 2)); got != "[new old]" {
		t.Errorf("vector equality: %s", got)
	}
	if got := run("m", eq, mapOf(map[string]*pb.Value{"v": vec(5)})); got != "[new old]" {
		t.Errorf("equality on a map holding a vector: %s", got)
	}

	// The next write moves an old row over.
	mustCommit(t, s, setWrite(vecName("old"), fields))
	if n := sideRows(t, s, vecName("old")); n != 2 {
		t.Errorf("rewritten row has %d side rows, want 2", n)
	}
	wantFields(t, s, vecName("old"), fields)
}

// Vectors and the JSON that points at them come from one snapshot. A reader
// that fetched them separately could pair one version with another.
func TestVectorReadsAreNotTorn(t *testing.T) {
	s := openStore(t)
	ctx := context.Background()
	name := vecName("a")
	write := func(n float64) *pb.Write {
		return setWrite(name, map[string]*pb.Value{"n": double(n), "v": vec(n, n, n)})
	}
	mustCommit(t, s, write(0))
	done := make(chan error, 1)
	go func() {
		for i := range 400 {
			if _, _, err := s.Commit(ctx, []*pb.Write{write(float64(i))}); err != nil {
				done <- err
				return
			}
		}
		done <- nil
	}()
	for {
		select {
		case err := <-done:
			if err != nil {
				t.Fatal(err)
			}
			return
		default:
		}
		docs, err := s.GetDocuments(ctx, []string{name})
		if err != nil {
			t.Fatal(err)
		}
		f := docs[name].Fields
		if n := f["n"].GetDoubleValue(); !proto.Equal(f["v"], vec(n, n, n)) {
			t.Fatalf("torn read: n=%v with %v", n, f["v"])
		}
	}
}
