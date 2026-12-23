package store

import (
	"context"
	"fmt"
	"math/rand/v2"
	"testing"

	pb "cloud.google.com/go/firestore/apiv1/firestorepb"

	"github.com/omelas-tech/kor/internal/pgtest"
	"github.com/omelas-tech/kor/internal/value"
)

// BenchmarkVectorDocument compares a document holding a 1280-dimension
// embedding in its JSON, as Kor stored it before migration 0006, with the same
// document stored now.
func BenchmarkVectorDocument(b *testing.B) {
	ctx := context.Background()
	s, err := Open(ctx, pgtest.DSN(b))
	if err != nil {
		b.Fatal(err)
	}
	defer s.Close()
	const n = 300
	r := rand.New(rand.NewPCG(1, 1))
	for i := range n {
		xs := make([]float64, 1280)
		for j := range xs {
			xs[j] = float64(float32(r.NormFloat64()))
		}
		fields := map[string]*pb.Value{"title": str(fmt.Sprint(i)), "year": integer(int64(i)), "embedding": vec(xs...)}
		for _, coll := range []string{"split", "inline"} {
			name := fmt.Sprintf("%s/%s/%d", vecParent, coll, i)
			if _, _, err := s.Commit(ctx, []*pb.Write{setWrite(name, fields)}); err != nil {
				b.Fatal(err)
			}
			if coll == "inline" {
				data, err := value.MarshalFields(fields)
				if err != nil {
					b.Fatal(err)
				}
				if _, err := s.Pool.Exec(ctx, `UPDATE documents SET data = $1, has_vectors = false WHERE name = $2`, data, name); err != nil {
					b.Fatal(err)
				}
				if _, err := s.Pool.Exec(ctx, `DELETE FROM document_vectors WHERE doc_name = $1`, name); err != nil {
					b.Fatal(err)
				}
			}
		}
	}
	for _, coll := range []string{"inline", "split"} {
		var size int64
		if err := s.Pool.QueryRow(ctx, `
			SELECT avg(pg_column_size(data) + coalesce((SELECT sum(pg_column_size(v.data)) FROM document_vectors v WHERE v.doc_name = name), 0))::bigint
			FROM documents WHERE collection_id = $1`, coll).Scan(&size); err != nil {
			b.Fatal(err)
		}
		b.Run("read/"+coll, func(b *testing.B) {
			for i := range b.N {
				if _, err := s.GetDocuments(ctx, []string{fmt.Sprintf("%s/%s/%d", vecParent, coll, i%n)}); err != nil {
					b.Fatal(err)
				}
			}
			b.ReportMetric(float64(size), "stored-B/doc")
		})
	}
	// There is no inline counterpart: writes no longer produce that form.
	b.Run("update-title/split", func(b *testing.B) {
		for i := range b.N {
			if _, _, err := s.Commit(ctx, []*pb.Write{{
				Operation: &pb.Write_Update{Update: &pb.Document{
					Name: fmt.Sprintf("%s/split/%d", vecParent, i%n), Fields: map[string]*pb.Value{"title": str(fmt.Sprint(i))}}},
				UpdateMask: &pb.DocumentMask{FieldPaths: []string{"title"}},
			}}); err != nil {
				b.Fatal(err)
			}
		}
	})
}
