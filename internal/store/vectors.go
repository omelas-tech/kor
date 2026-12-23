package store

import (
	"context"
	"fmt"

	"github.com/jackc/pgx/v5"

	"github.com/omelas-tech/kor/internal/value"
)

// writeVectors makes document_vectors hold exactly vecs for a document that had
// stored vectors there before. Vectors that did not change are left alone: they
// are most of the document's bytes, and most writes touch other fields.
func writeVectors(ctx context.Context, tx pgx.Tx, name, collectionID string, vecs []value.VectorField, stored int) error {
	if len(vecs) > 0 {
		ords := make([]int32, len(vecs))
		paths := make([]string, len(vecs))
		data := make([][]byte, len(vecs))
		for i, v := range vecs {
			ords[i], paths[i], data[i] = int32(i), v.Path, v.Data
		}
		if _, err := tx.Exec(ctx, `
			INSERT INTO document_vectors AS old (doc_name, ord, collection_id, field_path, data)
			SELECT $1, ord, $2, path, data
			FROM unnest($3::int[], $4::text[], $5::bytea[]) AS new (ord, path, data)
			ON CONFLICT (doc_name, ord) DO UPDATE SET field_path = excluded.field_path, data = excluded.data
			WHERE (old.field_path, old.data) IS DISTINCT FROM (excluded.field_path, excluded.data)`,
			name, collectionID, ords, paths, data); err != nil {
			return fmt.Errorf("store: write vectors of %s: %w", name, err)
		}
	}
	if stored > len(vecs) {
		if _, err := tx.Exec(ctx,
			`DELETE FROM document_vectors WHERE doc_name = $1 AND ord >= $2`, name, len(vecs)); err != nil {
			return fmt.Errorf("store: clear vectors of %s: %w", name, err)
		}
	}
	return nil
}
