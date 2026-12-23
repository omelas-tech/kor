-- Vectors in their own table, as packed floats.
--
-- Inline, every component of an embedding is its own tagged JSON object: a
-- 1280-dimension vector costs tens of kilobytes, puts one containment-index
-- entry per component into documents_gin, and is parsed again on every read of
-- the document. Packed, the same vector is about 5 KB in one value that nothing
-- indexes.
--
-- The document's JSON keeps {"v": ord} where the vector was. ord numbers the
-- document's vectors in field-path order. Only vectors reachable through maps
-- move here; one inside an array has no field path and stays inline. Documents
-- written before this migration keep inline vectors until their next write, and
-- both forms read back the same.
--
-- A kord binary older than this migration cannot read a {"v": ord} document. It
-- fails with "unknown tag" rather than returning the document without its
-- vector, so going back means restoring a backup or re-importing.
CREATE TABLE document_vectors (
    doc_name      text    NOT NULL COLLATE "C"
                  REFERENCES documents (name) ON DELETE CASCADE,
    ord           integer NOT NULL,
    collection_id text    NOT NULL COLLATE "C",
    field_path    text    NOT NULL COLLATE "C",
    data          bytea   NOT NULL,
    PRIMARY KEY (doc_name, ord)
);
-- Float bytes do not compress; EXTERNAL saves Postgres the attempt.
ALTER TABLE document_vectors ALTER COLUMN data SET STORAGE EXTERNAL;
-- Loading every vector of one field.
CREATE INDEX document_vectors_field_idx ON document_vectors (collection_id, field_path);

-- Lets a read skip document_vectors for the documents that have none, which is
-- nearly all of them. A constant default does not rewrite the table.
ALTER TABLE documents ADD COLUMN has_vectors boolean NOT NULL DEFAULT false;

-- Registered vector indexes. Each is held in memory by kord and rebuilt from
-- document_vectors at start-up, so there are no entries to store or backfill.
CREATE TABLE vector_index_defs (
    spec          text PRIMARY KEY COLLATE "C",
    registered_at timestamptz NOT NULL DEFAULT now()
);
