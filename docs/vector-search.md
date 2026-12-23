# Vector search

Kor answers `find_nearest` from an unmodified Firestore SDK. Results are exact:
the documents returned are the nearest ones, not probably the nearest ones.

```python
db.collection("art").where("museum", "==", "louvre").find_nearest(
    vector_field="embedding", query_vector=Vector(v), limit=20,
    distance_measure=DistanceMeasure.COSINE, distance_result_field="distance")
```

It works without an index, by reading and scoring every document that matches
the filters. That is fine for a few thousand documents.

## Adding an index

```bash
kor index apply -pg-dsn "$KORD_PG_DSN" -file firestore.indexes.json
```

reads the vector indexes in your existing index file. kord notices within 30
seconds and loads the vectors into memory; queries that arrive during the load
wait for it. There is nothing to backfill, and writes do no extra work for it.

Firestore needs a separate vector index for each combination of filter fields.
Kor needs one per vector field and dimension, and folds the rest into it.

**Memory** is about one byte per dimension per document: 222,707 vectors of 1280
dimensions take 275 MB. `kord_vector_index_rows` and `kord_vector_index_bytes`
report it.

**Postgres should have the vectors in its cache** (its own or the operating
system's). They take four bytes per dimension when the values fit float32, which
embeddings do, and eight otherwise. Each query reads a few dozen of them, and
reading 200 took 0.5 ms from cache and 500 ms from a busy disk.

`kord_query_path_total` counts queries served from an index as `vector` and the
others as `vector_scan`.

## How it stays exact

The index holds each vector rounded to eight bits per dimension, along with how
much the rounding lost. That gives an interval that is certain to contain the
true distance. A search compares the intervals and keeps every document that
could be among the nearest, usually a few dozen for a limit of 20.

Those candidates are then read from Postgres, where their distances and filters
are evaluated on the full values. **The index only proposes; the database
decides.** When a filter discards so many candidates that the rest might not be
the nearest, the search is widened or restricted to the documents that pass the
filter. When that is not worth it, the query is answered by the full scan.

## How it stays current

Commits do not touch the index. Each query opens one database snapshot, reads
the change feed for commits the index has not seen, applies them, and searches
in that same snapshot. So a query sees every commit that finished before it
began, including from other kord processes on the same database.

If you prune the change feed, keep at least an hour. An index that has not read
the feed for ten minutes reloads instead of trusting it.

Deleting a whole collection with the admin tools bypasses the feed. The index
notices when a candidate no longer exists, answers from the tables, and reloads.

## Differences from Firestore

- Vector fields inside maps (`meta.embedding`) can be searched. The emulator
  returns nothing for them.
- Listeners on vector queries are refused with `UNIMPLEMENTED`. The emulator
  accepts them, but no SDK offers one.
- Distances can differ from Firestore's in the last digit.

## Speed

Measured with `KOR_VECTOR_BENCH=60000x1280 go test ./internal/store -run
NearestLatencyReport -v` on a laptop (Apple silicon, GOMAXPROCS 8), synthetic
embeddings, from query to decoded documents, everything cached:

| Query | Median | 95th percentile |
|---|---|---|
| 20 nearest | 4.6 ms | 12.6 ms |
| 20 nearest, filter keeps 2.5% | 12.1 ms | 18.0 ms |
| 20 nearest, filter keeps 50% | 3.9 ms | 5.9 ms |
| 1000 nearest | 48 ms | 88 ms |
| 20 nearest, no index | 1.1 s | |

Search time grows with the number of vectors. Measure your own size.

## Upgrading

Kor stores vectors outside the document's JSON since migration 0006. Documents
written before it are still read and searched, and move when they are next
written. **An older kord cannot read documents written by this version**, so
take a backup before upgrading: going back means restoring it.
