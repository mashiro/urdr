# Batch view read benchmark

Measured on 2026-12-10 on an Apple M3 with Docker-managed PostgreSQL.
Run from the repository root:

```sh
mise run bench -bench=BenchmarkViewReadMany -benchtime=1s -count=3
```

Each operation reads the entire page and decodes protobuf messages. These are
local microbenchmarks, not HTTP throughput or a production capacity estimate.
The median of three runs was:

| Rows | Repeated Get | GetMany | Speedup |
| --- | --- | --- | --- |
| 10 | 1.731 ms | 0.192 ms | 9.0x |
| 100 | 17.411 ms | 0.253 ms | 68.8x |

Allocations fell from 190 to 91 per 10-row operation and from 1991 to 826 per
100-row operation. The benchmark uses a fixed-version StreamView; an active
View also resolves its version once per batch. It does not await a consistency
barrier or include a telemetry exporter.

A separate HTTP smoke test sent 10 unique IDs, a missing ID and a duplicate
to the cart example's GetCarts method. It returned 10 rows. otelop trace
`77491bc43af927dda0da9ac55ac34309` recorded the query:

```sql
SELECT key, data FROM urdr_view_cart_summaries_v1 WHERE key = ANY($1)
```

There was one row-reading execution span (10 affected rows), plus a nested
prepared-statement span carrying the same SQL. Those are not two independent
row reads. The smoke trace is query-shape evidence, not latency benchmark
evidence; concurrent checks and cold connection preparation can affect it.
