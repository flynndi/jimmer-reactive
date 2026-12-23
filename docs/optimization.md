# Deferred query optimizations

**Status: deferred.** The current list path keeps a borrowed connection until the query callback finishes, including mapping. No automatic early return or direct pool execution is enabled. See [SQL execution](sql.md), [connection ownership](transaction.md) and the separate [streaming implementation](streaming.md).

## Why this is deferred

A previous local HTTP experiment used Quarkus 4.0.1, Vert.x 5.2.3 and PostgreSQL 17.12. The workload used 1,000 persistent HTTP connections and 64 database connections, reading 100 rows of 10 columns per query. Across six runs with 377,736 reactive requests, the equally weighted means per run were:

| Interval | Mean |
| --- | ---: |
| Connection acquired to start of release | 8.033 ms |
| SQL submission to receipt of complete result | 8.016 ms |
| Receipt to start of release | 0.016 ms |
| Start to end of release | 0.004 ms |

Only part of the 16 µs after receipt could be moved outside the lease. These are historical baseline observations. Neither alternative has a measured performance gain. Revisit if pool queueing coincides with a substantial mapping cost, for example complex projections, JSON decoding or a custom scalar provider.

## Eligibility for a future experiment

Decide at [QueryExecution](../jimmer-reactive-sql/src/main/java/io/github/flynndi/jimmer/reactive/impl/QueryExecution.java) after validating the binding and handling `limit(0)`. The generic select path also serves mutation `RETURNING` and secondary loads. Keep their behavior intact.

- Start with Vert.x PostgreSQL, one read-only root query, purpose `QUERY`, and no lock. Use [QueryPlan](../jimmer-reactive-sql/src/main/java/org/babyfish/jimmer/sql/ast/impl/query/QueryPlan.java) to check the original query.
- Confirm with [QueryRows](../jimmer-reactive-sql/src/main/java/io/github/flynndi/jimmer/reactive/impl/QueryRows.java) that the projection needs no association query or transient resolver.
- Exclude caller-bound connections, active framework transactions, read routing, caches, custom executors, multi-statement pages, streams and writes. Resolve ownership at execution time.
- Use the existing path if eligibility is uncertain. After submission, a failure must never trigger a second execution. Keep SQL, bindings, dialect checks and error translation observable.

## Alternative A — release before mapping

Acquire a connection using the current manager. Run the statement and wait for the complete driver result. Release only the lease acquired for this operation, wait for release to finish, then map the rows with the existing readers and converters.

[VertxReactiveConnection](../jimmer-reactive-vertx/src/main/java/io/github/flynndi/jimmer/reactive/vertx/VertxReactiveConnection.java) retains driver rows and converts some values lazily. Demonstrate that binary, array, numeric and JSON values remain valid after connection reuse. Include any defensive copies in the cost measurement. Check cancellation while queued, in flight and during release. A cancelled operation must still release once, without starting unnecessary mapping.

## Alternative B — direct pool execution

Investigate `pool.preparedQuery(sql).execute(tuple)` inside the Vert.x adapter. Pool execution still needs a connection. It may already recycle the lease before signaling a complete result, so compare the two alternatives independently. Preserve parameter rendering, PostgreSQL conversions and driver validation. Keep framework transaction detection in the integration module.

Verify that the first SELECT in a transaction still enlists, rollback works and a second data source is rejected. With a pool of one, queue a query behind a held lease, cancel it and verify at the database that it never ran. See [TransactionalPoolTest](../quarkus-jimmer-reactive/integration-tests-java/src/test/java/io/github/flynndi/jimmer/reactive/quarkus/it/postgres/transaction/TransactionalPoolTest.java) and [ConnectionCancellationTest](../jimmer-reactive-sql/src/test/java/io/github/flynndi/jimmer/reactive/ConnectionCancellationTest.java).

Measure each candidate against the same baseline under the same load. Compare throughput, latency percentiles, pool wait, lease time, CPU, allocation and cancellation behavior before deciding whether to change the default.
