# Query streaming

[ReactiveTypedRootQuery](../jimmer-reactive-sql/src/main/java/io/github/flynndi/jimmer/reactive/ReactiveTypedRootQuery.java) exposes `stream()` and `stream(int batchSize)`
on configured and merged queries. Each subscription executes independently on first positive demand.
The default size comes from `getDefaultBatchSize()`, initially 128. A positive explicit size sets the maximum
root rows in a Jimmer batch and the preferred driver fetch size. SQL `limit(n)` constrains query results.

Keep the transaction alive throughout consumption and cleanup. A slow subscriber can hold a pool slot
even when it has stopped requesting rows. The framework owns commit, rollback and release.
See [transaction ownership](transaction.md) and [driver selection](drivers.md).

## Entry points

| API | How to preserve the connection scope |
| --- | --- |
| Java `Flow.Publisher` | Complete consumption inside the active transaction. For `withConnection`, return a stage that tracks consumption inside the callback. |
| [Quarkus](../quarkus-jimmer-reactive/runtime/src/main/java/io/github/flynndi/jimmer/reactive/quarkus/MutinyTypedRootQuery.java) `Multi` | Call the CDI `@Transactional` method on a safe duplicated Vert.x event-loop context. On Quarkus 4.0.1 consume the `Multi` within the returned `Uni`, e.g. `rows.select().first(2).collect().asList()`. Returning `Multi` directly from this interceptor can fail with `ClassCastException`. |
| [Spring](../jimmer-reactive-spring-boot/jimmer-reactive-spring-boot-starter/src/main/java/io/github/flynndi/jimmer/reactive/spring/ReactorTypedRootQuery.java) `Flux` | A proxied reactive `@Transactional` method can return a `Flux`. Bind the manager from Reactor context per subscriber and adapt the publisher through `JdkFlowAdapter`. |
| [Kotlin](../jimmer-reactive-sql-kotlin/src/main/kotlin/io/github/flynndi/jimmer/reactive/kt/ReactiveKConfigurableRootQuery.kt) `Flow` | Collect inside the scope. `asFlow()` uses a coroutine buffer capped at `min(batchSize, 128)` by the adapter. Downstream operators can change demand. Framework Kotlin clients retain `Multi` and `Flux`. |

A consumer that takes the first rows inside the transaction can finish successfully and commit.
Cancelling the outer transactional publisher can instead roll back earlier writes. In Quarkus, returning
`Uni<Multi<T>>` lets the transaction finish before row consumption. Exercise both outcomes with a single
pool connection and verify the next transaction can use it.

## Execution and backpressure

1. [QueryExecution](../jimmer-reactive-sql/src/main/java/io/github/flynndi/jimmer/reactive/impl/QueryExecution.java) creates one [QuerySubscription](../jimmer-reactive-sql/src/main/java/io/github/flynndi/jimmer/reactive/impl/QuerySubscription.java)
   per subscriber. The core borrows no connection before the first positive request. A framework may
   already have acquired a connection to start the enclosing transaction.
   On demand, validate the binding even for `limit(0)`. Zero limit completes immediately for a valid binding.
   Reject row locks before borrowing. Reuse the ordinary query plan, filters, SQL rendering and read routing.
2. [StatementExecution](../jimmer-reactive-sql/src/main/java/io/github/flynndi/jimmer/reactive/impl/StatementExecution.java) requires an active transaction on the selected connection.
   [ReactiveExecutor](../jimmer-reactive-sql/src/main/java/io/github/flynndi/jimmer/reactive/ReactiveExecutor.java) decorators must implement `stream` explicitly to preserve policy.
   [ReactiveConnection.stream](../jimmer-reactive-sql/src/main/java/io/github/flynndi/jimmer/reactive/ReactiveConnection.java) signals rows to a subscriber. Its `CompletionStage<Void>`
   tracks driver cleanup, which may outlive cancellation or the final row.
3. `QuerySubscription.drain` reserves `min(pending, batchSize)` rows and tracks outstanding demand.
   Request the next group only when the previous group has finished. Saturate unbounded demand at
   `Long.MAX_VALUE`. Concurrent or reentrant `request` calls update counters under the monitor.
   Invoke subscribers and drivers outside the monitor. A driver emitting without demand fails the query.
4. [QueryRows](../jimmer-reactive-sql/src/main/java/io/github/flynndi/jimmer/reactive/impl/QueryRows.java) decodes each row with the existing Jimmer reader before the callback returns.
   Scalar columns, ID views and projections fully satisfied by the root SQL can be delivered immediately.
   Use a tuple for nullable columns. A null root element fails with `IllegalStateException`.
5. A non-positive batch size or demand fails with `IllegalArgumentException`. The Java core validates batch size
   when constructing the publisher. Wrappers that defer construction can report the error at subscription.
   Invalid initial demand fails before borrowing. A later invalid request cancels and drains the active read.

## Driver behavior

Delivery to the subscriber respects demand. Drivers can prefetch, buffer or drain additional rows.
The table summarizes observations with the [pinned versions](../gradle/libs.versions.toml).
**Follow-up** means the adapter can run additional SQL on the same transaction while a root stream is paused.

| Product | Vert.x 5.2.3 | R2DBC | Follow-up |
| --- | --- | --- | --- |
| PostgreSQL | Reads with a cursor | 1.1.3.RELEASE can prefetch another window | Vert.x |
| MySQL | Server cursor | 1.4.3 may fetch and discard remaining rows after cancellation | Vert.x |
| MariaDB | Uses the MySQL client cursor | 1.4.2 ignores fetch size. Server prepares with pipelining have produced decode errors on cancellation. | Vert.x |
| SQL Server | Direct execution can return the full result in one read | 1.0.7.RELEASE can use a cursor. A paused large multi-statement response in direct mode can disconnect. | Neither |
| Oracle | JDBC prefetch may exceed requested rows | 1.3.0 supports ordinary columns. BLOB, CLOB and NCLOB fail during row mapping. | R2DBC, ordinary columns |
| H2 | JDBC bridge rejects streaming before prepare | 1.1.0.RELEASE may evaluate all rows before the first delivery | Neither |

For a plain read, use the driver's streaming API even if its fetch size is only a hint. Surface driver errors.
Avoid automatic fallback to `execute()` or replay after partial delivery. The H2 JDBC bridge lacks explicit cursor
and statement close commands. Use pagination or `execute()` there. Oracle R2DBC checks LOB metadata inside
`Result.map`, so SQL can already have executed and empty results do not trigger that check.

## Fetcher and resolver batches

- A projection needing extra work asks `streamBatchExecutor()` for a safe continuation executor.
  Its default is `null`. Unsupported projections fail with `UnsupportedOperationException` before root SQL.
  [R2DBC PostgreSQL](../jimmer-reactive-r2dbc/src/test/java/io/github/flynndi/jimmer/reactive/r2dbc/postgres/PostgresFetchSizeTest.java) queues a second statement behind the open
  root exchange. Waiting for the second result before requesting the next root batch would deadlock.
  Choose a single-statement JOIN, page the query, or call `execute()`.
- Buffer decoded objects for one requested group. Resolve a full group or the short final group at EOF.
  Reuse association loading, per-batch ID deduplication, resolver batching and the bound connection.
  Run tuple and DTO conversion in original row order. Withhold further root demand until emission finishes.
  An individual parent can still have a large collection.
- The [PostgreSQL Fetcher test](../jimmer-reactive-vertx/src/test/java/io/github/flynndi/jimmer/reactive/vertx/postgres/PostgresStreamFetchTest.java) loads three children sharing
  one parent. A root batch of two needs two follow-up queries, while one-at-a-time demand needs three.
  Keep parent deduplication local to each batch.
- Both a full final group and a short one can finish after cursor close. `withStreamBatches` lets a framework
  track the subscription through the final resolver. `QuerySubscription.afterClose` waits for outstanding
  assembly before the lease ends. Cancelled callbacks must suppress new SQL and downstream delivery.

## Cleanup and failures

- [VertxCursor](../jimmer-reactive-vertx/src/main/java/io/github/flynndi/jimmer/reactive/vertx/VertxCursor.java) schedules prepare, read and close on the owning context.
  Keep surplus rows in `pending` until demand resumes. Close the cursor before the prepared statement,
  checking transaction identity before each command. Preserve a stale-owner error alongside the primary
  failure. [Quarkus](../quarkus-jimmer-reactive/runtime/src/main/java/io/github/flynndi/jimmer/reactive/quarkus/runtime/JimmerTransactionalConnection.java) tracks cursor closure and asynchronous
  batch work independently so early completion can cancel both.
- [R2dbcRowStream](../jimmer-reactive-r2dbc/src/main/java/io/github/flynndi/jimmer/reactive/r2dbc/R2dbcRowStream.java) defers driver subscription until positive demand and defers
  reentrant requests until `onSubscribe` returns. [R2dbcReactiveConnection](../jimmer-reactive-r2dbc/src/main/java/io/github/flynndi/jimmer/reactive/r2dbc/R2dbcReactiveConnection.java)
  uses a same-session `validate(REMOTE)` round trip after cancellation or mapping failure when the transaction
  remains active. A PostgreSQL server error can abort the transaction, so recovery belongs to its owner.
  [Spring](../jimmer-reactive-spring-boot/jimmer-reactive-spring-boot-starter/src/main/java/io/github/flynndi/jimmer/reactive/spring/transaction/SpringConnectionManager.java) counts pending operations in one synchronization per
  transaction and waits for cleanup before returning the connection.
- A cancelled subscriber receives no terminal signal. Log cleanup failures on that path. Otherwise, deliver
  completion or failure after cleanup and release. Keep secondary failures suppressed on the primary error.
  [FailureTranslation](../jimmer-reactive-sql/src/main/java/io/github/flynndi/jimmer/reactive/impl/FailureTranslation.java) translates once after work settles and matches the
  primary failure with its own rendered SQL, bindings and purpose (`QUERY` or `LOAD`).

## Verification

Run `./gradlew :jimmer-reactive-sql:test --tests '*QueryStream*'`. Preserve [reentrant demand](../jimmer-reactive-sql/src/test/java/io/github/flynndi/jimmer/reactive/impl/QueryStreamDemandTest.java),
[batch lifetime](../jimmer-reactive-sql/src/test/java/io/github/flynndi/jimmer/reactive/impl/QueryStreamBatchLifecycleTest.java) and [failure attribution](../jimmer-reactive-sql/src/test/java/io/github/flynndi/jimmer/reactive/impl/QueryStreamFailureTest.java).
Use [PostgresStreamTests](../jimmer-reactive-sql/src/testFixtures/java/io/github/flynndi/jimmer/reactive/testing/PostgresStreamTests.java) to distinguish delivered rows, mapped rows and server work.
Before enabling follow-ups, pause the root, read uncommitted data on its connection, resume in order, cancel,
and verify transaction reuse. See [Vert.x PostgreSQL](../jimmer-reactive-vertx/src/test/java/io/github/flynndi/jimmer/reactive/vertx/postgres/PostgresCursorTest.java) and
[R2DBC Oracle](../jimmer-reactive-r2dbc/src/test/java/io/github/flynndi/jimmer/reactive/r2dbc/oracle/OracleFetchSizeTest.java). Run the corresponding [database suites](testing.md)
and keep both adapter notes in sync with evidence for [Vert.x](../jimmer-reactive-vertx/src/main/java/io/github/flynndi/jimmer/reactive/vertx/package-info.java) and [R2DBC](../jimmer-reactive-r2dbc/src/main/java/io/github/flynndi/jimmer/reactive/r2dbc/package-info.java).
