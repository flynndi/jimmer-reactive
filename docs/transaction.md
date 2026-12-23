# Connection and transaction ownership

The framework or explicit caller owns the database transaction. Jimmer borrows a connection for an operation, keeps related statements together, and returns control after the last outstanding operation settles. A client, a Java thread or an unfinished publisher alone cannot prove a database transaction is active.

## Operation scope

| Situation | Owner and routing |
| --- | --- |
| Ordinary core operation | [ReactiveConnectionManager](../jimmer-reactive-sql/src/main/java/io/github/flynndi/jimmer/reactive/ReactiveConnectionManager.java) supplies the connection. With `of(acquire, release)` the returned work stage controls release. |
| Explicit `withConnection` | The caller keeps the connection and transaction. Use the derived client inside the callback and return the complete asynchronous chain. |
| Unbound read-only query | [QueryExecution](../jimmer-reactive-sql/src/main/java/io/github/flynndi/jimmer/reactive/impl/QueryExecution.java) can select a configured slave manager. Locking reads and mutations use the primary manager. Both framework integrations clear the slave manager after customization. |
| Transactional stream | The first positive demand can acquire the lease. Keep the transaction active through row delivery, batch assembly and driver cleanup. See [streaming](streaming.md). |

[ReactiveJSqlClientImpl](../jimmer-reactive-sql/src/main/java/io/github/flynndi/jimmer/reactive/impl/ReactiveJSqlClientImpl.java) creates a short-lived binding for an explicit connection. The binding rejects operations after the callback finishes, even a zero-limit query. Closing the scope aborts registered streams and waits for them to unregister. A paused stream may never receive another request, so propagate cancellation explicitly.

[StatementExecution](../jimmer-reactive-sql/src/main/java/io/github/flynndi/jimmer/reactive/impl/StatementExecution.java) carries one connection, cancellation signal, SQL logging and error translation through the operation. Keep nested fetches, resolver work and command follow-ups on this path. Return every scheduled operation in the work stage. A detached task can race with release.

### Write policy

- The client default for `mutationTransactionRequired` is false. Commands that expose `setTransactionRequired` can override it. Enabling the check makes a missing transaction fail before the write. It never starts a transaction.
- Ordinary writes can autocommit without a transaction. A failed child insert can leave its parent committed. Wrap an entire graph mutation in one framework transaction for atomicity.
- Matching transaction listeners and the invalidation log can require an active transaction independently of the write policy. Read-only streams that reach the driver also require an active transaction.
- Check the real connection before making transaction-dependent decisions. A Vert.x transaction comes from `SqlConnection.transaction()`. Sending raw SQL `BEGIN` bypasses this state. The R2DBC adapter checks permission to participate and `!isAutoCommit()`. Spring also verifies the connection's identity.

## Cancellation and failures

1. The caller can cancel the exposed future before acquisition, during SQL or while downstream demand is paused. Cancellation of that future can be immediate.
2. Keep the internal chain alive. If the cancelled operation acquires a connection late, skip SQL and release it once. If SQL has started, await the driver, suppress further statements and finish cleanup. Cancellation alone cannot undo an autocommitted statement.
3. In `ReactiveConnectionManager.of`, preserve a failed work stage as the primary failure. Attach an independent release failure as suppressed. When the work succeeded, propagate a release failure.
4. [FailureTranslation](../jimmer-reactive-sql/src/main/java/io/github/flynndi/jimmer/reactive/impl/FailureTranslation.java) translates once after recovery and cleanup. During streaming, save the SQL, bindings and purpose for a failed lookup. If the root read failed first, report its `QUERY` context even when a later `LOAD` finishes last. Do not translate cancellation.

Regression cases include [late acquisition and release failures](../jimmer-reactive-sql/src/test/java/io/github/flynndi/jimmer/reactive/ReactiveConnectionManagerTest.java), [overlapping stream failures](../jimmer-reactive-sql/src/test/java/io/github/flynndi/jimmer/reactive/impl/QueryStreamFailureTest.java) and [autocommit versus rollback](../jimmer-reactive-vertx/src/test/java/io/github/flynndi/jimmer/reactive/vertx/postgres/PostgresSaveTransactionTest.java).

## Quarkus and Vert.x

These rules depend on the Quarkus 4.0.1 reactive transaction interceptor. Recheck the interceptor and connection holder on framework upgrades. See [Quarkus integration](quarkus.md) for client registration.

- Invoke a CDI method annotated with `jakarta.transaction.Transactional` **and** subscribe to its returned `Uni` on a safe duplicated Vert.x event-loop context. The interceptor checks the calling thread before deferring the body. Moving only the subscription to the event loop is too late.
- Return `Uni<T>` and consume a `Multi` inside it. A transactional method directly declaring `Multi` can fail the proxy cast. Returning a cold stream inside a successful `Uni` ends the transaction before stream consumption.
- [JimmerTransactionalPool](../quarkus-jimmer-reactive/runtime/src/main/java/io/github/flynndi/jimmer/reactive/quarkus/runtime/JimmerTransactionalPool.java) acquires through Quarkus's `TransactionalContextPool`. The first connection, even for a read, establishes the source and holder identity. Direct pool queries can bypass this enlistment. Use the acquired connection.
- One context has one transaction holder across pools. Reject a different source or an unverified existing holder. Nested `REQUIRED` services share the outer transaction. Keep concurrent transactions on separate duplicated contexts.
- Commit and rollback follow the interceptor's rules. `dontRollbackOn` wins over a matching `rollbackOn`. A failed `Uni` can therefore accompany a committed database change. Cancelling the outer transactional `Uni` rolls back.

[JimmerTransactionalConnection](../quarkus-jimmer-reactive/runtime/src/main/java/io/github/flynndi/jimmer/reactive/quarkus/runtime/JimmerTransactionalConnection.java) tracks the cursor's close stage and, when loading additional fields, the core subscription's batch stage via [withStreamBatches](../jimmer-reactive-vertx/src/main/java/io/github/flynndi/jimmer/reactive/vertx/VertxReactiveConnection.java). End-of-cursor can precede completion of a partial final batch. On transaction end, stop accepting registrations, cancel outstanding subscriptions and await both signals. Commit requires successful cleanup. Rollback and physical close still run after cleanup errors.

The default [JimmerReactiveResource](../quarkus-jimmer-reactive/runtime/src/main/java/io/github/flynndi/jimmer/reactive/quarkus/runtime/JimmerReactiveResource.java) clears the source owner and transactional marker. Quarkus also invokes its `afterCommit` callback on failure and cancellation in this version. Keep business commit notifications out of that hook. Deployment checks that the default resource is unambiguous and resolves to Jimmer's resource.

Use [transactional pool tests](../quarkus-jimmer-reactive/integration-tests-java/src/test/java/io/github/flynndi/jimmer/reactive/quarkus/it/postgres/transaction/TransactionalPoolTest.java), [nested proxy calls](../quarkus-jimmer-reactive/integration-tests-java/src/test/java/io/github/flynndi/jimmer/reactive/quarkus/it/postgres/transaction/NestedTransactionTest.java), [cancellation](../quarkus-jimmer-reactive/integration-tests-java/src/test/java/io/github/flynndi/jimmer/reactive/quarkus/it/postgres/transaction/TransactionCancellationTest.java) and [a delayed resolver on a single-slot pool](../quarkus-jimmer-reactive/integration-tests-java/src/test/java/io/github/flynndi/jimmer/reactive/quarkus/it/postgres/provider/ProviderIntegrationTest.java) for these boundaries.

## Spring and R2DBC

[SpringConnectionManager](../jimmer-reactive-spring-boot/jimmer-reactive-spring-boot-starter/src/main/java/io/github/flynndi/jimmer/reactive/spring/transaction/SpringConnectionManager.java) resolves the transaction per subscription through `deferContextual`. It uses `DatabaseClient.inConnection` for managed work and reinstalls the captured Reactor context before crossing a `toFuture()` boundary. Keep the same context during access, result consumption and cleanup.

Participation requires an active Spring transaction, the selected factory's `ConnectionHolder`, Spring's own transaction check, and the matching physical lease. Accept the held connection or its immediate Spring wrapper. Recursively unwrapping arbitrary proxies can erase pool identity. A foreign explicit connection cannot prove participation through a local flag.

One synchronization per active Spring transaction counts operations across subscriber managers, including explicit R2DBC work. `doFinally` decrements the count after actual cleanup. `beforeCompletion` closes admission and waits for zero. Reuse the transaction's synchronization set so suspended and `REQUIRES_NEW` transactions keep independent counters. A callback can resume Spring inline, so complete the waiter outside the monitor.

A proxied Spring `@Transactional` method can return `Mono` or `Flux`. Operator placement determines the outcome for an early stop on a longer source.

| Composition | What the transaction sees |
| --- | --- |
| `tx.transactional(rows.take(3))` | Normal completion after three rows. Prior writes can commit. |
| `tx.transactional(rows).take(3)` | Downstream cancellation reaches the transaction. Prior writes roll back. |

Test with [SpringTransactionTest](../jimmer-reactive-spring-boot/integration-tests-java/src/test/java/io/github/flynndi/jimmer/reactive/spring/postgres/transaction/SpringTransactionTest.java), [managed and explicit work](../jimmer-reactive-spring-boot/jimmer-reactive-spring-boot-starter/src/test/java/io/github/flynndi/jimmer/reactive/spring/transaction/SpringConnectionManagerTest.java), [many resolver batches in one Oracle transaction](../jimmer-reactive-spring-boot/jimmer-reactive-spring-boot-starter/src/test/java/io/github/flynndi/jimmer/reactive/spring/oracle/OracleStarterTest.java) and [coroutine cancellation](../jimmer-reactive-spring-boot/integration-tests-kotlin/src/test/kotlin/io/github/flynndi/jimmer/reactive/spring/postgres/transaction/ReactorKCoroutineTest.kt). See [Spring Boot integration](spring-boot.md) for callback and event wiring.

## Cache consistency

Cache usage follows the lease. [QueryExecution](../jimmer-reactive-sql/src/main/java/io/github/flynndi/jimmer/reactive/impl/QueryExecution.java) excludes bound connections, active or uncertain transactions, configured slave routing and locking reads from its shared cache path. Preserve the active-transaction check after acquisition because a first read may enlist the transaction.

[ReactiveTransactionCacheOperator](../jimmer-reactive-sql/src/main/java/io/github/flynndi/jimmer/reactive/cache/ReactiveTransactionCacheOperator.java) writes to `JIMMER_REACTIVE_CACHE_INVALIDATION` in the business transaction. The source label partitions log entries. It is independent of the configured schema. Keep writer, cache factory and flusher on the same source.

1. Record a conservative marker before changing rows. Only replace it with keys when complete event coverage makes them reliable. Filters, resolver caches, inheritance and ordered associations can invalidate that assumption. An observed no-op can remove the marker.
2. Rollback removes both changes and marker. A different transaction can claim committed entries using [database-specific locking](../jimmer-reactive-sql/src/main/java/io/github/flynndi/jimmer/reactive/cache/TransactionCacheLog.java). MySQL and MariaDB verify the required locking syntax without reading server transaction instrumentation.
3. Deliver grouped invalidations to [cache regions and any external sink](../jimmer-reactive-sql/src/main/java/io/github/flynndi/jimmer/reactive/cache/TransactionCacheTargets.java) before acknowledging entries. A failed delivery or commit permits a retry. Invalidation handlers must tolerate duplicate delivery. A conservative marker invalidates all targets for its source.

For concurrency and rollback behavior see [Quarkus concurrent flushing](../quarkus-jimmer-reactive/integration-tests-java/src/test/java/io/github/flynndi/jimmer/reactive/quarkus/it/postgres/cache/ConcurrentCacheFlushTest.java) and [Spring cache transactions](../jimmer-reactive-spring-boot/integration-tests-java/src/test/java/io/github/flynndi/jimmer/reactive/spring/postgres/cache/TransactionCacheTest.java).
