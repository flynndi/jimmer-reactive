# Spring Boot and Reactor

The [starter](../jimmer-reactive-spring-boot/jimmer-reactive-spring-boot-starter) adapts the shared ORM to Project Reactor. Each application uses the R2DBC `ConnectionFactory` selected by Spring Boot. Keep Boot properties, bean lookup, subscriber context and transaction synchronization in the starter. Share SQL semantics and driver code with the core and R2DBC modules.

## Activation and configuration

[JimmerReactiveAutoConfiguration](../jimmer-reactive-spring-boot/jimmer-reactive-spring-boot-starter/src/main/java/io/github/flynndi/jimmer/reactive/spring/autoconfigure/JimmerReactiveAutoConfiguration.java) runs after Boot's R2DBC auto-configuration. Start here for a missing client.

1. Check `jimmer.reactive.enabled` (true by default) and the candidate factories. One candidate or a single primary among several works. Ambiguity disables auto-configuration. There is no Jimmer map of named pools.
2. Supply the application driver and configure `spring.r2dbc.*`. The starter uses Boot's selected factory for both ordinary and cache-backed reads. WebFlux is an application choice. See the [Java application's settings](../jimmer-reactive-spring-boot/integration-tests-java/src/main/resources/application.yml).
3. An application-provided `ReactorJSqlClient` takes ownership of client construction. The default bean waits for Boot database initialization. Its builder is local to that bean.
4. `jimmer.reactive.language=kotlin` requires the matching `jimmer-reactive-sql-kotlin` dependency. It adds a `ReactorKSqlClient` around the Java facade. Keep Kotlin type references behind the nested configuration and the optional class condition.

[JimmerReactiveProperties](../jimmer-reactive-spring-boot/jimmer-reactive-spring-boot-starter/src/main/java/io/github/flynndi/jimmer/reactive/spring/autoconfigure/JimmerReactiveProperties.java) defines defaults and bounds. Apply common flags in [ReactiveSqlClientConfig](../jimmer-reactive-sql/src/main/java/io/github/flynndi/jimmer/reactive/runtime/ReactiveSqlClientConfig.java), then apply starter-specific options. When adding a property, check the resulting client behavior as well as property binding.

| Group under `jimmer.reactive` | Defaults and scope |
| --- | --- |
| Fetch planning | `default-batch-size=128`, `default-list-batch-size=16`, `max-join-fetch-depth=3`. Reference fetching defaults to `SELECT`. |
| Mutations | `mutation-transaction-required=false`, `constraint-violation-translatable=true`, `max-command-join-count=2`. |
| Diagnostics | SQL display, pretty formatting and inline values are opt-in. Treat bound values as potentially sensitive. |
| Schema validation | `database-validation-mode=NONE`. `WARNING` logs failures. `ERROR` fails startup. |
| Cache delivery | `transaction-cache.enabled=false`, `transaction-cache.batch-size=32`, `transaction-cache.flush-interval=1s`. |

## Bean selection

- [SqlClientBeans](../jimmer-reactive-spring-boot/jimmer-reactive-spring-boot-starter/src/main/java/io/github/flynndi/jimmer/reactive/spring/autoconfigure/SqlClientBeans.java) delegates to Spring's bean provider for primary and parent candidates. Collection lookups preserve Spring ordering and deduplicate by object identity.
- [JimmerMetadataBeans](../jimmer-reactive-spring-boot/jimmer-reactive-spring-boot-starter/src/main/java/io/github/flynndi/jimmer/reactive/spring/autoconfigure/JimmerMetadataBeans.java) takes an explicit dialect class first, then a `Dialect` bean, then the factory's product. Use the R2DBC PostgreSQL dialect for the standard PostgreSQL class. A schema strategy or `ZoneId` bean overrides the corresponding property. Resolve embedded metadata values through Spring unless a custom resolver exists.
- [JimmerProviderBeans](../jimmer-reactive-spring-boot/jimmer-reactive-spring-boot-starter/src/main/java/io/github/flynndi/jimmer/reactive/spring/autoconfigure/JimmerProviderBeans.java) shares the [strategy selection rules](../jimmer-reactive-sql/src/main/java/io/github/flynndi/jimmer/reactive/di/ReactiveStrategyProviders.java) with Quarkus. When JDK proxies expose only interfaces, inspect the target class to select the bean but invoke the proxy to retain advice. Multiple matching proxies need explicit disambiguation.
- Java mode collects `Filter`, `ReactiveCustomizer` and `ReactiveInitializer`. Kotlin mode adapts `KFilter`, installs `ReactorKCustomizer` and invokes `ReactorKInitializer` on the Kotlin facade. Strategy factories, draft hooks and exception translators remain shared.
- Keep [R2dbcReactiveExecutor](../jimmer-reactive-r2dbc/src/main/java/io/github/flynndi/jimmer/reactive/r2dbc/R2dbcReactiveExecutor.java) around custom executors. It preserves the SQL type of `DbLiteral.DbNull` before the delegate unwraps values. Test NULL bindings in selections, writes, batches and streams.
- A final customizer fixes the connection manager and clears the slave manager. Manual `ReactorJSqlClient.create` rejects a client with a slave manager because it could bypass the subscriber's transaction.

## Subscription boundary

[ReactorJSqlClient](../jimmer-reactive-spring-boot/jimmer-reactive-spring-boot-starter/src/main/java/io/github/flynndi/jimmer/reactive/spring/ReactorJSqlClient.java) shares a **cold** manager publisher. [SpringConnectionManager](../jimmer-reactive-spring-boot/jimmer-reactive-spring-boot-starter/src/main/java/io/github/flynndi/jimmer/reactive/spring/transaction/SpringConnectionManager.java) resolves the subscriber context on every subscription. Caching that manager or retaining the context in a singleton can leak work across transactions.

| Entry | What gets scoped to a subscriber |
| --- | --- |
| `execute(callback)` | Give the callback a derived client with this manager. Invoke it through the stage supplier. |
| Prepared query or command | `submit` and [ReactiveStatements](../jimmer-reactive-sql/src/main/java/io/github/flynndi/jimmer/reactive/impl/ReactiveStatements.java) bind the existing AST, filter state, explicit connection and command options to a fresh execution. |
| `stream()` / `stream(batchSize)` | [ReactorTypedRootQuery](../jimmer-reactive-spring-boot/jimmer-reactive-spring-boot-starter/src/main/java/io/github/flynndi/jimmer/reactive/spring/ReactorTypedRootQuery.java) uses `submitMany`. The shared `streamWith` path adapts JDK Flow to `Flux` with `JdkFlowAdapter`. |
| `withConnection` | The callback inherits the Reactor context. Cancellation propagates to callback work. The caller owns the explicit connection. |

A repeated subscription can repeat a write. If a tenant determines the filter, choose the immutable filter configuration and build the query inside `deferContextual`. Changing a filter after first render cannot update an already frozen query. [ID lookups](../jimmer-reactive-sql/src/main/java/io/github/flynndi/jimmer/reactive/ReactiveEntities.java) apply user filters. ID deletions bypass them. Use authorized IDs or a filtered root delete for tenant-sensitive writes.

`findById` completes empty on a miss. Use `switchIfEmpty` for that case. `findOneById` requires a result. A list query emits one list. Streaming requires a non-null root item. Nullable fields inside an entity or tuple are fine.

Use [Spring transaction boundaries](transaction.md) for propagation and cancellation, and [Kotlin integration](kotlin.md) for coroutine context and suspension.

## Startup, events and caches

The default client waits for optional schema validation and lease release during startup. Keep blocking waits on lifecycle threads. During request processing compose the returned publishers.

[SpringEventDispatcher](../jimmer-reactive-spring-boot/jimmer-reactive-spring-boot-starter/src/main/java/io/github/flynndi/jimmer/reactive/spring/autoconfigure/SpringEventDispatcher.java) binds on context refresh or immediately for an already running context. It excludes generic infrastructure listeners to avoid enabling snapshots on every write. Concrete `ResolvableType` payloads preserve entity generics and listener selection. A scoped listener uses the subscriber's Spring `TransactionContext` as the event source when available. Regular listeners can fail the write. Transactional listeners can observe commit or rollback.

The starter discovers query cache regions via `ReactiveCacheFactory`. To enable managed invalidation, configure `transaction-cache.enabled`, at least one cache region or a `ReactiveCacheInvalidator`, and a `R2dbcTransactionManager` for the exact selected factory. The log partition label is `default`, independent of the database name.

[ReactorCacheFlusher](../jimmer-reactive-spring-boot/jimmer-reactive-spring-boot-starter/src/main/java/io/github/flynndi/jimmer/reactive/spring/cache/ReactorCacheFlusher.java) initializes the log at startup and uses `REQUIRES_NEW` for each delivery. Concurrent callers share an in-flight batch. Cancelling a waiter leaves the delivery alive. Shutdown stops the timer and waits outside the lock. A custom operator takes responsibility for initialization and delivery. A custom Java client also disables the managed flusher.

## Jackson and AOT

- Boot collects Jimmer's immutable module beans on supported HTTP mappers. The nested Jackson 2 and 3 configurations are independently conditional and back off for existing module beans.
- [JimmerJsonBeans](../jimmer-reactive-spring-boot/jimmer-reactive-spring-boot-starter/src/main/java/io/github/flynndi/jimmer/reactive/spring/autoconfigure/JimmerJsonBeans.java) resolves an explicit SQL codec, then an available Jackson 3 or Jackson 2 mapper. Keep REST serialization and SQL column conversion independently testable.
- [JimmerRuntimeHints](../jimmer-reactive-spring-boot/jimmer-reactive-spring-boot-starter/src/main/java/io/github/flynndi/jimmer/reactive/spring/autoconfigure/JimmerRuntimeHints.java) registers entity and code-generation resources, generated APT/KSP model members, enum constants and converter constructors. Unit coverage of hints establishes registration only. Check a native executable separately when claiming native support.

## Regression entry points

- [Auto-configuration](../jimmer-reactive-spring-boot/jimmer-reactive-spring-boot-starter/src/test/java/io/github/flynndi/jimmer/reactive/spring/autoconfigure/JimmerReactiveAutoConfigurationTest.java), [properties](../jimmer-reactive-spring-boot/jimmer-reactive-spring-boot-starter/src/test/java/io/github/flynndi/jimmer/reactive/spring/autoconfigure/JimmerReactivePropertiesTest.java), [runtime hints](../jimmer-reactive-spring-boot/jimmer-reactive-spring-boot-starter/src/test/java/io/github/flynndi/jimmer/reactive/spring/autoconfigure/JimmerRuntimeHintsTest.java).
- [Facade parity](../jimmer-reactive-spring-boot/integration-tests-java/src/test/java/io/github/flynndi/jimmer/reactive/spring/client/ReactorApiParityTest.java), [subscription isolation](../jimmer-reactive-spring-boot/jimmer-reactive-spring-boot-starter/src/test/java/io/github/flynndi/jimmer/reactive/spring/client/SubscriptionIsolationTest.java), [Kotlin client setup](../jimmer-reactive-spring-boot/integration-tests-kotlin/src/test/kotlin/io/github/flynndi/jimmer/reactive/spring/postgres/config/ReactorKConfigurationTest.kt).
- [Events](../jimmer-reactive-spring-boot/integration-tests-java/src/test/java/io/github/flynndi/jimmer/reactive/spring/postgres/event/MutationEventTest.java), [transactional invalidation](../jimmer-reactive-spring-boot/integration-tests-java/src/test/java/io/github/flynndi/jimmer/reactive/spring/postgres/cache/TransactionCacheTest.java), [HTTP round trips](../jimmer-reactive-spring-boot/integration-tests-java/src/test/java/io/github/flynndi/jimmer/reactive/spring/h2/BookWebFluxTest.java).
