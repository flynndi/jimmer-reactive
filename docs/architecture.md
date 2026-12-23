# Architecture

Read the [query execution diagram](../README.md#query-execution) first. It traces a list query from application code to the selected driver. The arrows show calls. For module dependencies, use the table below.

## What belongs where

| Module | Responsibility | Dependencies and limits |
| --- | --- | --- |
| [jimmer-reactive-sql](../jimmer-reactive-sql/build.gradle.kts) | Java API, SQL AST, query plans, row readers, fetch and mutation algorithms, connection and executor contracts | Uses upstream `jimmer-core`. Works without either framework or driver stack. |
| [jimmer-reactive-sql-kotlin](../jimmer-reactive-sql-kotlin/build.gradle.kts) | Kotlin DSL adapters, KSP-compatible types, suspend functions and Kotlin Flow | Depends on the Java module and upstream `jimmer-sql-kotlin` with `jimmer-sql` excluded. |
| [jimmer-reactive-vertx](../jimmer-reactive-vertx/build.gradle.kts) | Vert.x connection, parameter conversion, row access and cursor cleanup | Depends on the Java module and Vert.x SQL Client. |
| [jimmer-reactive-r2dbc](../jimmer-reactive-r2dbc/build.gradle.kts) | R2DBC statement execution, binding and result lifetime | Depends on the Java module, R2DBC SPI and Reactor. |
| [Quarkus runtime](../quarkus-jimmer-reactive/runtime/build.gradle.kts) and [deployment](../quarkus-jimmer-reactive/deployment/build.gradle.kts) | CDI, Mutiny, named pools, transactions, build-time discovery and native metadata | Runtime uses Vert.x. The application picks a reactive client extension. Quarkus resolves deployment automatically. |
| [Spring Boot starter](../jimmer-reactive-spring-boot/jimmer-reactive-spring-boot-starter/build.gradle.kts) | Boot auto-configuration, Reactor, WebFlux and transaction participation | Uses the R2DBC adapter and the application's selected `ConnectionFactory`. |
| [Example applications](../README.md#run-an-example) | Java and Kotlin consumers, HTTP contracts and framework integration tests | Each framework has two applications. Keep test drivers and fixtures out of publication metadata. |

The [root build](../build.gradle.kts) maps seven library projects to Maven coordinates. The Quarkus runtime artifact is `quarkus-jimmer-reactive`. The Spring artifact is `jimmer-reactive-spring-boot-starter`. Kotlin support is optional in both frameworks. Check the [version catalog](../gradle/libs.versions.toml) and [settings](../settings.gradle.kts) before changing the graph.

## Why the SQL implementation lives here

Upstream Jimmer's entity models, generated metadata, table expressions, Fetchers and DTOs describe work independently of driver I/O. This project keeps the corresponding SQL source in [org.babyfish.jimmer.sql](../jimmer-reactive-sql/src/main/java/org/babyfish/jimmer/sql) and reuses the official immutable object model from `jimmer-core`.

The package name is part of the contract. Generated tables and fetchers reference those classes directly. Another copy from an upstream SQL JAR can shadow them at runtime. Changing the Maven artifact ID cannot resolve duplicate JVM names. Check the consumer's runtime classpath as well as the model processor configuration.

The asynchronous API and its implementation live under [io.github.flynndi.jimmer.reactive](../jimmer-reactive-sql/src/main/java/io/github/flynndi/jimmer/reactive). A separate client keeps JDBC terminal operations out of the fluent chain. A synchronous `execute()` beside an asynchronous method would let application code accidentally block a framework event loop.

### How to decide what to reuse

1. Compare the upstream entry point, underlying implementation and extension points with the proposed operation. Reuse the same type when the contract fits. A construction-only interface such as `MutableQuery` can remain a supertype.
2. Keep SQL preparation, metadata, expression binding, dialect rules and result types in their existing owners where possible. Preserve covariant reactive return types when chaining.
3. Split at the point where a return value, JDBC connection dependency, thread-bound draft or sequential SQL decision requires asynchronous orchestration. Keep each independent draft scope synchronous. Continue the next operation only after its prerequisite settles.
4. For framework work, follow both paths through the core before adding a helper. Share driver-independent behavior in the existing core type. Put framework context lookup in the framework and native value conversion in the driver.
5. Verify equivalent observable behavior with a reactive test. State what could be reused and why the remaining adaptation is necessary. Avoid compatibility layers for obsolete project APIs.

## Client and execution contracts

- [ReactiveJSqlClient](../jimmer-reactive-sql/src/main/java/io/github/flynndi/jimmer/reactive/ReactiveJSqlClient.java) is the public Java entry point. [ReactiveJSqlClientImplementor](../jimmer-reactive-sql/src/main/java/org/babyfish/jimmer/sql/runtime/ReactiveJSqlClientImplementor.java) extends it with internal metadata and runtime facilities. [ReactiveJSqlClientImpl](../jimmer-reactive-sql/src/main/java/io/github/flynndi/jimmer/reactive/impl/ReactiveJSqlClientImpl.java) implements that contract. There is one client state for the AST and the operation.
- The sealed [JSqlClientImplementor](../jimmer-reactive-sql/src/main/java/org/babyfish/jimmer/sql/runtime/JSqlClientImplementor.java) preserves method descriptors used by the precompiled Kotlin DSL. It exposes only metadata. Exercise the [Kotlin linkage tests](kotlin.md) before altering its signatures.
- [ReactiveEntities](../jimmer-reactive-sql/src/main/java/io/github/flynndi/jimmer/reactive/ReactiveEntities.java) owns entity operations. Client convenience methods should reach the same implementation as explicit commands. For example, an ID lookup and an ID deletion have different filter semantics.
- [ReactiveConnectionManager](../jimmer-reactive-sql/src/main/java/io/github/flynndi/jimmer/reactive/ReactiveConnectionManager.java) selects or borrows a connection. [ReactiveExecutor](../jimmer-reactive-sql/src/main/java/io/github/flynndi/jimmer/reactive/ReactiveExecutor.java) handles statement execution. [ReactiveConnection](../jimmer-reactive-sql/src/main/java/io/github/flynndi/jimmer/reactive/ReactiveConnection.java) exposes driver operations, transaction state and streaming hooks. Preserve these ownership boundaries.
- The JDBC-shaped [MemoryResultSet](../jimmer-reactive-sql/src/main/java/io/github/flynndi/jimmer/reactive/impl/MemoryResultSet.java) adapts available row values to upstream readers. It opens no connection. [AbstractResultSet](../jimmer-reactive-sql/src/main/java/io/github/flynndi/jimmer/reactive/impl/AbstractResultSet.java) is checked-in JDK 21 source. No build-time stub generator is needed.
- The application owns database configuration. Client setup must work without a JDBC pool. Keep optional libraries optional, including ANTLR for string-based Fetcher parsing and Jackson databind for JSON features.

## Extending a query operation

Trace the public method through [query planning and execution](sql.md) and write down where the first SQL runs. A scalar, entity graph, page or mutation result usually completes once. A stream also needs a subscription, demand and a cleanup signal.

| Caller | Single asynchronous result | Multiple rows | Execution detail |
| --- | --- | --- | --- |
| Java core | `CompletionStage<T>` | `Flow.Publisher<T>` | A stage can start at invocation. A stream waits for demand. |
| Kotlin core | `suspend` | `kotlinx.coroutines.flow.Flow<T>` | Keep structured cancellation and child work inside the connection scope. |
| Quarkus Java or Kotlin | `Uni<T>` | `Multi<T>` | Defer execution to subscription on the proper Vert.x context. |
| Spring Java or Kotlin | `Mono<T>` | `Flux<T>` | Resolve the transaction from Reactor context on each subscription. |

Check missing results, repeat subscription, an explicit connection, a framework transaction, an error and cancellation. For a new terminal operation inspect the [core](../jimmer-reactive-sql/src/test/java/io/github/flynndi/jimmer/reactive/testing/ReactiveApiParityTest.java), [Mutiny](../quarkus-jimmer-reactive/integration-tests-java/src/test/java/io/github/flynndi/jimmer/reactive/quarkus/it/mutiny/MutinyApiParityTest.java) and [Reactor](../jimmer-reactive-spring-boot/integration-tests-java/src/test/java/io/github/flynndi/jimmer/reactive/spring/client/ReactorApiParityTest.java) coverage. Check the corresponding Kotlin clients too.

## Source and release boundaries

- Upgrade upstream SQL source, Jimmer core, APT, KSP and the precompiled Kotlin DSL together. Test real generated Java and Kotlin consumers and execute the DSL paths that link to JVM bridges.
- Preserve [LICENSE](../LICENSE), [NOTICE](../NOTICE) and attribution on imported files. Mark changed upstream files with a short, prominent change notice. The root build places both distribution files under `META-INF` in the main Java JARs.
- Keep the database driver a consumer choice. Run [dependency and publication checks](testing.md) whenever the module graph changes. Version changes alone do not establish that artifacts have been published.
- For work touching cancellation, consult [transaction ownership](transaction.md) and [streaming](streaming.md) together. [Early release and pool execution](optimization.md) remain proposals.
