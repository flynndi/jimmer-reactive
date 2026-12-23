# Working on Jimmer Reactive

This repository implements a reactive ORM for Java and Kotlin. Start with the [query execution diagram](README.md#query-execution) and the row below that matches the change. Read the relevant code and tests before editing. The English and [Chinese](README.zh-CN.md) READMEs are for application developers.

## Where to start

| Change | Read | Follow in the source |
| --- | --- | --- |
| Public API, module boundaries, upstream reuse | [Architecture](docs/architecture.md) | `ReactiveJSqlClient`, `ReactiveJSqlClientImplementor`, `ReactiveJSqlClientImpl` |
| Query, fetcher, resolver, entity, save, delete, cache | [SQL](docs/sql.md) | `QueryExecution`, `QueryRows`, `ReactiveEntitiesImpl` |
| Pool, connection binding, rollback, cancellation, invalidation | [Transactions](docs/transaction.md) | `ReactiveConnectionManager`, `StatementExecution`, framework managers |
| Streaming, demand, early termination | [Streaming](docs/streaming.md) | `QuerySubscription`, `VertxCursor`, `R2dbcRowStream` |
| Dialect, types, schema, driver availability | [Drivers](docs/drivers.md) | `ReactiveConnection` and the corresponding adapter |
| Quarkus, CDI, Mutiny, named data sources, native image | [Quarkus](docs/quarkus.md) | `JimmerReactiveProcessor`, `MutinyJSqlClient`, `MutinyKSqlClient` |
| Spring Boot, WebFlux, Reactor context | [Spring Boot](docs/spring-boot.md) | `JimmerReactiveAutoConfiguration`, `ReactorJSqlClient`, `ReactorKSqlClient` |
| KSP, Kotlin DSL linkage, coroutine adapters | [Kotlin](docs/kotlin.md) | `ReactiveKSqlClient` and the Kotlin consumer tests |
| Test selection, database setup, packaging | [Testing](docs/testing.md) | [buildSrc](buildSrc/src/main/kotlin), [root build](build.gradle.kts) |
| Early connection return or direct pool execution | [Deferred optimization](docs/optimization.md) | Evaluate only if the task calls for it |

## Design rules

1. Reuse upstream Jimmer types, behavior and extension points when their contracts fit. Trace an upstream operation through execution before adding a class. Preserve familiar query predicates, projections, command settings and result access.
2. Keep the runtime reactive. Never bridge blocking SQL with a worker pool or wait synchronously in application paths. When an upstream contract requires synchronous I/O, a JDBC connection or a thread-local draft across a suspension, adapt that boundary explicitly.
3. Name reactive counterparts `Reactive` plus the full upstream name, such as `ReactiveJSqlClient` or `ReactiveEntitiesImpl`. Preserve existing packages and upstream names for reusable AST, metadata, readers and generated-code dependencies. Keep one-use implementation details near their owner.
4. The [SQL module](jimmer-reactive-sql) owns the ORM. There is no separate core subproject. Keep Quarkus, Spring, Mutiny, Reactor and driver-specific types out of its public API and dependencies. Use `CompletionStage` for one asynchronous result and `java.util.concurrent.Flow.Publisher` for streamed rows.
5. Preserve official APT and KSP output and the JVM signatures actually called by the upstream Kotlin DSL. Keep the official `jimmer-sql` artifact out of the runtime. Reproduce relevant upstream behavior in reactive tests. Maintaining a separate JDBC execution path or JDBC comparison suite is out of scope.
6. Match the Kotlin experience of upstream Jimmer. Keep Mutiny and Reactor wrappers thin, subscription-scoped and consistent with the Java client. Check Java, Kotlin and coroutine callers when a signature changes.
7. The framework owns its data sources, pools, transaction boundaries and context. An explicit connection belongs to its caller. Preserve cancellation isolation, same-connection follow-up work and cleanup on success, failure and cancellation.
8. For Spring changes, first check the equivalent Quarkus path, the driver adapters and the core. Reuse existing infrastructure where the semantics match. Explain unavoidable differences, especially Reactor context propagation and empty results.
9. Respect the real driver contract. Document buffering, transaction requirements and unsupported cases. Avoid silent retries, blocking fallbacks and list materialization disguised as streaming.

## Editing and verification

- Use the Gradle wrapper with JDK 21. Dependency versions live in [the catalog](gradle/libs.versions.toml). The release coordinate comes from [gradle.properties](gradle.properties).
- Keep changes reviewable by behavior. A typical implementation step is about 80–140 changed lines including tests. Split independent behaviors, especially around transaction state and cancellation.
- Keep tests under `src/test` in feature or database packages. Share model fixtures and behavioral contracts where appropriate. Verify the failure path as well as the successful query.
- Start with a targeted test such as `./gradlew :jimmer-reactive-sql:test --tests '*QueryStreamFailureTest'`. Then run the relevant framework and driver suites from [Testing](docs/testing.md). State which databases and native checks actually ran.
- `./gradlew test h2Test spotlessCheck checkDatabaseDependencies` covers local tests, in-memory examples and dependency checks. `./gradlew build` also applies formatting. Inspect the diff for unrelated edits.
- Preserve upstream notices. Follow the existing `// Jimmer Reactive: ...` convention for significant changes to imported files. See [LICENSE](LICENSE) and [NOTICE](NOTICE).
- Keep both READMEs aligned for user-facing changes. Update the relevant English reference when changing behavior. Keep the same query execution Mermaid block in [English](README.md#query-execution) and [Chinese](README.zh-CN.md#查询执行流程).
- In the review summary, name the upstream behavior reused, any deliberate differences, the tests run and the remaining validation gaps.
