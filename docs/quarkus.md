# Quarkus and Mutiny

The extension binds one SQL client to each supported reactive data source. Keep deployment discovery in `deployment` and execution in `runtime`. For transaction propagation and cancellation see [transaction ownership](transaction.md).

## Registration and configuration

Start in [JimmerReactiveProcessor](../quarkus-jimmer-reactive/deployment/src/main/java/io/github/flynndi/jimmer/reactive/quarkus/deployment/JimmerReactiveProcessor.java). It normalizes Quarkus database kinds, filters reactive build items, and registers synthetic singletons with the corresponding pool qualifiers. A disabled extension or a deployment with no supported sources gets no managed clients. A named-only deployment does not gain a default client.

| Scope under `quarkus.jimmer-reactive` | Key | Effect |
| --- | --- | --- |
| Build time, global | `enabled`, `language` | Enabled by default. Java is the default language. Kotlin also requires `jimmer-reactive-sql-kotlin` at application runtime. |
| Build time, per source | `trigger-type` | Select the Jimmer trigger source. The core defaults to transaction events. |
| Runtime, global | `database-validation-mode` | `NONE` by default. `WARNING` or `ERROR` requests a schema check on active clients. |
| Runtime, per source | `active` | The client requires both an active configuration and an active pool. |
| Runtime, per source | `mutation-transaction-required` | Defaults to false. Set it to true to reject writes without an active transaction. |
| Runtime, per source | `transaction-cache.enabled` | Defaults to false. Enables the managed invalidation log and its flusher. |

[Fixed configuration](../quarkus-jimmer-reactive/runtime/src/main/java/io/github/flynndi/jimmer/reactive/quarkus/runtime/JimmerReactiveBuildTimeConfig.java) and [runtime configuration](../quarkus-jimmer-reactive/runtime/src/main/java/io/github/flynndi/jimmer/reactive/quarkus/runtime/JimmerReactiveConfig.java) use the same map keys. The [example YAML](../quarkus-jimmer-reactive/integration-tests-java/src/main/resources/application.yml) spells out `<default>` and `roles`. In properties, use `quarkus.jimmer-reactive.show-sql` for the unnamed source and `quarkus.jimmer-reactive."roles".show-sql` for the named one. Keep `language` at the root.

Use the Quarkus reactive client extension for the selected database. H2 is special. Its [example pool producer](../quarkus-jimmer-reactive/integration-tests-java/src/main/java/io/github/flynndi/jimmer/reactive/quarkus/example/config/H2DataSources.java) creates a Vert.x JDBC pool, initializes the two example schemas and closes the pools on shutdown. H2 needs the JDBC bridge on the classpath and an application-provided pool. Use ordinary queries or pagination there.

## Client construction

[ReactiveSqlClientCreator](../quarkus-jimmer-reactive/runtime/src/main/java/io/github/flynndi/jimmer/reactive/quarkus/runtime/ReactiveSqlClientCreator.java) builds the Java client once per source. Inject the default `MutinyJSqlClient` without a qualifier and a named one with `@ReactiveDataSource("roles")`. The same selection applies to the core client and Kotlin facades.

1. Bind [per-source settings](../quarkus-jimmer-reactive/runtime/src/main/java/io/github/flynndi/jimmer/reactive/quarkus/runtime/JimmerDataSourceRuntimeConfig.java) through the shared [ReactiveSqlClientConfig](../jimmer-reactive-sql/src/main/java/io/github/flynndi/jimmer/reactive/runtime/ReactiveSqlClientConfig.java). Keep SmallRye converters and optional values in the extension.
2. Resolve [metadata](../quarkus-jimmer-reactive/runtime/src/main/java/io/github/flynndi/jimmer/reactive/quarkus/runtime/di/JimmerMetadataBeans.java). An explicit dialect class takes precedence over a dialect bean, then the product and configured database version. Preserve the Vert.x PostgreSQL dialect for JSON conversion. MySQL 5 and MariaDB depend on accurate version settings.
3. Configure generators, resolvers, scalar providers, draft hooks and translators in [JimmerProviderBeans](../quarkus-jimmer-reactive/runtime/src/main/java/io/github/flynndi/jimmer/reactive/quarkus/runtime/di/JimmerProviderBeans.java). Reuse [ReactiveStrategyProviders](../jimmer-reactive-sql/src/main/java/io/github/flynndi/jimmer/reactive/di/ReactiveStrategyProviders.java) for the provider, named reference and class fallback rules shared with Spring.
4. Install the selected language's filters and callbacks, execution beans and an optional `Consumer<ReactiveJSqlClient.Builder>`. The final customizer supplies the transactional pool, clears the slave manager and sets the managed cache operator. The first read can enlist the transaction.
5. A failed synthetic bean must release its creational context. On success the client owns its dependent strategy handles.

### Strategy resolution

[SqlClientBeans](../quarkus-jimmer-reactive/runtime/src/main/java/io/github/flynndi/jimmer/reactive/quarkus/runtime/di/SqlClientBeans.java) uses the running ArC container. Preserve the following distinctions when adding an extension point.

- Single-valued strategies prefer the source qualifier, then fall back to `@Default`. Multiple candidates at the selected level are ambiguous.
- Collections combine default and source-qualified candidates. Filter out foreign qualifiers before instantiation and deduplicate by bean identity. Include parameterized matches where a raw lookup misses generic beans.
- Keep strategies looked up dynamically reachable through the deployment processor. The client's dependent holder destroys acquired `@Dependent` handles, including late lookups.
- Register only the selected [language adapter](../quarkus-jimmer-reactive/runtime/src/main/java/io/github/flynndi/jimmer/reactive/quarkus/runtime/di/JimmerLanguageBeans.java). Java discovers `Filter`, `ReactiveCustomizer` and `ReactiveInitializer`. Kotlin adds both Kotlin clients and selects `KFilter`, `MutinyKCustomizer` and `MutinyKInitializer`. Keep optional Kotlin types inside the Kotlin path. See [Kotlin compatibility](kotlin.md).

## Mutiny execution

[MutinyJSqlClient](../quarkus-jimmer-reactive/runtime/src/main/java/io/github/flynndi/jimmer/reactive/quarkus/MutinyJSqlClient.java) keeps the core DSL and delegates execution. Pass a supplier to `Uni.createFrom().completionStage(...)`. Eagerly creating the stage can send SQL before the interceptor opens a transaction. Each subscription can repeat a write.

- `findById` can emit a null item. `findOneById` requires a row. A list query emits a list, including an empty one.
- [MutinyTypedRootQuery](../quarkus-jimmer-reactive/runtime/src/main/java/io/github/flynndi/jimmer/reactive/quarkus/MutinyTypedRootQuery.java) adapts a cold JDK publisher to `Multi`. It captures the Vert.x context at subscription so the first request can acquire the transactional connection there.
- Consume a stream inside the `Uni` returned by the transactional CDI method. Keep all asynchronous work in the returned chain. See [streaming](streaming.md) for driver behavior and row limits.

## Startup, events and caching

[JimmerConfigValidator](../quarkus-jimmer-reactive/runtime/src/main/java/io/github/flynndi/jimmer/reactive/quarkus/runtime/JimmerConfigValidator.java) collects invalid settings across active clients first. It awaits optional metadata validation on the startup thread, releasing leases before cache setup. When adding a setting, keep validation errors attributable to the source and property.

[QuarkusEventDispatcher](../quarkus-jimmer-reactive/runtime/src/main/java/io/github/flynndi/jimmer/reactive/quarkus/runtime/event/QuarkusEventDispatcher.java) registers Jimmer listeners only for matching synchronous CDI observers. It resolves a concrete parameterized `EntityEvent<Book>` payload for each entity type and preserves source qualifiers. This enables typed and wildcard observers without generating a dispatcher per entity. The concrete-type guard prevents duplicate delivery via base types. Association changes use `AssociationEvent`.

Enabling transaction caching wires a `ReactiveCacheFactory` and/or `ReactiveCacheInvalidator` for that source. The flusher resolves client caches lazily to avoid a construction cycle. With the managed option disabled, the creator skips factory discovery for query regions.

[TransactionCacheLifecycle](../quarkus-jimmer-reactive/runtime/src/main/java/io/github/flynndi/jimmer/reactive/quarkus/runtime/cache/TransactionCacheLifecycle.java) validates all active targets, verifies the selected pools and only then initializes logs and starts scheduling. [ReactiveCacheFlusherImpl](../quarkus-jimmer-reactive/runtime/src/main/java/io/github/flynndi/jimmer/reactive/quarkus/runtime/cache/ReactiveCacheFlusherImpl.java) uses a fresh pool transaction for each batch. The timer reschedules after completion and stops on shutdown. Manual flushes use the same independent transaction path.

## REST JSON and native images

HTTP serialization and SQL JSON columns use separate configuration paths.

- The deployment processor contributes `ImmutableModuleV3` to the Quarkus Jackson 3 mapper when present. Verify the REST response itself, including partial objects and unloaded fields.
- [JimmerExecutionBeans](../quarkus-jimmer-reactive/runtime/src/main/java/io/github/flynndi/jimmer/reactive/quarkus/runtime/di/JimmerExecutionBeans.java) resolves an explicit SQL `JsonCodec` first, then available mapper adapters in priority order. Keep Jackson 2 and 3 optional.
- [JimmerReactiveNativeProcessor](../quarkus-jimmer-reactive/deployment/src/main/java/io/github/flynndi/jimmer/reactive/quarkus/deployment/JimmerReactiveNativeProcessor.java) indexes model archives and registers generated APT/KSP fields, methods, builders and tables. Quarkus can initialize `JsonCodecDetector` at build time when a supported Databind is present. Without either implementation it defers detection to runtime. [JimmerStrategyNativeProcessor](../quarkus-jimmer-reactive/deployment/src/main/java/io/github/flynndi/jimmer/reactive/quarkus/deployment/JimmerStrategyNativeProcessor.java) covers model-selected strategies.

## Regression entry points

| Change | Test |
| --- | --- |
| Pool selection or client activation | [MultipleDataSourcesTest](../quarkus-jimmer-reactive/integration-tests-java/src/test/java/io/github/flynndi/jimmer/reactive/quarkus/it/postgres/config/MultipleDataSourcesTest.java), [NamedOnlyDataSourceTest](../quarkus-jimmer-reactive/integration-tests-java/src/test/java/io/github/flynndi/jimmer/reactive/quarkus/it/config/NamedOnlyDataSourceTest.java) |
| Facade, language or DI | [MutinyApiParityTest](../quarkus-jimmer-reactive/integration-tests-java/src/test/java/io/github/flynndi/jimmer/reactive/quarkus/it/mutiny/MutinyApiParityTest.java), [KotlinClientRegistrationTest](../quarkus-jimmer-reactive/integration-tests-kotlin/src/test/kotlin/io/github/flynndi/jimmer/reactive/quarkus/it/config/KotlinClientRegistrationTest.kt), [StrategyBeansTest](../quarkus-jimmer-reactive/integration-tests-java/src/test/java/io/github/flynndi/jimmer/reactive/quarkus/it/postgres/provider/StrategyBeansTest.java) |
| Trigger dispatch or invalidation | [MutationEventTest](../quarkus-jimmer-reactive/integration-tests-java/src/test/java/io/github/flynndi/jimmer/reactive/quarkus/it/postgres/event/MutationEventTest.java), [PreciseCacheInvalidationTest](../quarkus-jimmer-reactive/integration-tests-java/src/test/java/io/github/flynndi/jimmer/reactive/quarkus/it/postgres/cache/PreciseCacheInvalidationTest.java) |
| REST or generated metadata | [JimmerHttpTest](../quarkus-jimmer-reactive/integration-tests-java/src/test/java/io/github/flynndi/jimmer/reactive/quarkus/it/resource/JimmerHttpTest.java), [packaged HTTP test](../quarkus-jimmer-reactive/integration-tests-java/src/integrationTest/java/io/github/flynndi/jimmer/reactive/quarkus/it/resource/JimmerHttpIT.java) |

See [testing](testing.md) for test tasks and database prerequisites. Verify native reachability with a native build when changing optional types or reflection.
