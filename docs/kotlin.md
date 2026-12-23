# Kotlin DSL and coroutine boundaries

Keep the business-facing API close to Jimmer's Kotlin DSL. Existing code should keep its `KClass` arguments, property references, generated predicates, Fetcher blocks, named arguments, nullability and result accessors. The injected client and terminal return type select the execution model.

## Choose the entry point

| Client | Query terminal | Row stream | When the query block runs |
| --- | --- | --- | --- |
| [ReactiveKSqlClient](../jimmer-reactive-sql-kotlin/src/main/kotlin/io/github/flynndi/jimmer/reactive/kt/ReactiveKSqlClient.kt) | `suspend`, returns `List<R>` | `Flow<R & Any>` | During `createQuery` |
| [MutinyKSqlClient](../quarkus-jimmer-reactive/runtime/src/main/kotlin/io/github/flynndi/jimmer/reactive/quarkus/MutinyKSqlClient.kt) | `Uni<List<R>>` | `Multi<R & Any>` | Per subscription with the Quarkus client |
| [ReactorKSqlClient](../jimmer-reactive-spring-boot/jimmer-reactive-spring-boot-starter/src/main/kotlin/io/github/flynndi/jimmer/reactive/spring/ReactorKSqlClient.kt) | `Mono<List<R>>` | `Flux<R & Any>` | Per subscription with the Spring client |

Kotlin callers can also use the Java client with APT-generated tables. For a Kotlin model, add `jimmer-reactive-sql-kotlin` and apply official `jimmer-ksp` in the module compiling the entities. The framework modules use a compile-only dependency on the Kotlin adapter. Keep the Java-only application path free of eager Kotlin DSL class resolution.

- [Quarkus example](../quarkus-jimmer-reactive/integration-tests-kotlin/build.gradle.kts) uses `quarkus.jimmer-reactive.language=kotlin` and binds clients per data source.
- [Spring example](../jimmer-reactive-spring-boot/integration-tests-kotlin/build.gradle.kts) uses `jimmer.reactive.language=kotlin`. Its coroutine handlers also depend on `kotlinx-coroutines-reactor`.
- When a module contains DTO definitions, preserve its DTO bundle and KSP inputs. See the [shared test models](../jimmer-reactive-sql-kotlin/src/testFixtures) and their [build configuration](../jimmer-reactive-sql-kotlin/build.gradle.kts). Only the shared fixtures need to generate an entity index here. The test-only `ReadingList` must stay out of application discovery.

## Preserve the runtime signatures

The reactive SQL module owns `org.babyfish.jimmer.sql.*`. The Kotlin module consumes upstream `jimmer-sql-kotlin` with `jimmer-sql` excluded. If another dependency brings that Java artifact back, remove it from that path too. The official Kotlin JAR provides precompiled tables, expressions, filters and result wrappers.

A successful KSP build proves that the model compiles. The JVM also resolves method descriptors embedded in the precompiled DSL. For example, `table.books { name eq "GraphQL" }` constructs an implicit subquery table. Its initialization reaches these Java entry points even for a simple predicate.

```text
AbstractMutableStatementImpl.getSqlClient:()Lorg/babyfish/jimmer/sql/runtime/JSqlClientImplementor;
MutableSubQueryImpl.<init>:(Lorg/babyfish/jimmer/sql/runtime/JSqlClientImplementor;Lorg/babyfish/jimmer/meta/ImmutableType;)V
```

Preserve these compatibility points when changing the SQL runtime.

- [JSqlClientImplementor](../jimmer-reactive-sql/src/main/java/org/babyfish/jimmer/sql/runtime/JSqlClientImplementor.java) is a sealed metadata interface for dialect, metadata strategy and property scalar providers. [ReactiveJSqlClientImplementor](../jimmer-reactive-sql/src/main/java/org/babyfish/jimmer/sql/runtime/ReactiveJSqlClientImplementor.java) implements that contract and extends the public reactive client.
- [MutableStatementImplementor](../jimmer-reactive-sql/src/main/java/org/babyfish/jimmer/sql/ast/impl/query/MutableStatementImplementor.java) declares the legacy return type. The covariant getter in [AbstractMutableStatementImpl](../jimmer-reactive-sql/src/main/java/org/babyfish/jimmer/sql/ast/impl/AbstractMutableStatementImpl.java) lets javac generate the bridge method.
- [MutableSubQueryImpl](../jimmer-reactive-sql/src/main/java/org/babyfish/jimmer/sql/ast/impl/query/MutableSubQueryImpl.java) forwards the metadata-interface constructor to the reactive runtime. [Variables.process](../jimmer-reactive-sql/src/main/java/org/babyfish/jimmer/sql/ast/impl/Variables.java) also keeps a forwarding overload for the old parameter descriptor.

For an upstream upgrade, inspect the compiled classes with `javap -s` and exercise implicit and explicit correlated subqueries. Check the constructor calls in the Java adapters below as well. A `NoSuchMethodError` can surface only when the application executes the DSL.

After compiling the Java module, inspect the emitted signatures directly.

```sh
javap -s -classpath jimmer-reactive-sql/build/classes/java/main \
  org.babyfish.jimmer.sql.ast.impl.AbstractMutableStatementImpl \
  org.babyfish.jimmer.sql.ast.impl.query.MutableSubQueryImpl \
  org.babyfish.jimmer.sql.ast.impl.Variables
```

## Reuse the query receiver

[createKQuery](../jimmer-reactive-sql-kotlin/src/main/kotlin/io/github/flynndi/jimmer/reactive/kt/runtime/KotlinQueries.kt) resolves `ImmutableType` from `Book::class`, then obtains the mutable AST and its reactive root from one Java client. [KotlinQueryDsl](../jimmer-reactive-sql-kotlin/src/main/java/io/github/flynndi/jimmer/reactive/kt/KotlinQueryDsl.java) constructs upstream `KMutableRootQueryImpl.ForEntityImpl` across Kotlin's internal visibility boundary.

[ReactiveKMutableRootQuery](../jimmer-reactive-sql-kotlin/src/main/kotlin/io/github/flynndi/jimmer/reactive/kt/ReactiveKMutableRootQuery.kt) delegates construction to `KMutableQuery<KNonNullTable<E>>`. Extensions on that interface can build predicates against the same KSP tables as upstream. Keep these properties when adding a projection.

1. Route `select` through the reactive root. The DSL block returns a `ReactiveKQuerySelection` carrying its owner and configured projection.
2. Verify owner identity before returning the executable query. The selection inside the block exposes only configuration operations.
3. Preserve nullability in ordinary results. A nullable scalar projection can yield `List<String?>`. Row streams require a non-null item. Use a non-null enclosing record or tuple for nullable values.
4. Keep arbitrary `where(KSpecification)` callbacks outside this receiver. They can expose the internal mutable query. Root `subQueries.forEntity` and implicit association predicates have separate coverage.
5. For an association Fetcher, field filters can change ordering. Unsupported field predicates must fail before sending the association query. See [SQL loading](sql.md).

## Entity and mutation adapters

[ReactiveKEntities](../jimmer-reactive-sql-kotlin/src/main/kotlin/io/github/flynndi/jimmer/reactive/kt/ReactiveKEntities.kt) delegates ID lookups and saves to the Java entities API. Keep `findById` nullable and `findOneById` strict. A missing entity is expressed as a nullable value for coroutines and Mutiny, or an empty publisher for Reactor.

- [KotlinSaves](../jimmer-reactive-sql-kotlin/src/main/kotlin/io/github/flynndi/jimmer/reactive/kt/runtime/KotlinSaves.kt) applies the same options to single and batch commands. Unset values inherit the Java policy. Explicit-mode overloads use a partial DSL to prevent setting the same mode twice.
- [KotlinMutations](../jimmer-reactive-sql-kotlin/src/main/kotlin/io/github/flynndi/jimmer/reactive/kt/runtime/KotlinMutations.kt) builds direct updates and deletes against the same entity metadata as queries. Keep nullable assignment checks at compile time.
- [KotlinMutationResults](../jimmer-reactive-sql-kotlin/src/main/java/io/github/flynndi/jimmer/reactive/kt/runtime/KotlinMutationResults.java) wraps the Java results using the upstream implementations. Check `modifiedEntity`, `affectedRowCount(Book::class)` and property-based counts after changing command results.
- [KotlinFilters](../jimmer-reactive-sql-kotlin/src/main/java/io/github/flynndi/jimmer/reactive/kt/runtime/KotlinFilters.java) converts filters through Jimmer. [KotlinFilterMetadata](../jimmer-reactive-sql-kotlin/src/main/kotlin/io/github/flynndi/jimmer/reactive/kt/runtime/KotlinFilterMetadata.kt) recovers generic target metadata from a proxy while keeping invocations on that proxy. Preserve cacheable, sharding and integrity marker interfaces.
- Use [ReactiveTransientResolver](../jimmer-reactive-sql/src/main/java/io/github/flynndi/jimmer/reactive/ReactiveTransientResolver.java) with the supplied bound Java client. A KSP Fetcher uses the same batched resolver contract as an APT Fetcher.

## Cancellation and transaction scope

The coroutine adapter awaits Java completion stages. In `withConnection`, the block and its children remain cancellable. Only the final wait for the bound operation runs in `NonCancellable` so driver cleanup stays observable before the owner reuses the connection.

[ReactiveKTypedRootQuery.stream](../jimmer-reactive-sql-kotlin/src/main/kotlin/io/github/flynndi/jimmer/reactive/kt/ReactiveKConfigurableRootQuery.kt) uses `kotlinx-coroutines-jdk9` to turn a JDK publisher into a cold Flow. Its explicit buffer is capped at the smaller of the requested batch size and `ReactiveJSqlClient.Builder.DEFAULT_BATCH_SIZE`. Driver prefetch is independent. Consume the stream inside the [transaction](transaction.md) and propagate cancellation to the publisher.

For Quarkus coroutine work, return `sql.uni { ... }` from a non-suspending transactional method using [ReactiveKSqlClient.uni](../quarkus-jimmer-reactive/runtime/src/main/kotlin/io/github/flynndi/jimmer/reactive/quarkus/ReactiveKSqlClientExtensions.kt). Enter on a safe duplicated event-loop context and keep database calls on its dispatcher. The Mutiny DSL can directly return a `Uni`. See [Quarkus](quarkus.md).

For Spring, keep Reactor context by calling `awaitSingle()` or `awaitSingleOrNull()` on `ReactorKSqlClient` results inside the reactive transaction. See [Spring Boot](spring-boot.md) and the [transactional coroutine test](../jimmer-reactive-spring-boot/integration-tests-kotlin/src/test/kotlin/io/github/flynndi/jimmer/reactive/spring/postgres/transaction/ReactorKCoroutineTest.kt).

## Verify a change

```sh
./gradlew :jimmer-reactive-sql-kotlin:test
./gradlew :jimmer-reactive-sql-kotlin:postgresTest
```

The first task depends on `verifySqlClasspaths` and checks for one provider of `AbstractTypedTable` on each consumer classpath. The second requires the [PostgreSQL fixture](testing.md).

| Change | Regression entry points |
| --- | --- |
| External Kotlin API and null safety | [Compiler tests](../jimmer-reactive-sql-kotlin/src/test/kotlin/io/github/flynndi/jimmer/reactive/kt/KotlinQueryCompilationTest.kt) and [Mutiny consumer](../quarkus-jimmer-reactive/integration-tests-kotlin/src/test/kotlin/io/github/flynndi/jimmer/reactive/quarkus/it/mutiny/MutinyKQueryCompilationTest.kt) |
| JVM bridges, KSP implicit predicates and nested fields | [Subqueries](../jimmer-reactive-sql-kotlin/src/test/kotlin/io/github/flynndi/jimmer/reactive/kt/KotlinSubQueryTest.kt), [field filters](../jimmer-reactive-sql-kotlin/src/test/kotlin/io/github/flynndi/jimmer/reactive/kt/KotlinFieldFilterTest.kt), [tree loading](../jimmer-reactive-sql-kotlin/src/test/kotlin/io/github/flynndi/jimmer/reactive/kt/postgres/PostgresKotlinTreeFetchTest.kt) |
| Cancellation and cleanup | [Stream tests](../jimmer-reactive-sql-kotlin/src/test/kotlin/io/github/flynndi/jimmer/reactive/kt/KotlinStreamTest.kt), [association fetch cancellation](../jimmer-reactive-sql-kotlin/src/test/kotlin/io/github/flynndi/jimmer/reactive/kt/KotlinFetchCancellationTest.kt) |
| Application wiring and repeated subscriptions | [Quarkus client tests](../quarkus-jimmer-reactive/integration-tests-kotlin/src/test/kotlin/io/github/flynndi/jimmer/reactive/quarkus/it/postgres/client/KotlinClientTest.kt), [Spring Kotlin consumer](../jimmer-reactive-spring-boot/integration-tests-kotlin/src/test/kotlin/io/github/flynndi/jimmer/reactive/spring/client/KotlinConsumerTest.kt) |
| Save and delete semantics | [Result access](../jimmer-reactive-sql-kotlin/src/test/kotlin/io/github/flynndi/jimmer/reactive/kt/KotlinSaveResultTest.kt), [database mutations](../jimmer-reactive-sql-kotlin/src/test/kotlin/io/github/flynndi/jimmer/reactive/kt/postgres/PostgresKotlinMutationsTest.kt) |
