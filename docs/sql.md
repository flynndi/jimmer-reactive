# SQL execution and mutation contracts

Start with [ReactiveJSqlClient](../jimmer-reactive-sql/src/main/java/io/github/flynndi/jimmer/reactive/ReactiveJSqlClient.java) and [ReactiveJSqlClientImpl](../jimmer-reactive-sql/src/main/java/io/github/flynndi/jimmer/reactive/impl/ReactiveJSqlClientImpl.java). The SQL module contains both the reactive runtime and Jimmer's model-facing SQL types. Preserve the common DSL and the signatures required by generated classes. See [architecture](architecture.md) and [Kotlin JVM bridges](kotlin.md).

## From a query to rows

1. [ReactiveMutableRootQuery](../jimmer-reactive-sql/src/main/java/io/github/flynndi/jimmer/reactive/ReactiveMutableRootQuery.java) extends `MutableQuery`. Reuse the existing `Table`, `Expression`, `Predicate`, subqueries, orders and Fetchers. Mutable builders assemble the AST. Selection and configuration return reactive query types. Expose only operations whose callbacks cannot leak an internal executable query.
2. [QueryExecution](../jimmer-reactive-sql/src/main/java/io/github/flynndi/jimmer/reactive/impl/QueryExecution.java) checks the lifetime of any explicit binding before a short circuit such as `limit(0)`. It prepares the plan and validates the result shape before acquiring the connection for an ordinary select.
3. [QueryPlan](../jimmer-reactive-sql/src/main/java/org/babyfish/jimmer/sql/ast/impl/query/QueryPlan.java) uses the existing renderer. Rendering applies filters and freezes shared AST state under the mutable root's lock. Preserve selection order, tuple creator, purpose, lock and variables including nullable values. Inspect the original query before a count or window rewrite can remove its lock.
4. A read-only `QUERY` or `LOAD` without a bound connection may use the configured slave manager. For a union, all branches must qualify. Send writes and locking reads to the primary. See [connection ownership](transaction.md).
5. [StatementExecution](../jimmer-reactive-sql/src/main/java/io/github/flynndi/jimmer/reactive/impl/StatementExecution.java) carries one connection, executor, cancellation signal, logging and error context across the operation. It renders driver markers and records the statement before submission. Marker offsets denote the end of a dialect parameter, which can include a cast. Preserve them through nested SQL and consult [driver rules](drivers.md) before modifying bindings.
6. [ReactiveExecutor](../jimmer-reactive-sql/src/main/java/io/github/flynndi/jimmer/reactive/ReactiveExecutor.java) unwraps Jimmer literals and calls the connection. Distinguish row-returning statements, counts, batches and generated keys. Preserve SQL nulls, property-level scalar conversion and the type expected by the driver.
7. [QueryRows](../jimmer-reactive-sql/src/main/java/io/github/flynndi/jimmer/reactive/impl/QueryRows.java) decodes rows, resolves remaining fields and applies final projection. Keep each field's original slot when replacing an entity inside a tuple. Construct DTOs and custom tuples only when their required values are available.

[MemoryResultSet](../jimmer-reactive-sql/src/main/java/io/github/flynndi/jimmer/reactive/impl/MemoryResultSet.java) adapts rows already in memory to Jimmer's [Readers](../jimmer-reactive-sql/src/main/java/org/babyfish/jimmer/sql/runtime/Readers.java). It translates one-based indices to the driver's zero-based positions and maintains `wasNull` and time-zone semantics. Its base [AbstractResultSet](../jimmer-reactive-sql/src/main/java/io/github/flynndi/jimmer/reactive/impl/AbstractResultSet.java) rejects unused JDBC operations. Neither class opens a JDBC connection or controls a driver cursor. Extend only getters needed by readers and add [conversion tests](../jimmer-reactive-sql/src/test/java/io/github/flynndi/jimmer/reactive/impl/MemoryResultSetTest.java).

### Rebinding at subscription

[ReactiveStatements](../jimmer-reactive-sql/src/main/java/io/github/flynndi/jimmer/reactive/impl/ReactiveStatements.java) derives the execution scope for frameworks that resolve a connection manager at subscription. Keep the original AST, input entities, filter configuration and explicit binding intact. A second subscriber may use a different transaction. Avoid storing subscription state in a prepared statement.

For a new terminal method, check [Mutiny API parity](../quarkus-jimmer-reactive/integration-tests-java/src/test/java/io/github/flynndi/jimmer/reactive/quarkus/it/mutiny/MutinyApiParityTest.java), [Reactor API parity](../jimmer-reactive-spring-boot/integration-tests-java/src/test/java/io/github/flynndi/jimmer/reactive/spring/client/ReactorApiParityTest.java) and the Kotlin adapter. Verify that constructing a framework publisher issues no SQL.

### Terminal operations

- [ReactiveEntitiesImpl](../jimmer-reactive-sql/src/main/java/io/github/flynndi/jimmer/reactive/impl/ReactiveEntitiesImpl.java) converts Views to Fetcher metadata and drops null and duplicate IDs before a batch lookup. Ordinary ID queries use `FilterLevel.DEFAULT`. Root and association filters both apply. Missing or filtered rows yield null for `findById` and fail for `findOneById`. Keep save-result lookups on their command-specific path.
- [ReactivePages](../jimmer-reactive-sql/src/main/java/io/github/flynndi/jimmer/reactive/impl/ReactivePages.java) counts and fetches sequentially in one statement scope. If the offset reaches or exceeds the row count, skip the row query. A reversible sort can load the last window in reverse order and then restore it. Page sizes `0`, `-1` and `Integer.MAX_VALUE` use the unpaged branch.
- [Slices](../jimmer-reactive-sql/src/main/java/io/github/flynndi/jimmer/reactive/impl/ReactiveConfigurableRootQueryImpl.java) fetch one extra row for the tail flag. `exists` and `fetchUnlimitedCount` have dedicated plans. Preserve grouping, distinct projections, joins required by filters and count semantics when optimizing.
- [Streaming](streaming.md) shares planning, readers and association assembly. A driver's row may expire when its callback returns. Decode it before crossing that boundary.

## Fetchers and resolvers

[AssociationFetch](../jimmer-reactive-sql/src/main/java/org/babyfish/jimmer/sql/fetcher/impl/AssociationFetch.java) walks the Fetcher with Jimmer's join visitor. Match the traversal used by SQL rendering and row readers. Implicit dependencies of ID views and computed properties are already present in the field map. An embedded scalar projection and a computed value can be satisfied by the root row.

| Shape | Current behavior |
| --- | --- |
| ID-only references or references fully projected by a join | Resolve from the selected row. A field filter on either path is rejected. |
| Column-backed local many-to-one or inverse one-to-many | One additional SELECT-loaded association across the projection. A join-depth cutoff can create a continuation. |
| Recursive collection | Support bounded default recursion. Depth zero skips the lookup but still validates field predicates. |
| Additional independent associations, arbitrary nested SELECT fetches, remote fields, per-parent paging or unsupported type branches | Fail explicitly. Expanding these shapes requires projection, cache and cancellation tests. |
| Transient properties | [FetchTarget](../jimmer-reactive-sql/src/main/java/org/babyfish/jimmer/sql/fetcher/impl/FetchTarget.java) discovers them separately and tracks the projection slot and owner path. |

[AssociationQueries](../jimmer-reactive-sql/src/main/java/org/babyfish/jimmer/sql/fetcher/impl/AssociationQueries.java) builds ordinary Jimmer predicates, including `key.in(ids)`. This retains embedded key expansion and scalar provider behavior. Model ordering and allowed field sorting apply to each batch. Reject `where` in field filters before the lookup can run.

[AssociationLoader](../jimmer-reactive-sql/src/main/java/io/github/flynndi/jimmer/reactive/impl/AssociationLoader.java) groups keys, loads target rows or owner-target pairs, then attaches immutable values via [AssociationIndex](../jimmer-reactive-sql/src/main/java/io/github/flynndi/jimmer/reactive/impl/AssociationIndex.java). Preserve empty collections, null references and duplicate root positions. Continue bounded recursion only after the current layer resolves.

For [ReactiveTransientResolver](../jimmer-reactive-sql/src/main/java/io/github/flynndi/jimmer/reactive/ReactiveTransientResolver.java), return a stage of owner ID to value. Association values use target IDs or ID lists. Issue nested queries through the supplied client bound to the same connection. Honor cancellation before launching another batch. `getParameterMapRef()` returning null disables caching, while `Ref.empty()` denotes a cacheable result without parameters.

## Save pipeline

[ReactiveSaveOptions](../jimmer-reactive-sql/src/main/java/io/github/flynndi/jimmer/reactive/impl/ReactiveSaveOptions.java) starts with `UPSERT` and `REPLACE` and copies the client's other policies. Command setters derive options so parallel uses of a base command stay independent.

1. [Single saves](../jimmer-reactive-sql/src/main/java/io/github/flynndi/jimmer/reactive/impl/ReactiveSimpleEntitySaveCommandImpl.java) run [preprocessors](../jimmer-reactive-sql/src/main/java/io/github/flynndi/jimmer/reactive/impl/SavePreProcessors.java) and validate graph shape and requested output. Create, edit and resolve drafts in a synchronous draft context. Pass resolved immutable values across asynchronous boundaries.
2. Check transaction and generated-key requirements on the acquired connection. Marking a transaction required only guards the current connection. Use a framework transaction for atomic multi-statement operations.
3. [Interceptors](../jimmer-reactive-sql/src/main/java/io/github/flynndi/jimmer/reactive/impl/SaveInterceptors.java) may need the original row. Read it in the same scope before editing the draft. Preserve the original for trigger comparisons. Apply configured [ID-only target checks](../jimmer-reactive-sql/src/main/java/io/github/flynndi/jimmer/reactive/impl/ReactiveIdOnlyTargetChecker.java) before the affected write.
4. [ScalarSaves](../jimmer-reactive-sql/src/main/java/io/github/flynndi/jimmer/reactive/impl/ScalarSaves.java) handles mode, lookup, update, optimistic locking and upsert decisions. Reuse [InsertPlan](../jimmer-reactive-sql/src/main/java/org/babyfish/jimmer/sql/ast/impl/mutation/InsertPlan.java), [GeneratedIds](../jimmer-reactive-sql/src/main/java/org/babyfish/jimmer/sql/ast/impl/mutation/GeneratedIds.java) and dialect rendering. Verify row counts, generated values and unchanged inputs for each supported mode.
5. [SaveResultFetch](../jimmer-reactive-sql/src/main/java/io/github/flynndi/jimmer/reactive/impl/SaveResultFetch.java) validates projection support before a write can commit. Use native returning columns where possible, trim complete values or reload accepted IDs on the same connection. Capture changed columns for listeners before trimming the user result.

### Graph boundaries

- A single save can use ID-only parent references. A new local many-to-one parent requires `INSERT_ONLY` plus `APPEND`. The parent must precede the child insert. Updating that parent through the graph or nesting another new parent is unsupported.
- [ChildSaves](../jimmer-reactive-sql/src/main/java/io/github/flynndi/jimmer/reactive/impl/ChildSaves.java) accepts one local inverse one-to-many collection with single long keys and its own foreign-key checks. The parent supplies the back-reference. `APPEND`, `MERGE` and `REPLACE` differ on existing IDs and dissociation. Only `MERGE` accepts edits to identified child rows. Dissociation by delete has leaf restrictions.
- [Batch saves](../jimmer-reactive-sql/src/main/java/io/github/flynndi/jimmer/reactive/impl/ReactiveBatchEntitySaveCommandImpl.java) reject loaded to-one associations. For a supported collection graph, prepare each root and validate all plans before writing in input order. Preserve per-item results when deciding between a driver batch and individual statements.

## Direct mutations, deletes and links

| Entry | Invariants |
| --- | --- |
| [Direct update](../jimmer-reactive-sql/src/main/java/io/github/flynndi/jimmer/reactive/impl/ReactiveMutableUpdateImpl.java) | Use [UpdatePlan](../jimmer-reactive-sql/src/main/java/org/babyfish/jimmer/sql/ast/impl/mutation/UpdatePlan.java). Transaction listeners need stable IDs and old/new row snapshots. |
| [Insert or upsert from a selection](../jimmer-reactive-sql/src/main/java/io/github/flynndi/jimmer/reactive/impl/ReactiveAbstractInsertFromSelectImpl.java) | Preserve the typed base-table source, assignment order, dialect capability checks and optional returning projection. Per-row ID generation and transaction triggers are unsupported on this path. |
| [Delete](../jimmer-reactive-sql/src/main/java/io/github/flynndi/jimmer/reactive/impl/ReactiveDeleter.java) | Explicit ID deletion uses `IGNORE_ALL`. Authorize those IDs at the call site. Conditional deletion honors query filters. Distinguish physical deletion from logical marking, which also guards against marking an already deleted row. |
| [Middle-table operations](../jimmer-reactive-sql/src/main/java/io/github/flynndi/jimmer/reactive/impl/ReactiveMiddleTableOperator.java) | Respect source and target direction, composite key order, link filters, logical deletion and conflict policy. When listeners need exact pairs, a count alone may be insufficient. |

For cascades, inspect [child table operations](../jimmer-reactive-sql/src/main/java/io/github/flynndi/jimmer/reactive/impl/ReactiveChildTableOperator.java) and the deleter together. Validate dissociation actions, collect dependent mutations and detect cycles before flushing writes. Preserve affected counts per entity and association table.

## Failure translation

[SaveErrors](../jimmer-reactive-sql/src/main/java/io/github/flynndi/jimmer/reactive/impl/SaveErrors.java) uses the driver's unique-constraint classification. For dialects that abort the transaction on error, recover through a savepoint when available. Run [entity investigation](../jimmer-reactive-sql/src/main/java/io/github/flynndi/jimmer/reactive/impl/ReactiveEntityInvestigator.java) only with a known entity, a live transaction and successful recovery. Cancellation skips diagnosis while cleanup still runs.

[FailureTranslation](../jimmer-reactive-sql/src/main/java/io/github/flynndi/jimmer/reactive/impl/FailureTranslation.java) must report the original failing statement, including its variables and purpose. Investigation SQL cannot overwrite that context. If a stream and a lookup fail concurrently, use the statement associated with the propagated primary error. Translate once after cleanup.

## Events and caches

[ReactiveTriggersImpl](../jimmer-reactive-sql/src/main/java/io/github/flynndi/jimmer/reactive/impl/ReactiveTriggersImpl.java) delivers Jimmer entity and association events on the calling thread. Transaction listeners run before commit and must stay non-blocking. Notify all applicable listeners for a change before propagating the first failure. Preserve forward and inverse link events.

[ReactiveCache](../jimmer-reactive-sql/src/main/java/io/github/flynndi/jimmer/reactive/cache/ReactiveCache.java) scopes entries by data source, parameters and active filters. A missing key is a miss. A present null is a cached negative result. Read values and the backend version atomically. Publish misses with `putAllIfUnchanged`. A failed comparison must not be retried against a newer version. Evictions must advance that version even for absent keys.

- [ReactiveCacheLoader](../jimmer-reactive-sql/src/main/java/io/github/flynndi/jimmer/reactive/impl/ReactiveCacheLoader.java) checks filter scope and parameter support. Recheck scope after acquiring the connection. Bypass unsafe projections, bound clients, configured replica routing, locking reads and active or unknown transaction state.
- With the [transaction cache operator](../jimmer-reactive-sql/src/main/java/io/github/flynndi/jimmer/reactive/cache/ReactiveTransactionCacheOperator.java) enabled, record invalidation in the transaction before changes can become visible. `StatementExecution.mutateObserved` can track keys only when it can prove the affected scope. Fall back to broad invalidation if filters, resolver caches, inheritance or list ordering make the keys uncertain. See [transaction completion](transaction.md).

## Regression map

Use [testing](testing.md) to select the matching task. Add assertions for observable behavior on the reactive path.

| Area | Start here |
| --- | --- |
| Filters and projections | [ID lookup](../jimmer-reactive-vertx/src/test/java/io/github/flynndi/jimmer/reactive/vertx/postgres/PostgresIdQueryTest.java), [paging](../jimmer-reactive-vertx/src/test/java/io/github/flynndi/jimmer/reactive/vertx/postgres/PostgresPageTest.java), [unions](../jimmer-reactive-vertx/src/test/java/io/github/flynndi/jimmer/reactive/vertx/postgres/PostgresUnionTest.java) |
| Assembly | [Parent references](../jimmer-reactive-vertx/src/test/java/io/github/flynndi/jimmer/reactive/vertx/postgres/PostgresParentFetchTest.java), [recursive collections](../jimmer-reactive-vertx/src/test/java/io/github/flynndi/jimmer/reactive/vertx/postgres/PostgresTreeFetchTest.java), [resolvers](../jimmer-reactive-vertx/src/test/java/io/github/flynndi/jimmer/reactive/vertx/postgres/PostgresTransientResolverTest.java) |
| Writes and errors | [Graph saves](../jimmer-reactive-vertx/src/test/java/io/github/flynndi/jimmer/reactive/vertx/postgres/PostgresChildSaveTest.java), [command output](../jimmer-reactive-vertx/src/test/java/io/github/flynndi/jimmer/reactive/vertx/postgres/PostgresSaveProjectionTest.java), [conflicts](../jimmer-reactive-vertx/src/test/java/io/github/flynndi/jimmer/reactive/vertx/postgres/PostgresConflictTest.java), [savepoint failure](../jimmer-reactive-sql/src/test/java/io/github/flynndi/jimmer/reactive/impl/SaveErrorsTest.java) |
| Links and deletion | [Composite links](../jimmer-reactive-vertx/src/test/java/io/github/flynndi/jimmer/reactive/vertx/postgres/PostgresAssociationMappingTest.java), [cascades](../jimmer-reactive-vertx/src/test/java/io/github/flynndi/jimmer/reactive/vertx/postgres/PostgresCascadeDeleteTest.java), [transaction triggers](../jimmer-reactive-vertx/src/test/java/io/github/flynndi/jimmer/reactive/vertx/postgres/PostgresDeleteTriggerTest.java) |
| Cache concurrency | [Objects](../jimmer-reactive-vertx/src/test/java/io/github/flynndi/jimmer/reactive/vertx/postgres/PostgresObjectCacheTest.java), [properties](../jimmer-reactive-vertx/src/test/java/io/github/flynndi/jimmer/reactive/vertx/postgres/PostgresPropertyCacheTest.java), [invalidation](../jimmer-reactive-vertx/src/test/java/io/github/flynndi/jimmer/reactive/vertx/postgres/PostgresTransactionCacheOperatorTest.java) |
