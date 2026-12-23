# Jimmer Reactive

English · [简体中文](README.zh-CN.md)

Use Jimmer entities, type-safe queries and fetchers in Quarkus and Spring WebFlux. Write queries in Java or Kotlin and return a Mutiny `Uni` or Reactor `Mono` from your service. The framework manages the connection pool and transaction.

[Run an example](#run-an-example) · [Query execution](#query-execution) · [Install](#install) · [Settings and defaults](#settings-and-defaults) · [Query and write data](#query-and-write-data) · [Streaming](#streaming) · [Database support](#database-support)

## Run an example

With JDK 21, run **one** command from the repository root. Each example creates an in-memory H2 database, loads sample books and starts an HTTP server on port 8080.

| Example | Gradle command |
| --- | --- |
| [Quarkus · Java](quarkus-jimmer-reactive/integration-tests-java) | `./gradlew :quarkus-jimmer-reactive:integration-tests-java:quarkusDev` |
| [Quarkus · Kotlin](quarkus-jimmer-reactive/integration-tests-kotlin) | `./gradlew :quarkus-jimmer-reactive:integration-tests-kotlin:quarkusDev` |
| [Spring Boot · Java](jimmer-reactive-spring-boot/integration-tests-java) | `./gradlew :jimmer-reactive-spring-boot:integration-tests-java:bootRun` |
| [Spring Boot · Kotlin](jimmer-reactive-spring-boot/integration-tests-kotlin) | `./gradlew :jimmer-reactive-spring-boot:integration-tests-kotlin:bootRun` |

In a second terminal, fetch a book, filter a page and insert a new book.

```sh
curl http://localhost:8080/books/1
curl 'http://localhost:8080/books?name=learning&minPrice=51&maxPrice=60&size=1'
curl -H 'Content-Type: application/json' \
  -d '{"id":7,"name":"New book","edition":1,"price":12.50,"storeId":2}' \
  http://localhost:8080/books
curl http://localhost:8080/books/7
```

The first request returns *Learning GraphQL*. The page contains its second edition. The final request reads the committed book and its store, *MANNING*. Use a new ID if you repeat the insert.

## Query execution

The diagram traces a list query from the client to the database. In Quarkus, `MutinyKSqlClient` delegates to `MutinyJSqlClient`. In Spring Boot, `ReactorKSqlClient` delegates to `ReactorJSqlClient`. Both paths reach `ReactiveJSqlClient`. Kotlin coroutines can also use the Java core directly through `ReactiveKSqlClient`.

```mermaid
flowchart TD
    Q["Quarkus"] -->|Kotlin| MK["MutinyKSqlClient"]
    Q -->|Java| MJ["MutinyJSqlClient"]
    MK -->|delegates| MJ
    S["Spring Boot"] -->|Kotlin| RK["ReactorKSqlClient"]
    S -->|Java| RJ["ReactorJSqlClient"]
    RK -->|delegates| RJ
    MJ -->|Uni| C["ReactiveJSqlClient"]
    K["Kotlin coroutines<br/>ReactiveKSqlClient"] -->|suspend| C
    RJ -->|Mono| C
    C --> P["jimmer-reactive-sql.CompletionStage"]
    P --> E["ReactiveConnection"]
    E -->|Quarkus| V["Vert.x SQL Client"]
    E -->|Spring Boot| R["R2DBC"]
    V --> DB[("Database")]
    R --> DB
```

| Entry point | Client | `execute()` | `stream()` |
| --- | --- | --- | --- |
| Quarkus · Java | `MutinyJSqlClient` | `Uni<List<R>>` | `Multi<R>` |
| Quarkus · Kotlin | `MutinyKSqlClient` | `Uni<List<R>>` | `Multi<R>` |
| Spring Boot · Java | `ReactorJSqlClient` | `Mono<List<R>>` | `Flux<R>` |
| Spring Boot · Kotlin | `ReactorKSqlClient` | `Mono<List<R>>` | `Flux<R>` |
| Java core | `ReactiveJSqlClient` | `CompletionStage<List<R>>` | `Flow.Publisher<R>` |
| Kotlin coroutines | `ReactiveKSqlClient` | `List<R>` (`suspend`) | `Flow<R>` |

The `jimmer-reactive-sql` module maps rows to Jimmer objects, loads requested associations and returns the list through the JDK’s `CompletionStage` interface. It uses upstream `jimmer-core` for immutable objects and metadata.

## Install

This checkout targets **0.2.0-preview** and JDK 21. The examples use Jimmer 0.12.6, Quarkus 4.0.1 or Spring Boot 4.2.0. The Gradle Kotlin DSL and Maven snippets assume an existing framework application with its BOM and build plugin configured. Pick one integration and a driver. These examples use PostgreSQL.

**Keep one SQL implementation on the runtime classpath.** Exclude `org.babyfish.jimmer:jimmer-sql` if another dependency brings it in. It shares package names with this project. Use the official APT or KSP processor in the module containing your entities.

### Quarkus

```kotlin
dependencies {
    implementation("io.github.flynndi:quarkus-jimmer-reactive:0.2.0-preview")
    implementation("io.quarkus:quarkus-reactive-pg-client")
    implementation("io.quarkus:quarkus-config-yaml")
    implementation("io.quarkus:quarkus-rest-jackson")
    annotationProcessor("org.babyfish.jimmer:jimmer-apt:0.12.6")
}
```

<details>
<summary>Maven dependencies</summary>

```xml
<dependencies>
    <dependency>
        <groupId>io.github.flynndi</groupId>
        <artifactId>quarkus-jimmer-reactive</artifactId>
        <version>0.2.0-preview</version>
    </dependency>
    <dependency>
        <groupId>io.quarkus</groupId>
        <artifactId>quarkus-reactive-pg-client</artifactId>
    </dependency>
    <dependency>
        <groupId>io.quarkus</groupId>
        <artifactId>quarkus-config-yaml</artifactId>
    </dependency>
    <dependency>
        <groupId>io.quarkus</groupId>
        <artifactId>quarkus-rest-jackson</artifactId>
    </dependency>
</dependencies>
```

Also configure [Java annotation processing](#java-annotation-processing) in Maven.
</details>

#### Quarkus with multiple data sources

Put this in `src/main/resources/application.yml`. The `<default>` source connects to `books` and `inventory` connects to the inventory database. Match each name under `quarkus.datasource` (connections) and `quarkus.jimmer-reactive` (ORM settings). `<default>` identifies the default data source.

`enabled`, `language` and `database-validation-mode` are global. Every option shown under `<default>` also works under `inventory`. Omitted settings on a named source use their own defaults independently of the default source. For one database, remove both `inventory` blocks.

```yaml
quarkus:
  datasource:
    <default>:
      db-kind: postgresql
      username: "${DB_USER}"
      password: "${DB_PASSWORD}"
      reactive:
        url: postgresql://localhost:5432/books
    inventory:
      db-kind: postgresql
      username: "${INVENTORY_DB_USER}"
      password: "${INVENTORY_DB_PASSWORD}"
      reactive:
        url: postgresql://localhost:5432/inventory

  jimmer-reactive:
    enabled: true
    language: java
    database-validation-mode: NONE

    <default>:
      active: true
      trigger-type: TRANSACTION_ONLY
      # dialect: org.babyfish.jimmer.sql.dialect.PostgresDialect
      # default-schema: public
      default-enum-strategy: NAME
      is-foreign-key-enabled-by-default: true

      default-reference-fetch-type: SELECT
      default-batch-size: 128
      default-list-batch-size: 16
      max-join-fetch-depth: 3
      in-list-padding-enabled: false
      expanded-in-list-padding-enabled: false
      offset-optimizing-threshold: 2147483647
      reverse-sort-optimization-enabled: false

      mutation-transaction-required: true
      constraint-violation-translatable: true
      id-only-target-checking-level: NONE
      default-dissociation-action-checkable: true
      target-transferable: false
      dissociation-logical-delete-enabled: false
      max-command-join-count: 2

      show-sql: false
      pretty-sql: false
      inline-sql-variables: false
      # executor-context-prefixes: [com.example.books]

      transaction-cache:
        enabled: false
        batch-size: 32
        flush-interval: 1s

    inventory:
      active: true
      default-batch-size: 64
      mutation-transaction-required: true
```

Inject the default client directly. Use `@ReactiveDataSource` to select the named client.

```java
import io.github.flynndi.jimmer.reactive.quarkus.MutinyJSqlClient;
import io.quarkus.reactive.datasource.ReactiveDataSource;
import jakarta.enterprise.context.ApplicationScoped;
import jakarta.inject.Inject;

@ApplicationScoped
public class BookService {
    @Inject
    MutinyJSqlClient sql;

    @Inject
    @ReactiveDataSource("inventory")
    MutinyJSqlClient inventory;
}
```

Use one data source per reactive transaction. Quarkus fixes `enabled`, `language` and each source’s `trigger-type` at build time. See [settings and defaults](#settings-and-defaults) and [Quarkus integration](docs/quarkus.md).

### Spring Boot

```kotlin
dependencies {
    implementation("io.github.flynndi:jimmer-reactive-spring-boot-starter:0.2.0-preview")
    implementation("org.springframework.boot:spring-boot-starter-webflux")
    runtimeOnly("org.postgresql:r2dbc-postgresql:1.1.3.RELEASE")
    annotationProcessor("org.babyfish.jimmer:jimmer-apt:0.12.6")
}
```

<details>
<summary>Maven dependencies</summary>

```xml
<dependencies>
    <dependency>
        <groupId>io.github.flynndi</groupId>
        <artifactId>jimmer-reactive-spring-boot-starter</artifactId>
        <version>0.2.0-preview</version>
    </dependency>
    <dependency>
        <groupId>org.springframework.boot</groupId>
        <artifactId>spring-boot-starter-webflux</artifactId>
    </dependency>
    <dependency>
        <groupId>org.postgresql</groupId>
        <artifactId>r2dbc-postgresql</artifactId>
        <version>1.1.3.RELEASE</version>
        <scope>runtime</scope>
    </dependency>
</dependencies>
```

Also configure [Java annotation processing](#java-annotation-processing) in Maven.
</details>

#### Spring Boot with one data source

Put this in `src/main/resources/application.yml`. Configure the connection under `spring.r2dbc` and the client directly under `jimmer.reactive`. The starter uses the single `ConnectionFactory` selected by Spring.

```yaml
spring:
  r2dbc:
    url: r2dbc:postgresql://localhost:5432/books
    username: "${DB_USER}"
    password: "${DB_PASSWORD}"

jimmer:
  reactive:
    enabled: true
    language: java
    database-validation-mode: NONE
    trigger-type: TRANSACTION_ONLY
    # dialect: org.babyfish.jimmer.sql.dialect.PostgresDialect
    # default-schema: public
    # zone-id: UTC
    default-enum-strategy: NAME
    is-foreign-key-enabled-by-default: true

    default-reference-fetch-type: SELECT
    default-batch-size: 128
    default-list-batch-size: 16
    max-join-fetch-depth: 3
    in-list-padding-enabled: false
    expanded-in-list-padding-enabled: false
    offset-optimizing-threshold: 2147483647
    reverse-sort-optimization-enabled: false

    mutation-transaction-required: true
    constraint-violation-translatable: true
    id-only-target-checking-level: NONE
    default-dissociation-action-checkable: true
    target-transferable: false
    dissociation-logical-delete-enabled: false
    max-command-join-count: 2
    default-type-change-allowed: false
    default-save-returning-enabled: true
    default-save-result-reads-all-properties: false

    show-sql: false
    pretty-sql: false
    inline-sql-variables: false
    # executor-context-prefixes: [com.example.books]

    transaction-cache:
      enabled: false
      batch-size: 32
      flush-interval: 1s
```

Use constructor injection for `io.github.flynndi.jimmer.reactive.spring.ReactorJSqlClient`. See [settings and defaults](#settings-and-defaults) and [Spring Boot integration](docs/spring-boot.md).

### Java annotation processing

The Gradle examples already include APT. For Maven, add this path to the `maven-compiler-plugin` configuration in the entity module.

```xml
<annotationProcessorPaths>
    <path>
        <groupId>org.babyfish.jimmer</groupId>
        <artifactId>jimmer-apt</artifactId>
        <version>0.12.6</version>
    </path>
</annotationProcessorPaths>
```

### Kotlin setup

For Kotlin entities, apply the Kotlin JVM and KSP plugins. The examples use Kotlin 2.4.21 and KSP 2.3.16. Replace the Java `annotationProcessor` line with the following dependencies.

```kotlin
dependencies {
    implementation("io.github.flynndi:jimmer-reactive-sql-kotlin:0.2.0-preview")
    ksp("org.babyfish.jimmer:jimmer-ksp:0.12.6")
}
```

Set `quarkus.jimmer-reactive.language=kotlin` for `MutinyKSqlClient` or `jimmer.reactive.language=kotlin` for `ReactorKSqlClient`. See the [Quarkus](quarkus-jimmer-reactive/integration-tests-kotlin/build.gradle.kts) and [Spring Boot](jimmer-reactive-spring-boot/integration-tests-kotlin/build.gradle.kts) builds for DTO generation and coroutine dependencies.

## Query and write data

The snippets use the example [Java](quarkus-jimmer-reactive/integration-tests-java/src/main/java/io/github/flynndi/jimmer/reactive/quarkus/example/entity/Book.java) and [Kotlin](jimmer-reactive-spring-boot/integration-tests-kotlin/src/main/kotlin/io/github/flynndi/jimmer/reactive/spring/example/entity/Book.kt) models. In your own application, create the matching tables and set the credential environment variables referenced by your YAML. APT generates `BookTable`, `BookFetcher` and `BookDraft`. KSP generates the Kotlin DSL.

### Java

Inject the client as `sql`. This method body works in both frameworks. When `name` is `null`, `ilikeIf` omits that filter. Pages start at zero.

```java
var book = BookTable.$;
var detail = BookFetcher.$.allScalarFields().store(BookStoreFetcher.$.name());
var query = sql.createQuery(book)
        .where(book.name().ilikeIf(name))
        .orderBy(book.id())
        .select(book.fetch(detail));

return query.fetchPage(0, 20);
```

Use `query.execute()` for a list. For a lookup, `sql.findById(detail, id)` emits a nullable item in a Quarkus `Uni` and an empty `Mono` in Spring when there is no match. ID lookups apply user filters. ID deletions bypass those filters, so authorize IDs before deletion.

### Kotlin

```kotlin
fun search(name: String?) =
    sql.createQuery(Book::class) {
        where(table.name.`ilike?`(name))
        orderBy(table.id)
        select(table)
    }.fetchPage(0, 20)
```

Import the generated entity extensions and `` org.babyfish.jimmer.sql.kt.ast.expression.`ilike?` ``. The same function returns a `Uni` with `MutinyKSqlClient` and a `Mono` with `ReactorKSqlClient`. See [Mutiny queries](quarkus-jimmer-reactive/integration-tests-kotlin/src/main/kotlin/io/github/flynndi/jimmer/reactive/quarkus/example/resource/BookResource.kt) and [Reactor with suspend handlers](jimmer-reactive-spring-boot/integration-tests-kotlin/src/main/kotlin/io/github/flynndi/jimmer/reactive/spring/example/controller/BookController.kt).

### Transactions and writes

The configuration above requires an active transaction for mutations. Return the asynchronous result from a framework-managed service so the framework can commit or roll back when it finishes.

```java
// Quarkus, jakarta.transaction.Transactional
@Transactional
public Uni<Book> create(BookInput input) {
    return sql.saveCommand(input.toEntity())
            .setMode(SaveMode.INSERT_ONLY)
            .execute()
            .chain(result -> sql.findOneById(
                    BookFetcher.$.allScalarFields().store(BookStoreFetcher.$.name()),
                    result.getModifiedEntity().id()
            ));
}
```

```java
// Spring Boot, org.springframework.transaction.annotation.Transactional
@Transactional
public Mono<Book> create(BookInput input) {
    return sql.saveCommand(input.toEntity())
            .setMode(SaveMode.INSERT_ONLY)
            .execute()
            .flatMap(result -> sql.findOneById(
                    BookFetcher.$.allScalarFields().store(BookStoreFetcher.$.name()),
                    result.getModifiedEntity().id()
            ));
}
```

`BookInput` comes from the [DTO definition](quarkus-jimmer-reactive/integration-tests-java/src/main/dto/io/github/flynndi/jimmer/reactive/quarkus/example/entity/Book.dto). For a default save use `sql.save(book)`. To delete by an authorized ID return `sql.deleteById(Book.class, id)` in a transaction. See the complete [Quarkus](quarkus-jimmer-reactive/integration-tests-java/src/main/java/io/github/flynndi/jimmer/reactive/quarkus/example/service/BookService.java) and [Spring](jimmer-reactive-spring-boot/integration-tests-java/src/main/java/io/github/flynndi/jimmer/reactive/spring/example/service/BookService.java) services.

## Streaming

Use `stream()` or `stream(batchSize)` inside an active transaction. Each subscription runs the query again. Use `limit` to bound the number of rows. The driver may buffer more than one batch.

```java
var book = BookTable.$;
var rows = sql.createQuery(book).orderBy(book.id()).select(book).limit(100).stream(16);
```

- **Quarkus 4.0.1** — Invoke the transactional CDI method on a safe duplicated Vert.x event-loop context. Consume the `Multi` inside the returned `Uni`, for example `return rows.select().first(5).collect().asList()`. Returning `Multi` directly from this interceptor can fail.
- **Spring WebFlux** — A Spring-managed `@Transactional` method can return the `Flux` directly. Keep the subscription in the same Reactor context.

## Database support

| Database | Quarkus / Vert.x | Spring Boot / R2DBC |
| --- | --- | --- |
| PostgreSQL, MySQL, MariaDB | Yes | Yes |
| SQL Server, Oracle | Yes | Yes |
| H2 | Example JDBC bridge, no streaming | Yes |

Oracle drivers use Oracle JDBC internally. Oracle R2DBC streams support ordinary columns only. A fetcher or resolver that needs an additional query while a stream is open works on Vert.x PostgreSQL, MySQL and MariaDB, and on Oracle R2DBC for ordinary columns. For other combinations use `execute()` or pagination. See [driver differences](docs/drivers.md) and [streaming limits](docs/streaming.md).

## Settings and defaults

[Quarkus multi-source YAML](#quarkus-with-multiple-data-sources) · [Spring Boot single-source YAML](#spring-boot-with-one-data-source)

These are all Jimmer settings exposed by the two integrations. Under `quarkus.jimmer-reactive` the first three settings are global and the rest belong to a data source. Under `jimmer.reactive` the settings apply to one Spring client. The tables show defaults. Commented YAML lines illustrate optional overrides.

### Shared settings

| Setting | Default | Behavior and limits |
| --- | --- | --- |
| `enabled` | `true` | Enable the integration. |
| `language` | `java` | Use `java` or `kotlin`. Kotlin also needs the Kotlin SQL module. |
| `database-validation-mode` | `NONE` | Check mappings on startup. `NONE` skips validation, `WARNING` logs failures and `ERROR` stops startup. |
| `trigger-type` | `TRANSACTION_ONLY` | Event source. `TRANSACTION_ONLY`, `BINLOG_ONLY` or `BOTH`. Supply external events for binlog processing. |
| `dialect` | Unset | Fully qualified dialect class. Takes priority over a dialect bean and driver inference. |
| `default-schema` | Unset | Schema for unqualified tables. A `DatabaseSchemaStrategy` bean takes precedence. |
| `default-enum-strategy` | `NAME` | Map enums by `NAME` or `ORDINAL` unless the property overrides it. |
| `is-foreign-key-enabled-by-default` | `true` | Assume physical foreign keys when the dialect and mapping permit. |
| `default-reference-fetch-type` | `SELECT` | Default to-one fetch strategy. Choose `SELECT`, `JOIN_IF_NO_CACHE` or `JOIN_ALWAYS`. `AUTO` is invalid here. |
| `default-batch-size` | `128` | Reference keys per batch and default `stream()` batch size. Minimum 1. |
| `default-list-batch-size` | `16` | Parent keys per collection fetch. Minimum 1. |
| `max-join-fetch-depth` | `3` | Maximum join fetch depth. Zero disables join fetching. |
| `in-list-padding-enabled` | `false` | Repeat the last operand to reduce the number of distinct `IN` statement shapes. |
| `expanded-in-list-padding-enabled` | `false` | Pad expanded tuple predicates on dialects without tuple `IN` support. |
| `offset-optimizing-threshold` | `2147483647` | Minimum offset for eligible ID-first pagination. Must be nonnegative. |
| `reverse-sort-optimization-enabled` | `false` | Allow reverse scans near the last page, restoring the requested order. |
| `mutation-transaction-required` | `false` | Require an active transaction for writes. Both examples enable this. |
| `constraint-violation-translatable` | `true` | Translate supported constraint failures into specific save exceptions. |
| `id-only-target-checking-level` | `NONE` | Check association targets specified only by ID. `NONE` skips, `FAKE` checks references without real foreign keys, `ALL` checks all. |
| `default-dissociation-action-checkable` | `true` | Check for detached children when no dissociation action is specified. |
| `target-transferable` | `false` | Allow moving a child to another parent by default. |
| `dissociation-logical-delete-enabled` | `false` | Allow logical deletion of detached children when the mapping supports it. |
| `max-command-join-count` | `2` | Maximum join depth for dissociation commands, from 0 to 8. |
| `show-sql` | `false` | Log executed SQL. Logs can contain sensitive parameter values. |
| `pretty-sql` | `false` | Format SQL across multiple lines. |
| `inline-sql-variables` | `false` | Insert bound values into formatted SQL. Requires `pretty-sql`. |
| `executor-context-prefixes` | Unset | List of application package or class prefixes for SQL call-site logging. |
| `transaction-cache.enabled` | `false` | Enable the transactional cache invalidation log and managed delivery. |
| `transaction-cache.batch-size` | `32` | Maximum committed records per delivery. Minimum 1 when enabled. |
| `transaction-cache.flush-interval` | `1s` | Delay between deliveries or retries. Minimum `1ms` when enabled. |

For managed transaction caching, supply a `ReactiveCacheFactory` that creates caches or a `ReactiveCacheInvalidator`. Spring’s managed invalidation log also requires an `R2dbcTransactionManager` using the same `ConnectionFactory`. See [transactional invalidation](docs/transaction.md#cache-consistency).

### Quarkus only

| Setting | Default | Behavior and limits |
| --- | --- | --- |
| `active` | `true` | Enable this client when its pool is active. |

### Spring Boot only

Only Spring Boot currently binds these four keys from YAML. In Quarkus, a CDI `Consumer<ReactiveJSqlClient.Builder>` can call the corresponding setters.

| Setting | Default | Behavior and limits |
| --- | --- | --- |
| `zone-id` | Unset | Time zone for temporal conversions. A `ZoneId` bean takes priority. Falls back to the JVM zone. |
| `default-type-change-allowed` | `false` | Allow a save to replace a subtype with another at the same ID in single-table inheritance. |
| `default-save-returning-enabled` | `true` | Prefer `RETURNING` for supported save projections. Generated IDs are still retrieved when disabled. |
| `default-save-result-reads-all-properties` | `false` | Read back all properties requested by the explicit save Fetcher, including caller-supplied values. |

## License

[Apache License 2.0](LICENSE) · [Jimmer attribution](NOTICE)
