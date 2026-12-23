# Jimmer Reactive

[English](README.md) · 简体中文

在 Quarkus 或 Spring WebFlux 中使用 Jimmer 实体、类型安全的查询和 Fetcher。应用可以用 Java 或 Kotlin 编写查询，直接从业务方法返回 Mutiny 的 `Uni` 或 Reactor 的 `Mono`。连接池和事务由框架管理。

[运行示例](#运行示例) · [查询执行流程](#查询执行流程) · [接入项目](#接入项目) · [配置项与默认值](#配置项与默认值) · [查询与写入](#查询与写入) · [流式查询](#流式查询) · [数据库支持](#数据库支持)

## 运行示例

安装 JDK 21 后，在仓库根目录任选一条命令运行。每个示例会创建 H2 内存数据库、导入图书数据，并在 8080 端口启动 HTTP 服务。

| 示例 | Gradle 命令 |
| --- | --- |
| [Quarkus · Java](quarkus-jimmer-reactive/integration-tests-java) | `./gradlew :quarkus-jimmer-reactive:integration-tests-java:quarkusDev` |
| [Quarkus · Kotlin](quarkus-jimmer-reactive/integration-tests-kotlin) | `./gradlew :quarkus-jimmer-reactive:integration-tests-kotlin:quarkusDev` |
| [Spring Boot · Java](jimmer-reactive-spring-boot/integration-tests-java) | `./gradlew :jimmer-reactive-spring-boot:integration-tests-java:bootRun` |
| [Spring Boot · Kotlin](jimmer-reactive-spring-boot/integration-tests-kotlin) | `./gradlew :jimmer-reactive-spring-boot:integration-tests-kotlin:bootRun` |

打开另一个终端，依次查询图书、按条件分页、新增图书并回查。

```sh
curl http://localhost:8080/books/1
curl 'http://localhost:8080/books?name=learning&minPrice=51&maxPrice=60&size=1'
curl -H 'Content-Type: application/json' \
  -d '{"id":7,"name":"New book","edition":1,"price":12.50,"storeId":2}' \
  http://localhost:8080/books
curl http://localhost:8080/books/7
```

第一个请求返回《Learning GraphQL》，分页结果中只有这本书的第二版。最后一个请求可以读到刚刚提交的新书及其所属书店 *MANNING*。重复新增时请换一个 ID。

## 查询执行流程

下图展示一次列表查询从客户端到数据库的执行过程。Quarkus 的 `MutinyKSqlClient` 委托给 `MutinyJSqlClient`，Spring Boot 的 `ReactorKSqlClient` 委托给 `ReactorJSqlClient`。两条路径都进入 `ReactiveJSqlClient`。Kotlin 协程也可以通过 `ReactiveKSqlClient` 直接使用 Java 核心。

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

| 入口 | 客户端 | `execute()` | `stream()` |
| --- | --- | --- | --- |
| Quarkus · Java | `MutinyJSqlClient` | `Uni<List<R>>` | `Multi<R>` |
| Quarkus · Kotlin | `MutinyKSqlClient` | `Uni<List<R>>` | `Multi<R>` |
| Spring Boot · Java | `ReactorJSqlClient` | `Mono<List<R>>` | `Flux<R>` |
| Spring Boot · Kotlin | `ReactorKSqlClient` | `Mono<List<R>>` | `Flux<R>` |
| Java 核心 | `ReactiveJSqlClient` | `CompletionStage<List<R>>` | `Flow.Publisher<R>` |
| Kotlin 协程 | `ReactiveKSqlClient` | `List<R>` (`suspend`) | `Flow<R>` |

`jimmer-reactive-sql` 模块把行映射为 Jimmer 对象，按需加载关联后，通过 JDK 的 `CompletionStage` 接口返回列表查询结果。不可变对象和元数据来自官方 `jimmer-core`。

## 接入项目

当前源码版本为 **0.2.0-preview**，使用 JDK 21。示例基于 Jimmer 0.12.6，分别使用 Quarkus 4.0.1 和 Spring Boot 4.2.0。以下 Gradle Kotlin DSL 和 Maven 片段适用于已经配置好框架 BOM 和构建插件的项目。选择一套框架及对应驱动即可，下面以 PostgreSQL 为例。

**运行时只保留一份 SQL 实现。** 本项目与官方的 `org.babyfish.jimmer:jimmer-sql` 共用部分包名。如果其他依赖传递引入了这个制品，需要排除它。实体所在模块仍然使用官方 APT 或 KSP 生成代码。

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
<summary>Maven 依赖</summary>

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

Maven 项目还要配置 [Java 注解处理器](#java-注解处理器)。
</details>

#### Quarkus 多数据源配置

将下面的配置写入 `src/main/resources/application.yml`。`<default>` 对应 `books` 库，`inventory` 对应库存库。连接信息写在 `quarkus.datasource` 下，ORM 选项写在 `quarkus.jimmer-reactive` 下，两处使用相同的数据源名。`<default>` 是默认数据源的标记。

`enabled`、`language` 和 `database-validation-mode` 全局生效。`<default>` 下列出了全部按库配置项，`inventory` 也可以使用这些选项。命名库省略的选项使用框架默认值，不继承默认库的设置。只连接一个库时，删除两处 `inventory` 即可。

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

默认客户端直接注入。使用 `@ReactiveDataSource` 选择命名客户端。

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

同一笔响应式事务只能使用一个数据源。`enabled`、`language` 和各数据源的 `trigger-type` 在构建时确定。详见[配置项与默认值](#配置项与默认值)和 [Quarkus 集成](docs/quarkus.md)。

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
<summary>Maven 依赖</summary>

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

Maven 项目还要配置 [Java 注解处理器](#java-注解处理器)。
</details>

#### Spring Boot 单数据源配置

将下面的配置写入 `src/main/resources/application.yml`。`spring.r2dbc` 配置数据库连接，`jimmer.reactive` 下直接填写客户端选项。Starter 使用 Spring 选定的一个 `ConnectionFactory`。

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

通过构造器注入 `io.github.flynndi.jimmer.reactive.spring.ReactorJSqlClient`。详见[配置项与默认值](#配置项与默认值)和 [Spring Boot 集成](docs/spring-boot.md)。

### Java 注解处理器

以上 Gradle 配置已包含 APT。Maven 项目在实体模块的 `maven-compiler-plugin` 配置中添加以下处理器路径。

```xml
<annotationProcessorPaths>
    <path>
        <groupId>org.babyfish.jimmer</groupId>
        <artifactId>jimmer-apt</artifactId>
        <version>0.12.6</version>
    </path>
</annotationProcessorPaths>
```

### Kotlin 配置

如果使用 Kotlin 定义实体，请启用 Kotlin JVM 和 KSP 插件。示例使用 Kotlin 2.4.21 和 KSP 2.3.16。将上面的 Java `annotationProcessor` 依赖替换成以下两项。

```kotlin
dependencies {
    implementation("io.github.flynndi:jimmer-reactive-sql-kotlin:0.2.0-preview")
    ksp("org.babyfish.jimmer:jimmer-ksp:0.12.6")
}
```

Quarkus 设置 `quarkus.jimmer-reactive.language=kotlin` 后注入 `MutinyKSqlClient`。Spring Boot 设置 `jimmer.reactive.language=kotlin` 后注入 `ReactorKSqlClient`。DTO 生成与协程依赖见 [Quarkus 示例](quarkus-jimmer-reactive/integration-tests-kotlin/build.gradle.kts)和 [Spring Boot 示例](jimmer-reactive-spring-boot/integration-tests-kotlin/build.gradle.kts)。

## 查询与写入

以下代码沿用示例中的 [Java 实体](quarkus-jimmer-reactive/integration-tests-java/src/main/java/io/github/flynndi/jimmer/reactive/quarkus/example/entity/Book.java)和 [Kotlin 实体](jimmer-reactive-spring-boot/integration-tests-kotlin/src/main/kotlin/io/github/flynndi/jimmer/reactive/spring/example/entity/Book.kt)。接入自己的数据库时，请提前建好对应的表，并设置所选配置中引用的数据库账号和密码环境变量。APT 会生成 `BookTable`、`BookFetcher` 和 `BookDraft`，KSP 会生成 Kotlin DSL。

### Java

将注入的客户端命名为 `sql`。两套框架可共用下面的方法体。可选参数 `name` 为 `null` 时，`ilikeIf` 会省略该条件。页码从 0 开始。

```java
var book = BookTable.$;
var detail = BookFetcher.$.allScalarFields().store(BookStoreFetcher.$.name());
var query = sql.createQuery(book)
        .where(book.name().ilikeIf(name))
        .orderBy(book.id())
        .select(book.fetch(detail));

return query.fetchPage(0, 20);
```

取列表时调用 `query.execute()`。按 ID 读取时，`sql.findById(detail, id)` 会应用用户过滤器。未命中时，Quarkus 的 `Uni` 发出 `null`，Spring 的 `Mono` 为空。按 ID 删除会跳过这些过滤器，调用前须自行校验权限。

### Kotlin

```kotlin
fun search(name: String?) =
    sql.createQuery(Book::class) {
        where(table.name.`ilike?`(name))
        orderBy(table.id)
        select(table)
    }.fetchPage(0, 20)
```

导入实体包下生成的扩展，以及 `` org.babyfish.jimmer.sql.kt.ast.expression.`ilike?` ``。同一个函数使用 `MutinyKSqlClient` 时返回 `Uni`，使用 `ReactorKSqlClient` 时返回 `Mono`。完整示例见 [Mutiny 查询](quarkus-jimmer-reactive/integration-tests-kotlin/src/main/kotlin/io/github/flynndi/jimmer/reactive/quarkus/example/resource/BookResource.kt)和 [Reactor 与挂起函数](jimmer-reactive-spring-boot/integration-tests-kotlin/src/main/kotlin/io/github/flynndi/jimmer/reactive/spring/example/controller/BookController.kt)。

### 事务和写入

上面的配置要求写操作在活动事务内执行。在框架管理的服务方法里直接返回异步结果，框架会在执行结束后提交或回滚。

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

`BookInput` 由 [DTO 文件](quarkus-jimmer-reactive/integration-tests-java/src/main/dto/io/github/flynndi/jimmer/reactive/quarkus/example/entity/Book.dto)生成。默认保存使用 `sql.save(book)`，按已授权的 ID 删除时，在事务方法中返回 `sql.deleteById(Book.class, id)`。完整服务代码见 [Quarkus](quarkus-jimmer-reactive/integration-tests-java/src/main/java/io/github/flynndi/jimmer/reactive/quarkus/example/service/BookService.java) 和 [Spring](jimmer-reactive-spring-boot/integration-tests-java/src/main/java/io/github/flynndi/jimmer/reactive/spring/example/service/BookService.java)。

## 流式查询

在活动事务内消费 `stream()` 或 `stream(batchSize)`。每次订阅都会重新执行查询。要限制总行数请使用 `limit`，驱动可能一次缓存多批数据。

```java
var book = BookTable.$;
var rows = sql.createQuery(book).orderBy(book.id()).select(book).limit(100).stream(16);
```

- **Quarkus 4.0.1** 在安全的 Vert.x duplicated context 的事件循环线程上调用 CDI 事务方法，在返回的 `Uni` 内消费 `Multi`，例如 `return rows.select().first(5).collect().asList()`。直接从该事务方法返回 `Multi` 可能导致拦截器报错。
- **Spring WebFlux** 由 Spring 代理的 `@Transactional` 方法可以直接返回 `Flux`。订阅期间保持在同一个 Reactor 上下文中。

## 数据库支持

| 数据库 | Quarkus / Vert.x | Spring Boot / R2DBC |
| --- | --- | --- |
| PostgreSQL, MySQL, MariaDB | 支持 | 支持 |
| SQL Server, Oracle | 支持 | 支持 |
| H2 | 示例使用 JDBC 桥，不支持流式查询 | 支持 |

两套 Oracle 驱动底层都使用 Oracle JDBC。Oracle R2DBC 的流式查询仅支持普通列。如果 Fetcher 或 Resolver 需要在根流打开时执行追加查询，目前可用的组合是 Vert.x 的 PostgreSQL、MySQL、MariaDB 以及 Oracle R2DBC 的普通列。其他组合请使用 `execute()` 或分页。详见[驱动差异](docs/drivers.md)和[流式查询限制](docs/streaming.md)。

## 配置项与默认值

[Quarkus 多数据源 YAML](#quarkus-多数据源配置) · [Spring Boot 单数据源 YAML](#spring-boot-单数据源配置)

下面列出两个扩展的全部 Jimmer 配置。Quarkus 使用 `quarkus.jimmer-reactive`，前三项是全局设置，其余按数据源配置。Spring Boot 使用 `jimmer.reactive`，只配置一个客户端。表中为默认值，YAML 中注释掉的可选项展示了填写格式。

### 共享配置

| 配置项 | 默认值 | 用途与限制 |
| --- | --- | --- |
| `enabled` | `true` | 启用框架集成。 |
| `language` | `java` | 可选 `java`、`kotlin`。后者还需 Kotlin SQL 模块。 |
| `database-validation-mode` | `NONE` | 启动时检查数据库映射。`NONE` 跳过，`WARNING` 记录告警，`ERROR` 使启动失败。 |
| `trigger-type` | `TRANSACTION_ONLY` | 事件来源。可选 `TRANSACTION_ONLY`、`BINLOG_ONLY`、`BOTH`。使用 binlog 时需自行接入外部事件。 |
| `dialect` | 未指定 | 方言类全名。优先级高于方言 Bean 和驱动自动推断。 |
| `default-schema` | 未指定 | 表未指定 schema 时使用。`DatabaseSchemaStrategy` Bean 优先。 |
| `default-enum-strategy` | `NAME` | 枚举按名称 `NAME` 或序号 `ORDINAL` 映射，显式映射优先。 |
| `is-foreign-key-enabled-by-default` | `true` | 方言和映射允许时，默认按物理外键处理。 |
| `default-reference-fetch-type` | `SELECT` | 单值关联的默认加载方式。可选 `SELECT`、`JOIN_IF_NO_CACHE`、`JOIN_ALWAYS`，这里不能用 `AUTO`。 |
| `default-batch-size` | `128` | 每批加载的引用键数，也是 `stream()` 的默认批大小。至少为 1。 |
| `default-list-batch-size` | `16` | 加载集合关联时每批的父对象键数，至少为 1。 |
| `max-join-fetch-depth` | `3` | 关联 JOIN 抓取的最大深度，0 表示禁用。 |
| `in-list-padding-enabled` | `false` | 重复末尾参数，减少不同长度的 `IN` 列表产生的 SQL 模板数量。 |
| `expanded-in-list-padding-enabled` | `false` | 方言不支持元组 `IN` 时，对展开后的条件进行填充。 |
| `offset-optimizing-threshold` | `2147483647` | 达到此偏移量时，符合条件的查询可先分页取 ID。必须非负。 |
| `reverse-sort-optimization-enabled` | `false` | 接近末页时允许反向查询，再恢复原排序。 |
| `mutation-transaction-required` | `false` | 要求写操作在活动事务中执行。两个示例均显式开启。 |
| `constraint-violation-translatable` | `true` | 将支持的约束冲突转换为具体的保存异常。 |
| `id-only-target-checking-level` | `NONE` | 检查只指定 ID 的关联目标。`NONE` 跳过，`FAKE` 只检查没有物理外键的引用，`ALL` 全部检查。 |
| `default-dissociation-action-checkable` | `true` | 未指定解除关联动作时，检查被移除的子对象。 |
| `target-transferable` | `false` | 默认允许把子对象转移到另一个父对象。 |
| `dissociation-logical-delete-enabled` | `false` | 映射支持逻辑删除时，允许对解除关联的子对象执行逻辑删除。 |
| `max-command-join-count` | `2` | 解除关联命令的最大 JOIN 深度，取值为 0 到 8。 |
| `show-sql` | `false` | 记录执行的 SQL。日志可能包含敏感参数值。 |
| `pretty-sql` | `false` | 将 SQL 格式化为多行。 |
| `inline-sql-variables` | `false` | 把绑定值嵌入格式化 SQL，需开启 `pretty-sql`。 |
| `executor-context-prefixes` | 未指定 | 记录 SQL 调用位置时匹配的应用包名或类名前缀列表。 |
| `transaction-cache.enabled` | `false` | 启用事务缓存失效日志和框架托管的投递。 |
| `transaction-cache.batch-size` | `32` | 每批投递的已提交记录上限。启用时至少为 1。 |
| `transaction-cache.flush-interval` | `1s` | 两次投递或重试之间的间隔。启用时至少为 `1ms`。 |

启用事务缓存前，请提供能创建缓存的 `ReactiveCacheFactory` 或 `ReactiveCacheInvalidator`。Spring 托管的失效日志还需要与客户端共用 `ConnectionFactory` 的 `R2dbcTransactionManager`。详见[事务与缓存](docs/transaction.md#cache-consistency)。

### 仅 Quarkus

| 配置项 | 默认值 | 用途与限制 |
| --- | --- | --- |
| `active` | `true` | 连接池可用时，是否启用该数据源的客户端。 |

### 仅 Spring Boot

以下四项目前只有 Spring Boot 提供 YAML 配置。Quarkus 可以通过 CDI 提供的 `Consumer<ReactiveJSqlClient.Builder>` 调用对应 setter。

| 配置项 | 默认值 | 用途与限制 |
| --- | --- | --- |
| `zone-id` | 未指定 | 日期时间转换时使用的时区。`ZoneId` Bean 优先，未配置时使用 JVM 默认时区。 |
| `default-type-change-allowed` | `false` | 单表继承时，允许保存操作替换同一 ID 对应的具体子类型。 |
| `default-save-returning-enabled` | `true` | 在支持的保存投影中优先使用 `RETURNING`。关闭后仍会获取生成的 ID。 |
| `default-save-result-reads-all-properties` | `false` | 回读保存时显式 Fetcher 请求的全部属性，包括调用者已经赋值的属性。 |

## 许可证

[Apache License 2.0](LICENSE) · [Jimmer 版权声明](NOTICE)
