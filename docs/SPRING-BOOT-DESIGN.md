# Spring Boot 与 WebFlux 接入设计

[任务清单](SPRING-BOOT-TASKS.md) · [项目设计约束](QUARKUS-DESIGN.md#设计约束--优先复用-jimmer-的类与接口) · [Quarkus 接入](QUARKUS-DESIGN.md#quarkus-接入)

## 首要约束 · 最大限度复用已有基础设施

每项 Spring 任务先从 [Quarkus 扩展](../quarkus-jimmer-reactive/runtime/src/main/java/io/github/flynndi/jimmer/reactive/quarkus)、[Vert.x 适配器](../jimmer-reactive-vertx/src/main/java/io/github/flynndi/jimmer/reactive/vertx) 追到 [SQL 核心](../jimmer-reactive-sql/src/main/java/io/github/flynndi/jimmer/reactive) 和上游 Jimmer。优先直接调用已验证的接口和实现，沿用用户熟悉的 DSL、命令、配置语义和测试模型。查询计划、对象映射、保存、连接借还、取消、缓存和异常规则各自保留一份实现。

- 现有实现中与框架无关的部分如有第二个调用方，优先提取到现有共享模块，保留原调用方的行为测试。避免复制代码或为尚未出现的需求新建抽象。
- Spring 只适配确有差异的部分，例如 R2DBC 的绑定与行生命周期、Reactor 订阅上下文、Spring 的事务和 Bean 装配。保持 SQL 核心无框架依赖，Spring 运行时不引入 Quarkus、Vert.x 或 Mutiny。
- **无法复用或发现更合适的设计时，先提出差异与方案。** 指出核对过的类和方法、原契约在哪里不适用、替代方案的收益和代价、对已有调用方的影响及验证用例。涉及公共契约或核心行为变化时单独评审。

## 当前进度

**SP 至 SX 的 Spring 集成已实现。** Spring 应用可以注入 [ReactorJSqlClient](../jimmer-reactive-spring-boot/jimmer-reactive-spring-boot-starter/src/main/java/io/github/flynndi/jimmer/reactive/spring/ReactorJSqlClient.java)。Java 侧支持查询、分页、实体与关联操作、条件写入和 `RETURNING`。单结果方法返回 `Mono`，Java 和 Kotlin 流式查询返回 `Flux`，订阅时参加当前 Spring 事务。见[预建查询与命令](#预建查询与命令)和[独立消费验证](#独立消费验证)。

**配置范围**　SC 已接入[方言、Builder 选项与 Java 扩展点](#jimmer-配置)。RK 已接入 [ReactorKSqlClient](#kotlin-客户端与协程) 和 Kotlin 扩展点。SX 接入了[事件、启动校验和事务缓存](#事件与启动顺序)，并提供[两个独立 WebFlux 应用](#webflux-应用与消费验证)。

## 模块和命名

沿用上游 `jimmer-spring-boot-starter` 的组织方式，按 [Spring Boot 第三方扩展命名约定](https://docs.spring.io/spring-boot/reference/features/developing-auto-configuration.html) 提供一个 starter。当前只有一套 Spring R2DBC 集成，依赖聚合、自动配置和业务入口归同一模块。R2DBC 适配器保留独立模块，方便非 Spring 应用复用。WebFlux、定时任务和消息消费者都可以使用相同的客户端。

[jimmer-reactive-spring-boot](../jimmer-reactive-spring-boot/build.gradle.kts) 是 Spring 集成的父项目。三个子项目的 Gradle 路径均以 `:jimmer-reactive-spring-boot:` 开头。目录调整后，应用仍使用 `io.github.flynndi:jimmer-reactive-spring-boot-starter` 坐标。见[格式化与发布](QUARKUS-DESIGN.md#格式化与发布)。

- [jimmer-reactive-spring-boot-starter](../jimmer-reactive-spring-boot/jimmer-reactive-spring-boot-starter) 提供客户端和自动配置，保留离线测试、六库驱动隔离、Jackson 2 和 Jackson 3 独立启动测试。[测试夹具](../jimmer-reactive-spring-boot/jimmer-reactive-spring-boot-starter/src/testFixtures/java/io/github/flynndi/jimmer/reactive/spring) 由两个应用共用，发布时排除。
- [integration-tests-java](../jimmer-reactive-spring-boot/integration-tests-java) 使用 APT 生成模型。[PostgreSQL 测试](../jimmer-reactive-spring-boot/integration-tests-java/src/test/java/io/github/flynndi/jimmer/reactive/spring/postgres) 按客户端、配置、扩展点、事件、缓存、事务和 HTTP 控制器分包。
- [integration-tests-kotlin](../jimmer-reactive-spring-boot/integration-tests-kotlin) 使用 KSP 生成模型。Kotlin DSL、过滤器、协程事务和六库回滚测试都在该应用的 [src/test](../jimmer-reactive-spring-boot/integration-tests-kotlin/src/test/kotlin/io/github/flynndi/jimmer/reactive/spring) 下。Java 应用保持独立的类路径，无需 Kotlin SQL。

两个应用都在 `src/main` 提供[可直接运行的 WebFlux 示例](#webflux-应用与消费验证)。父项目将启动应用的驱动与各数据库测试的驱动分开，只有 `-Pnative` 构建才共用 Java 应用中的 [Native 资源](../jimmer-reactive-spring-boot/integration-tests-java/src/native/resources)。

| 模块 | 生产依赖 | 职责 |
| --- | --- | --- |
| [jimmer-reactive-r2dbc](../jimmer-reactive-r2dbc/build.gradle.kts) | `jimmer-reactive-sql`、R2DBC SPI、Reactor Core | 适配六种数据库的参数绑定与结果读取。取键、批量、保存点及异常诊断按[逐库验收](DATABASE-TASKS.md#逐库验收)区分。由应用引入具体驱动。无 Spring 依赖 |
| [jimmer-reactive-spring-boot-starter](../jimmer-reactive-spring-boot/jimmer-reactive-spring-boot-starter/build.gradle.kts) | `jimmer-reactive-r2dbc`、Reactor Core、`spring-boot-starter-r2dbc`，按 Boot BOM 对齐 | 提供 `ReactorJSqlClient` 和 `ReactorKSqlClient`，共用事务桥接和配置绑定。Kotlin SQL 模块只作为编译依赖 |

沿用 `io.github.flynndi`、JDK 21 和普通库 JAR。驱动包为 `io.github.flynndi.jimmer.reactive.r2dbc`，公开 Spring API 放在 `io.github.flynndi.jimmer.reactive.spring`，内部按 `autoconfigure`、`transaction` 等职责分包。模块名不进入 Java 类型名。`Reactor` 加完整的 `JSqlClient` 或 `KSqlClient`，与 Quarkus 的 `MutinyJSqlClient`、`MutinyKSqlClient` 一致。

版本见[版本目录](../gradle/libs.versions.toml)和 [Boot 依赖清单](https://docs.spring.io/spring-boot/4.2/appendix/dependency-versions/coordinates.html)。本轮以 Boot 4.2.0、Spring Framework 7.1.0、Reactor 3.9.0、R2DBC SPI 1.0.0.RELEASE、PostgreSQL 驱动 1.1.3.RELEASE 为验证基线。独立驱动模块直接声明 SPI 和 Reactor 版本，避免向非 Spring 消费端引入 Boot 平台。暂未验证其他 Boot 版本。

应用自行选择 R2DBC 驱动（如 `org.postgresql:r2dbc-postgresql` 或 `io.asyncer:r2dbc-mysql`）。需要连接池时另加 `io.r2dbc:r2dbc-pool`，需要 HTTP 服务时另加 `spring-boot-starter-webflux`。不要求 Spring Data 仓库。官方 `jimmer-spring-boot-starter` 中的配置、Bean 优先级和定制流程可作为上游对照，其 JDBC 客户端和连接管理不进入依赖树。Java 默认路径不引入 Kotlin SQL DSL。Kotlin 模式由应用追加 `jimmer-reactive-sql-kotlin`，沿用它对官方 Kotlin DSL 和 `jimmer-sql` 排除规则的处理。

## 与 Quarkus 对照

| 能力 | 现有 Quarkus | Spring 目标 |
| --- | --- | --- |
| 数据源 | Quarkus 管理的 Vert.x Pool | 直接注入 Boot 或用户提供的 `ConnectionFactory`，Jimmer 不创建池 |
| 单连接 | `VertxReactiveConnection` | R2DBC `Connection` 适配同一 [ReactiveConnection](../jimmer-reactive-sql/src/main/java/io/github/flynndi/jimmer/reactive/ReactiveConnection.java) |
| 业务 API | `MutinyJSqlClient`、`MutinyKSqlClient` 返回 `Uni`，流式查询返回 `Multi` | `ReactorJSqlClient`、`ReactorKSqlClient` 返回 `Mono`，流式查询返回 `Flux` |
| 事务 | `JimmerTransactionalPool`，Vert.x duplicated context 与 Quarkus 拦截器 | Spring `R2dbcTransactionManager`，响应式 `@Transactional` 或 `TransactionalOperator`，按订阅获取 Reactor Context |
| 装配 | Processor、合成 Bean、`SqlClientBeans` | `@AutoConfiguration`、`AutoConfiguration.imports`、`@ConfigurationProperties`，使用 Spring 的候选 Bean 选择和自动配置退让规则 |
| 扩展点 | CDI 策略、Provider、事件、事务缓存和校验 | Spring 容器提供对应策略，复用核心事件类型和缓存操作，单独适配生命周期与 AOT |

### 现有验证

合并后用独立 Gradle 项目通过 `--include-build` 引用本地 starter，未声明其他依赖。消费端成功编译 `ReactiveJSqlClient.newBuilder()`、`ConnectionFactory`、`Mono`、`DatabaseClient` 和 `TransactionalOperator` 的调用。合并前后的 39 个外部运行时依赖及版本一致。[SX10](#webflux-应用与消费验证) 另从临时 Maven 仓库验证了 Gradle 和 Maven 消费。

[Spring 测试命令](SPRING-BOOT-TASKS.md#运行本轮测试)按是否需要数据库服务划分。`test` 运行离线测试。Java starter 在[默认类路径](../jimmer-reactive-spring-boot/jimmer-reactive-spring-boot-starter/src/test/java/io/github/flynndi/jimmer/reactive/spring/autoconfigure/JimmerReactiveAutoConfigurationTest.java)验证缺少 PostgreSQL 驱动时的自动配置。默认测试中的逻辑删除值与事务缓存会使用 Jackson。[Jackson2StartupTest](../jimmer-reactive-spring-boot/jimmer-reactive-spring-boot-starter/src/test/java/io/github/flynndi/jimmer/reactive/spring/jackson2/Jackson2StartupTest.java) 和 [Jackson3StartupTest](../jimmer-reactive-spring-boot/jimmer-reactive-spring-boot-starter/src/test/java/io/github/flynndi/jimmer/reactive/spring/jackson3/Jackson3StartupTest.java) 分别只引入一代 Databind，核对应用 Mapper 的属性命名与 `@Serialized` 往返转换。

[R2dbcStarterTest](../jimmer-reactive-spring-boot/jimmer-reactive-spring-boot-starter/src/test/java/io/github/flynndi/jimmer/reactive/spring/postgresdriver/R2dbcStarterTest.java) 通过 `postgresDriverTest` 加载 PG 驱动，验证缺少两代 Jackson Databind 时 Boot 仍能创建连接工厂，无需连接数据库。H2 和 MySQL 套件同时验证无 Databind 和无 PG 驱动的场景。[PostgresStarterTest](../jimmer-reactive-spring-boot/jimmer-reactive-spring-boot-starter/src/test/java/io/github/flynndi/jimmer/reactive/spring/postgres/PostgresStarterTest.java) 通过 `postgresTest` 在真库核对事务 ID、NULL 绑定和事务缓存。ST 的 [混合事务测试](../jimmer-reactive-spring-boot/integration-tests-java/src/test/java/io/github/flynndi/jimmer/reactive/spring/postgres/transaction/SpringTransactionTest.java) 使用自动配置的 Jimmer 客户端。这些用例都无需启动 HTTP 服务。

| 试验 | PostgreSQL 17.12 或应用上下文中的实际观测 | 对实现的约束 |
| --- | --- | --- |
| 只引入 starter 及测试驱动 | Boot 提供的 `DatabaseClient`、`R2dbcTransactionManager` 使用同一工厂，能创建核心 Builder。无 Spring JDBC、PG JDBC、WebFlux、Vert.x、Quarkus 或 Kotlin SQL 客户端 | 继续把服务器、驱动和可选 DSL 留给应用 |
| 在 `TransactionalOperator` 内以 `DatabaseClient` 取得 `txid_current()`，另经 `ConnectionFactoryUtils` 查询 | `Mono.fromCompletionStage(() -> work.toFuture())` 转出的查询得到不同事务 ID。改为 `work.contextWrite(subscriber).toFuture()` 后两者一致 | 保存订阅上下文，覆盖每个独立订阅点。只延迟创建 Stage 不能保证事务传播 |
| `select $1 is null` | `bindNull(0, Object.class)` 得到 SQLSTATE `42P18`，`bindNull(0, Long.class)` 与 `bind(0, Parameters.in(Long.class))` 均返回 true | SQL 不能推断参数类型时，必须在解包前保留类型。不能对所有 NULL 猜固定类型 |

### SP 阶段验证结果

**本阶段保留 SQL 核心接口。** 第一条查询和写入可以先在适配层使用现有接口。SP01–SP05 新增 12 个用例，以真实的 Jimmer 查询、命令、过滤器和缓存配合可控连接，分别观察 SQL、参数和资源的完成顺序。测试复用官方 APT 生成的 `SysUser` 和 `TreeNode`。保存用例采用自增主键的 `SysUser`。`TreeNode` 的序列主键不在当前自动生成 ID 的插入路径支持范围内，仅用于查询。上表中的 Spring 事务和 NULL 对照使用 PostgreSQL 17.12。RD 继续验证 Jimmer 到 R2DBC 的执行链，ST 负责 Spring 事务传播。

| 评审入口 | 观察到的行为 | 实现选择 |
| --- | --- | --- |
| [SP01 查询与 SP02 保存](../jimmer-reactive-spring-boot/jimmer-reactive-spring-boot-starter/src/test/java/io/github/flynndi/jimmer/reactive/spring/client/SubscriptionScopeTest.java) | 在 `withConnection` 里调用旧查询或旧命令的 `execute()`，仍借用原客户端的连接。每次用回调参数构建操作，两个订阅各自拿到对应连接返回的 ID。`limit(0)` 无借用。回调抛错后，泄漏的命令失效，调用方仍能使用原连接 | 只延迟调用 `execute` 无法更换连接管理器。RJ 复用原 AST 与命令选项，订阅时派生执行环境 |
| [SP03 过滤与对象缓存](../jimmer-reactive-spring-boot/jimmer-reactive-spring-boot-starter/src/test/java/io/github/flynndi/jimmer/reactive/spring/client/SubscriptionIsolationTest.java) | 两个订阅共享一个 Mono，使用相同父子 ID，按相反顺序完成根查询。两组根、子 SQL 分别保留各自的过滤值。普通按 ID 查询命中预置缓存，事务和显式连接绕过缓存并向可控连接发送查询 | 用 `filters` 从同一客户端按订阅派生视图，再构造查询。测试用两个预注册的不可变 Filter，尚未验证任意动态租户值。普通读取不能全部包进 `withConnection` |
| [SP04 SQL NULL](../jimmer-reactive-spring-boot/jimmer-reactive-spring-boot-starter/src/test/java/io/github/flynndi/jimmer/reactive/spring/transaction/ParameterBindingTest.java) | `ReactiveExecutor.DEFAULT` 会丢失 `DbNull` 的类型。自定义执行器在查询、更新、批次解包前转换为 `Parameters.in(type)`，三条路径都保留类型。事务缓存的 `recordKeys` 和 `replaceMarker` 直接传 Java null，绕过执行器 | RD03 已将实验执行器替换为生产实现，另用真实 PG 验证自定义执行器组合和缓存日志的可空列 |
| [SP05 取消与清理](../jimmer-reactive-spring-boot/jimmer-reactive-spring-boot-starter/src/test/java/io/github/flynndi/jimmer/reactive/spring/client/SubscriptionCancellationTest.java) | 等待借用时取消，晚到的连接仍会归还。COUNT 在途时取消，等待 COUNT 结束后释放，未发送数据查询。归还中取消不会打断归还。显式连接上，外层取消后回调内的 Stage 要等驱动结束才完成 | 对受管借用，观察释放回调返回的 Stage。对显式连接，观察回调内工作的完成。ST09 必须单独验证 Spring 回滚时点与驱动完成时点的先后关系 |

**核心接口的评审边界**　上游 JDBC 的查询和保存命令有 `execute(Connection)`。本项目的 [查询](../jimmer-reactive-sql/src/main/java/io/github/flynndi/jimmer/reactive/impl/ReactiveTypedRootQueryImpl.java) 和 [保存命令](../jimmer-reactive-sql/src/main/java/io/github/flynndi/jimmer/reactive/impl/ReactiveSimpleEntitySaveCommandImpl.java) 都固定使用创建时的执行环境。[QueryPlan](../jimmer-reactive-sql/src/main/java/org/babyfish/jimmer/sql/ast/impl/query/QueryPlan.java) 首次渲染还会应用过滤器并冻结 AST。对已创建的对象只替换连接，解决不了按订阅选择过滤条件的问题。

ST01 采纳了 SP03 的结论。`withConnection` 要求先有实际连接，且 `QueryExecution.canCache` 在显式绑定时会绕过缓存。为保留普通查询的缓存和 `limit(0)` 零借用，内部 [ReactiveJSqlClientImplementor](../jimmer-reactive-sql/src/main/java/org/babyfish/jimmer/sql/runtime/ReactiveJSqlClientImplementor.java) 增加 `withConnectionManager`。它复用 `filters` 和 `withConnection` 的派生构造器，保留元数据、Reader、缓存、过滤器、执行器和已有绑定的失效检查。SQL 模块不引入 Reactor 或 Spring。

### 独立消费验证

以下为各阶段独立消费验证的历史基线。

用临时 Gradle 应用通过 `--include-build` 引用 starter，额外声明官方 `jimmer-apt:0.12.6` 和 PostgreSQL R2DBC 驱动。只定义一个 `Book` 实体，未提供 `EntityManager` 和连接池。Boot 自动创建连接工厂，开启严格写入后，在 `TransactionalOperator` 内保存并通过 APT 生成的 `BookFetcher` 读回同一名称。RP03 在模型中增加 `@Serialized` 属性，确认类路径没有 Jackson 2/3 Databind、JDBC 驱动和 Vert.x。默认模型扫描、普通字段保存和查询均通过。实际读写序列化字段仍需提供可用的 JSON 编解码器。独立 R2DBC 消费端也验证了无 PG 驱动时的类加载和普通参数绑定。

RJ 在同一独立应用中使用 APT 生成的 `BookTable` 和 `BookFetcher`。先在事务外创建 `saveCommand` 和 `fetchOne`，再通过 `TransactionalOperator` 订阅，读到未提交的新书。提交后再次订阅同一个查询读到相同书名。消费端还检查了运行时没有 Quarkus、Mutiny 和 JUnit。

SC 在独立消费端的三种运行时类路径上用 PostgreSQL 验证。缺少 Databind 和 Kotlin SQL 时，混合大小写的 `language=JaVa` 仍能启动，普通字段读写成功。显式 `PostgresDialect` 类名解析为 `R2dbcPostgresDialect`，`default-list-batch-size=7` 传到实际客户端。只引入 Jackson 2 或只引入 Jackson 3 时，分别注册对应的 Mapper 并通过 APT 生成的 Fetcher 读回 `@Serialized` 的 JSONB 字段。

RK 的 [Kotlin 应用测试](../jimmer-reactive-spring-boot/integration-tests-kotlin/build.gradle.kts)读取[官方 KSP 生成的模型](../jimmer-reactive-sql-kotlin/src/testFixtures/dto/Book.dto)。仓库编译器和 Spring Boot 4.2.0 BOM 均使用 Kotlin 2.4.21。starter 和 Kotlin 消费端沿用 Boot 的依赖管理，编译时保留 Kotlin 元数据检查。Kotlin 适配模块通过 `kspTestFixtures` 加载 DTO 目录，单独修改 `.dto` 文件也能重新生成模型。

另用 Kotlin 2.4.21 编译临时 Gradle 应用，直接消费上述 KSP 模型和 starter。Boot 自动创建连接工厂和事务管理器，在严格写入模式下通过 `TransactionalOperator` 保存 `BookInput`、读回书名并验证可空单列投影。类路径未引入 `kotlinx-coroutines-reactor`、上游 `jimmer-sql`、PG JDBC、Spring JDBC、Vert.x 或 Mutiny。SX08 另在 [Kotlin 应用](../jimmer-reactive-spring-boot/integration-tests-kotlin) 内运行 KSP 并验证挂起事务。

## 业务 API 与空值

Java 和 Kotlin 示例均使用 starter 注入的客户端。`@Transactional` 来自 Spring，事务方法由 Spring 代理调用。

```java
// sql 由 Spring 注入，类型为 ReactorJSqlClient
@Transactional
public Mono<Book> saveAndRead(Book book) {
    return sql.save(book)
            .flatMap(result -> sql.findOneById(Book.class, result.getModifiedEntity().id()));
}

public Mono<List<String>> names(long id) {
    var book = BookTable.$;
    return sql.createQuery(book)
            .where(book.id().eq(id))
            .select(book.name())
            .execute();
}
```

```kotlin
class BookQueries(private val sql: ReactorKSqlClient) {
    fun names(id: Long): Mono<List<String>> =
        sql.executeQuery(Book::class) {
            where(table.id eq id)
            select(table.name)
        }
}
```

- 查询构造沿用 `MutableQuery`、`Table`、`Predicate`、`Fetcher`、`View` 和子查询。终结方法才订阅执行。每次订阅独立运行，重复订阅写操作会再次写入。禁止隐式 `cache()`、内部提前订阅和默认重试写入。
- `execute()` 返回 `Mono<List<R>>`。零行发出空列表，列表中保留 SQL NULL。`Page`、`Slice`、保存与删除结果直接包入 `Mono`。现有 [ReactiveResultSet](../jimmer-reactive-sql/src/main/java/io/github/flynndi/jimmer/reactive/ReactiveResultSet.java) 在列表查询中物化结果。
- Java 和 Kotlin 根查询都提供 `stream()` 和指定批大小的重载，返回 `Flux`。两者复用 `SpringConnectionManager.forFactory`，在每次订阅时绑定执行环境，首次正需求才由 Jimmer 借连接。消费期间须保持同一个 Spring 事务有效。六种数据库均支持单条只读 SQL。驱动可能忽略批大小或在取消后继续读取响应。需要追加查询的关联和临时字段仅在 Oracle 普通列上开放，Oracle 流式结果拒绝 BLOB、CLOB 和 NCLOB。各库范围见[流式查询使用指南](BACKPRESSURE.md)，框架实测见[Java 查询入口](BACKPRESSURE-TASKS.md#bj-验收记录)与[Spring 事务和断连验收](BACKPRESSURE-TASKS.md#bs-验收记录)。
- 先由 [SingleResultMode](../jimmer-reactive-sql/src/main/java/org/babyfish/jimmer/sql/ast/impl/query/SingleResultMode.java) 判断行数，再将结果转为 [Mono](https://projectreactor.io/docs/core/release/api/reactor/core/publisher/Mono.html)。`findById` 未命中返回空完成，`findOneById` 和 `fetchOne` 缺行报 `EmptyResultException`。要求唯一时多行报 `TooManyResultsException`。单行标量的 SQL NULL 转为空完成，`fetchOneOrNull` 无法区分缺行和一行 NULL。需要区分时用列表或投影。`Mono<Void>` 后续步骤用 `then`。
- [ReactorApiParityTest](../jimmer-reactive-spring-boot/integration-tests-java/src/test/java/io/github/flynndi/jimmer/reactive/spring/client/ReactorApiParityTest.java) 和 [MutinyApiParityTest](../quarkus-jimmer-reactive/integration-tests-java/src/test/java/io/github/flynndi/jimmer/reactive/quarkus/it/mutiny/MutinyApiParityTest.java) 共用 [ReactiveApiParity](../jimmer-reactive-sql/src/testFixtures/java/io/github/flynndi/jimmer/reactive/testing/ReactiveApiParity.java)。逐一对照核心 17 组业务类型的继承泛型、重载、链式返回值和回调。反射只用于测试。
- `sql.execute(client -> ...)` 用于已有的 `CompletionStage` 代码。每次订阅都调用一次回调，回调应使用传入的客户端构造操作，返回的 Stage 由外层转换成 `Mono`。普通业务链直接使用 `ReactorJSqlClient`。

### Kotlin 客户端与协程

引入 `jimmer-reactive-spring-boot-starter` 和 `jimmer-reactive-sql-kotlin`，设置 `jimmer.reactive.language=kotlin`，即可注入 [ReactorKSqlClient](../jimmer-reactive-spring-boot/jimmer-reactive-spring-boot-starter/src/main/kotlin/io/github/flynndi/jimmer/reactive/spring/ReactorKSqlClient.kt)。它持有同一个 `ReactorJSqlClient`，沿用 Spring 选择的连接工厂、事务和已有的 SQL 配置。仅用 `Mono` 时无需协程桥接。

**查询与作用域**　[查询终结方法](../jimmer-reactive-spring-boot/jimmer-reactive-spring-boot-starter/src/main/kotlin/io/github/flynndi/jimmer/reactive/spring/ReactorKConfigurableRootQuery.kt) 通过 `ReactorJSqlClient.execute` 在每次订阅时调用 [createKQuery](../jimmer-reactive-sql-kotlin/src/main/kotlin/io/github/flynndi/jimmer/reactive/kt/runtime/KotlinQueries.kt)。同一查询可在事务内读到未提交的数据，回滚后再次订阅会重建查询。`union` 两侧在同一作用域构造。可空列列表保留 `List<String?>`，单行查询的元素类型为 `R & Any`，SQL NULL 对应空完成。`executeKUpdate`、`executeKDelete` 和 `withConnection` 复用已有执行路径，显式连接回调结束后派生对象失效。

**Specification 边界**　[查询测试](../jimmer-reactive-spring-boot/integration-tests-kotlin/src/test/kotlin/io/github/flynndi/jimmer/reactive/spring/postgres/client/ReactorKQueryTest.kt) 在内部语句上实际执行 KSP 生成的 `BookSpecification`、`KSpecificationArgs.subQueries` 和关联谓词。公开查询 DSL 继续遵守 [A10](QUARKUS-TASKS.md#a--查询-api-与类型隔离)，`where` 接受谓词。任意 `KSpecification.applyTo` 可通过 `applier.query` 访问内部语句，因此保留[直接传入 Specification 的编译反例](../jimmer-reactive-sql-kotlin/src/test/kotlin/io/github/flynndi/jimmer/reactive/kt/KotlinQueryCompilationTest.kt)。

**写入**　[实体操作](../jimmer-reactive-spring-boot/jimmer-reactive-spring-boot-starter/src/main/kotlin/io/github/flynndi/jimmer/reactive/spring/ReactorKEntities.kt) 复用 [KotlinSaves](../jimmer-reactive-sql-kotlin/src/main/kotlin/io/github/flynndi/jimmer/reactive/kt/runtime/KotlinSaves.kt) 和官方的 `KSimpleSaveResult`、`KBatchSaveResult`、`KDeleteResult`。普通 `save(entity)` 沿用命令默认值，显式模式快捷方法默认 `MERGE`，显式模式命令默认 `REPLACE`。批量输入在组装时保存列表快照，每次订阅再转换 Input 并应用命令配置。`deleteById` 和 `deleteByIds` 要求调用方先授权 ID。上游 `KDeleteCommandDslImpl` 持有同步 `DeleteCommand`，因此 [ReactiveKDeleteCommandDsl](../jimmer-reactive-sql-kotlin/src/main/kotlin/io/github/flynndi/jimmer/reactive/kt/ReactiveKDeleteCommandDsl.kt) 只公开响应式命令支持的模式、解除关联和事务要求。

**可选协程**　应用添加 `kotlinx-coroutines-reactor`，使用 [Spring 协程支持](https://docs.spring.io/spring-framework/reference/languages/kotlin/coroutines.html) 和 Reactor 的 `awaitSingle`、`awaitSingleOrNull`。以下示例使用可被 Spring 代理的服务类，`BookInput` 来自 KSP。

```kotlin
@Service
open class BookService(private val sql: ReactorKSqlClient) {
    @Transactional
    open suspend fun add(input: BookInput): Book {
        val saved = sql.save(input, SaveMode.INSERT_ONLY).awaitSingle()
        return sql.findOneById(Book::class, saved.modifiedEntity.id).awaitSingle()
    }
}
```

[协程事务测试](../jimmer-reactive-spring-boot/integration-tests-kotlin/src/test/kotlin/io/github/flynndi/jimmer/reactive/spring/postgres/transaction/ReactorKCoroutineTest.kt) 覆盖挂起后读取、提交、异常回滚，以及 `@Transactional suspend` 和 `TransactionalOperator.executeAndAwait` 两种取消路径。两者都在 INSERT 返回主键后取消，等待 Spring 确认 `STATUS_ROLLED_BACK`，再用新连接验证查不到该行。

## 执行与事务

### 预建查询与命令

与 [MutinyJSqlClient](../quarkus-jimmer-reactive/runtime/src/main/java/io/github/flynndi/jimmer/reactive/quarkus/MutinyJSqlClient.java) 保持相同的 Java 调用形式。单结果操作分别返回 `Uni` 和 `Mono`，流式查询分别返回 `Multi` 和 `Flux`。链式方法返回各自的业务类型。共用 `MutableQuery`、`Filterable`、原生子查询、派生表和所有核心命令。Spring 运行时不依赖 Quarkus。

1. **组装**　`whereIf`、`reselect` 和命令选项交给现有实现。保留子查询与父查询的绑定关系。批量保存和删除沿用核心命令的输入快照，按 ID 查询也保留可重复读取的输入。组装时不借连接。
2. **订阅**　[ReactiveStatements](../jimmer-reactive-sql/src/main/java/io/github/flynndi/jimmer/reactive/impl/ReactiveStatements.java) 是 SQL 模块的内部适配入口。它用原操作的客户端和本次 `SpringConnectionManager` 派生 `QueryExecution`，保留执行器、过滤器、缓存、翻译器和显式连接失效检查。可变写入把本次执行环境传入已有执行方法，`RETURNING` 和中间表删除保留原命令及其执行函数。公共 `Reactive*` 接口保持原样。
3. **验证**　[同一查询并发订阅](../jimmer-reactive-spring-boot/integration-tests-java/src/test/java/io/github/flynndi/jimmer/reactive/spring/postgres/client/ReactorQueryTest.java) 分别与 `DatabaseClient` 对照事务 ID 和后端进程。第一次渲染递归 CTE 后，再次执行曾把自连接加入起始分支，触发 PostgreSQL `42P19`。[导出列分析](../jimmer-reactive-sql/src/main/java/org/babyfish/jimmer/sql/ast/impl/query/BaseQueryExportAnalysis.java) 现在与 `BaseQueryExportsCollector` 一样使用递归 CTE 自身解析导出列。[回归测试](../jimmer-reactive-spring-boot/integration-tests-java/src/test/java/io/github/flynndi/jimmer/reactive/spring/postgres/client/ReactorSetTest.java) 在第二次订阅前增加子节点并验证深度。

**租户条件的作用域**　预建查询第一次渲染时会冻结全局过滤条件。只在同一组过滤条件下复用它。若租户随订阅者变化，在 `deferContextual` 内从预注册的不可变过滤器中选取当前租户，再建查询。直接修改已使用的 Filter 的内部值不会刷新已冻结的条件。[交错订阅测试](../jimmer-reactive-spring-boot/jimmer-reactive-spring-boot-starter/src/test/java/io/github/flynndi/jimmer/reactive/spring/client/SubscriptionIsolationTest.java) 覆盖相同 ID、不同租户的根查询与子集合。

```java
Mono<List<String>> names = Mono.deferContextual(context -> {
    TenantFilter tenant = context.get(TenantFilter.class);
    var scoped = sql.filters(config -> config.enable(tenant));
    var book = BookTable.$;
    return scoped.createQuery(book).select(book.name()).execute();
});
```

### 订阅时选择执行作用域

1. 终结方法以 `Mono.deferContextual` 在每次订阅取得 `ContextView`。将它显式传给这一轮执行。任何独立的 R2DBC `toFuture()` 都会创建订阅，获取、执行、清理三条路径都要验证上下文可见性。禁止把订阅上下文存在单例、共享可变字段或 `ThreadLocal` 中。
2. 预建的 Java 查询和命令按[上述规则](#预建查询与命令)执行。`union` 两侧须属于同一客户端及连接作用域。嵌套子查询、Fetcher、分页计数与数据读取沿用当前操作的执行环境。
3. Kotlin 查询和命令按订阅构建。动态选择过滤器时，在 `Mono.deferContextual` 中从原客户端派生 `filters { … }` 视图，选择只影响当前订阅。
4. 普通非事务查询保留共享缓存，事务和显式绑定连接绕过共享缓存。`limit(0)`、参数校验失败不得提前借连接。驱动层将 `contextWrite` 放在行映射或更新计数的末端、`toFuture()` 之前，确保 `Statement.execute` 和每个 `Result` 的订阅都能看到上下文。R2DBC 的上下文 API 使用 `ContextView`，因此该模块将原有 Reactor Core 依赖改为 `api`。
5. Spring 首版注入 Reactor 入口。仅凭原始 `CompletionStage` 无法恢复订阅者上下文，不将裸 `ReactiveJSqlClient` 或 `ReactiveKSqlClient` 注册为可透明参与 Spring 事务的入口。显式 `withConnection` 的连接仍归调用方，回调结束后所有派生操作失效。

### 连接所有权

[SpringConnectionManager](../jimmer-reactive-spring-boot/jimmer-reactive-spring-boot-starter/src/main/java/io/github/flynndi/jimmer/reactive/spring/transaction/SpringConnectionManager.java) 与 Quarkus 的 [JimmerTransactionalPool](../quarkus-jimmer-reactive/runtime/src/main/java/io/github/flynndi/jimmer/reactive/quarkus/runtime/JimmerTransactionalPool.java) 都交由框架决定当前事务使用哪条连接。前者在订阅时捕获 Reactor Context，后者使用 Vert.x duplicated context。Spring 只使用注入的一个工厂。

- **借还**　复用 Spring 的 [DatabaseClient.inConnection](https://docs.spring.io/spring-framework/reference/data-access/r2dbc.html)。Spring 7.1 的 `DefaultDatabaseClient` 通过 `ConnectionFactoryUtils.getConnection` 取连接，并保留同步管理中的资源，未加入同步时自行关闭。若在每条语句后手动调用 `releaseConnection`，当引用计数降到零时，`ConnectionHolder.released()` 会清掉当前连接。Jimmer 不再额外释放、提交或回滚。单独配置的从库管理器会绕过此订阅作用域，创建 Reactor 客户端时明确拒绝。
- **严格写入**　[事务上下文](https://docs.spring.io/spring-framework/docs/current/javadoc-api/org/springframework/transaction/reactive/TransactionSynchronizationManager.html) 需要存在实际事务。`TransactionProbe` 只调用 Spring 的 `doGetTransaction` 和 `isExistingTransaction` 读取当前工厂绑定的事务标志，不注册为 Bean，也不执行事务操作。还要核对连接身份和驱动的自动提交状态。其他工厂的事务、仅同步清理、单独手动关闭自动提交都不满足条件。最终沿用核心 `StatementExecution.checkTransaction`。
- **连接身份**　接受 holder 持有的连接或直接包住它的 Spring 代理。PG 驱动 1.1.3 的 `PostgresqlConnection.unwrap()` 返回 null，递归解包两条连接再比较会把两个 null 当成相同身份。[显式连接测试](../jimmer-reactive-spring-boot/integration-tests-java/src/test/java/io/github/flynndi/jimmer/reactive/spring/postgres/transaction/StrictMutationTest.java) 验证同一工厂的另一条手动事务连接也会被拒绝。
- **取消**　沿用 [ReactiveConnectionManager](../jimmer-reactive-sql/src/main/java/io/github/flynndi/jimmer/reactive/ReactiveConnectionManager.java) 的取消隔离。调用方可以立即取消，正在执行的驱动操作仍会完成。`PendingOperation.beforeCompletion` 等待内部执行及清理结束，再由 [Spring 回滚](https://docs.spring.io/spring-framework/reference/data-access/transaction/programmatic.html)。[单连接池真库测试](../jimmer-reactive-spring-boot/integration-tests-java/src/test/java/io/github/flynndi/jimmer/reactive/spring/postgres/transaction/SpringTransactionTest.java) 复用 Quarkus 的表锁和序列方案，验证只执行一次写入，回滚后同一后端连接可复用。嵌套保存点的取消时序待单独验证。
- **显式回调**　参照 `MutinyJSqlClient.withConnection`，保留核心回调的连接归属和失效规则。取消时同时取消用户返回的 Mono。显式 R2DBC 连接会在内部操作的订阅点重新核对身份。其他实现可以读取，Spring 无法确认其事务归属，统一视为未参加事务。客户端和命令级的严格写入都由核心在 SQL 前拒绝。

### 流式查询的事务边界

Spring 的响应式事务管理器支持从代理方法直接返回 `Flux`。WebFlux 可以将其作为 NDJSON 逐行写出。下面的示例使用 PostgreSQL，调用方订阅时进入事务。

```java
@Transactional
public Flux<Book> books() {
    var book = BookTable.$;
    return sql.createQuery(book).orderBy(book.id()).select(book).stream(64);
}
```

Kotlin 用户可以从 Spring 代理的事务方法返回 `Flux`。流式方法无需 `suspend`。此例由 Spring 管理事务，调用方应在事务代理外订阅。

```kotlin
@Transactional
fun bookNames(): Flux<String> =
    sql.createQuery(Book::class) {
        orderBy(table.id)
        select(table.name)
    }.stream(64)
```

Java 的预建查询与 Kotlin DSL 共用 `ReactorJSqlClient.streamWith`。Kotlin 在每次订阅时用当前事务绑定的客户端重建查询。同一条 `Flux` 可以交给不同事务订阅，各自能读到本事务未提交的修改。Tuple 的列可以为 `null`，根元素为 `null` 时查询失败。见[Kotlin 流式验收](BACKPRESSURE-TASKS.md#bk-验收记录)。

对于需要追加查询的 Fetcher 或 Resolver，Oracle 可以在同一个 Spring 事务里暂停根流、按批装配并续读。PostgreSQL R2DBC 会让下一条语句排队到根查询结束。为避免相互等待，当前连接不支持该投影时，订阅并请求数据后会收到 `UnsupportedOperationException`，根 SQL 不会发出。可改用能通过一条 SQL 完成的 JOIN 投影，或调用 `execute()`。见[同连接验收](BACKPRESSURE-TASKS.md#bf-验收记录)。

`fetchSize` 控制驱动的批量提示，不能保证驱动只拉取下游已请求的行数。PostgreSQL 的无参 SQL 可能预取额外消息，Oracle 普通列的取数与取消已通过[单连接池测试](../jimmer-reactive-spring-boot/jimmer-reactive-spring-boot-starter/src/test/java/io/github/flynndi/jimmer/reactive/spring/oracle/OracleStarterTest.java)。流式查询沿用 `DatabaseClient.inConnection`。行通过订阅者交付，连接回调等待驱动清理完成。同一事务的所有订阅共享一个 `PendingOperation`，仅统计在途工作。Resolver 每批通过绑定客户端查询时，已完成的操作不会逐批保留同步器。`beforeCompletion` 等待计数归零，Spring 再提交或回滚。等待消费者期间会占用连接。

事务的范围会影响提前停止时的写入结果。若需求就是三行，优先使用查询的 `limit(3)`。对更长的流，`tx.transactional(rows.take(3))` 正常完成并提交，`tx.transactional(rows).take(3)` 从外部取消事务流并回滚。客户端提前断开时也可能取消事务，已经发送的响应内容无法撤回。详见[事务测试](../jimmer-reactive-spring-boot/integration-tests-java/src/test/java/io/github/flynndi/jimmer/reactive/spring/postgres/transaction/SpringTransactionTest.java)与[真实 HTTP 断连测试](../jimmer-reactive-spring-boot/integration-tests-java/src/test/java/io/github/flynndi/jimmer/reactive/spring/postgres/controller/BookWebFluxTest.java)。

### R2DBC 驱动适配

RD01–RD06 沿用 Quarkus 已验证的 `ReactiveJSqlClient`、`ReactiveConnectionManager.of`、`ReactiveEntities`、保存命令、Reader 和事务缓存。新增的两个类分别适配驱动调用和有类型的 SQL NULL。共享改动仅将占位符渲染移入 SQL 模块，原有执行器和 ORM 行为保持不变。

**独立使用 PostgreSQL**　下例中的 `factory` 由应用提供。应用自行选择驱动和连接池。

```java
ReactiveJSqlClient client = ReactiveJSqlClient.newBuilder()
        .setDialect(new R2dbcPostgresDialect())
        .setConnectionManager(R2dbcReactiveConnection.manager(factory))
        .setExecutor(R2dbcReactiveExecutor.INSTANCE)
        .build();
```

[R2dbcReactiveConnection](../jimmer-reactive-r2dbc/src/main/java/io/github/flynndi/jimmer/reactive/r2dbc/R2dbcReactiveConnection.java) 的 `manager(factory)` 只关闭自己创建的连接。直接包装外部连接时，关闭与事务结束都由调用方负责。独立模式通过驱动的 `isAutoCommit()` 观察当前连接。Spring 启动时用同一工厂构建基础客户端，执行时通过 `withConnectionManager` 切换到订阅对应的 Spring 管理器。

[独立 R2DBC 配置](DATABASE-TASKS.md#独立-r2dbc-配置) 已验证 MySQL 驱动取键和实体回查。Spring 启动和订阅都从同一个工厂的元数据识别驱动，`withContext` 保留显式连接的驱动。[DS 验收](DATABASE-TASKS.md#ds-验收记录) 覆盖直连、连接池、缓存回源和事务内读取。[RM03](DATABASE-TASKS.md#mysql-验收记录) 已验证 MySQL 上的 Jimmer 写入和 `DatabaseClient` 读取，覆盖编程式与声明式事务的提交和回滚。

[R2dbcReactiveExecutor](../jimmer-reactive-r2dbc/src/main/java/io/github/flynndi/jimmer/reactive/r2dbc/R2dbcReactiveExecutor.java) 在默认执行器解包前保留 `DbNull` 的类型。需要拦截 SQL 时用 `new R2dbcReactiveExecutor(customExecutor)`，由自定义执行器继续委托 `ReactiveExecutor.DEFAULT`。单独使用默认执行器可能使 `$1 is null` 这类无法推断类型的表达式失败。

| 路径 | 复用和差异 |
| --- | --- |
| SQL | 沿用 Jimmer 方言和 [ParameterMarkers](../jimmer-reactive-sql/src/main/java/io/github/flynndi/jimmer/reactive/runtime/ParameterMarkers.java) 中的纯渲染逻辑。Vert.x 和 R2DBC 共用这一份实现。`variablePositions` 是片段末尾，`?::jsonb` 改为 `$1::jsonb`，保留字面量与运算符中的问号。R2DBC 位置索引从 0 开始，命名参数只绑定名称部分 |
| 参数 | [ReactiveExecutor](../jimmer-reactive-sql/src/main/java/io/github/flynndi/jimmer/reactive/ReactiveExecutor.java) 的默认路径会将 `DbLiteral.DbNull` 解成 Java null。SP04 已验证执行器可在 `select`、`update`、`selectBatch` 解包前保留类型。RD03 通过 [Statement](https://r2dbc.io/spec/1.0.0.RELEASE/api/io/r2dbc/spi/Statement.html) 绑定 `Parameters.in(type)`，普通值仍走默认解包。PG 缓存直接传入的 Java null 由目标列推断类型。其他驱动要求显式类型。属性级 `ScalarProvider` 见 RP01 |
| 结果 | [Row](https://r2dbc.io/spec/1.0.0.RELEASE/api/io/r2dbc/spi/Row.html) 仅在映射回调中可读。按索引顺序快照值，复制二进制内容，在回调内把 PG 的 JSON 和 JSONB 读成文本。`@Serialized` 的映射与绑定在 RP03 验证。保留重复列名和 SQL NULL。复用 `ReactiveResultSet`、`MemoryResultSet` 和 Jimmer Reader |
| 批次 | 每个 [Result](https://r2dbc.io/spec/1.0.0.RELEASE/api/io/r2dbc/spi/Result.html) 只消费一次。RD06 顺序消费单次执行产生的多份结果，更新数累加检查溢出，`RETURNING` 读行。RP04 逐组消费返回值，连零行结果也保留原位置。首次失败后停止后续提交 |
| 类型与错误 | 复用 `PostgresDialect`、`ScalarProvider` 和 `SaveErrors`。适配 [PostgreSQL 驱动的 Json](https://github.com/pgjdbc/r2dbc-postgresql)、时间、数组、UUID 和二进制类型。保留 SQLSTATE、表、约束名和 cause，先按核心规则恢复保存点并翻译冲突。避免丢失原始诊断或引入 JDBC 的 `PGobject` |

### PostgreSQL 类型与写入

RP 与 Vert.x 共用 [PostgresParameters](../jimmer-reactive-sql/src/main/java/io/github/flynndi/jimmer/reactive/runtime/PostgresParameters.java) 和 [PostgresJsonDialect](../jimmer-reactive-sql/src/main/java/io/github/flynndi/jimmer/reactive/runtime/PostgresJsonDialect.java)。前者从 `TypedList` 恢复驱动数组的元素类型，转换日期和时间。后者沿用 `PostgresDialect`，统一 JSONB 类型标记、`?::jsonb` 后缀和行读取。Vert.x 保留原生 JSON 对象和 `Tuple.JSON_NULL`。R2DBC 通过 [R2dbcPostgresDialect](../jimmer-reactive-r2dbc/src/main/java/io/github/flynndi/jimmer/reactive/r2dbc/R2dbcPostgresDialect.java) 在 ORM 内保留 JSON 文本，绑定时才包装为驱动的 `Json`。数据库 NULL 与 JSON 文本 `null`、`"null"` 保持可区分。

| 需要单独评审的行为 | 复用与适配 |
| --- | --- |
| 标量与时区 | `ByteArrayReader` 调用 `getBytes(int)`，原先即使驱动已复制二进制列，投影仍会失败。[MemoryResultSet](../jimmer-reactive-sql/src/main/java/io/github/flynndi/jimmer/reactive/impl/MemoryResultSet.java) 补齐原生 Reader 所需的按列读取。日期、时间和不带时区的本地时间直接按本地类型读取，避免夏令时跳跃。ORM 的 `java.util.Date` 和 `java.sql.Timestamp` 写入 `timestamp` 时按客户端时区转换，与读取使用同一时区。独立低层连接没有客户端配置，直接绑定旧类型时沿用 JVM 默认时区 |
| 数组与 IN | [ComparisonPredicates](../jimmer-reactive-sql/src/main/java/org/babyfish/jimmer/sql/ast/impl/render/ComparisonPredicates.java) 调用 `Dialect.isAnyEqualityOfArraySupported(Class<?>)`，默认沿用无参版本。PG R2DBC 的 JSONB 多值比较实测报 `jsonb = text`，二进制集合比较漏行。只对这两种元素沿用已有标量 IN 分支。UUID 根查询保留 `ANY`，关联批量加载沿用 `ExecutionPurpose.LOAD` 的标量参数，复合键保留元组。Vert.x 的 JSONB 集合仍用 `ANY` |
| 返回主键与取消 | R2DBC 的 `Statement.add()` 无法保证每组参数和返回行一一对应。沿用上游 `Operator` 的 `isBatchDumb()` 判断，在 [批量命令](../jimmer-reactive-sql/src/main/java/io/github/flynndi/jimmer/reactive/impl/ReactiveBatchEntitySaveCommandImpl.java) 中按形状复用 SQL 模板，按输入顺序逐行提交，交给原有 `StatementExecution` 检查取消。代价是每行一次驱动调用。已经执行的写入仍需外层事务保证回滚。Vert.x 继续使用原生批处理 |
| 保存点与冲突 | `PostgresSavepoint` 将 R2DBC 保存点操作绑定到同一订阅上下文。两端共用 PostgreSQL 唯一冲突 SQLSTATE，分别读取驱动结构化诊断。[SaveErrors](../jimmer-reactive-sql/src/main/java/io/github/flynndi/jimmer/reactive/impl/SaveErrors.java) 先恢复保存点，再交给 [ReactiveEntityInvestigator](../jimmer-reactive-sql/src/main/java/io/github/flynndi/jimmer/reactive/impl/ReactiveEntityInvestigator.java) 通过 Jimmer 查询定位冲突属性。关闭翻译时 R2DBC 层保留驱动异常，提交与回滚由外层事务决定 |

## Spring 自动配置

**Starter 直接注入 Spring 提供的 `io.r2dbc.spi.ConnectionFactory`。** 应用可以通过 [`spring.r2dbc.*`](https://docs.spring.io/spring-boot/reference/data/sql.html) 让 Boot 创建工厂，也可以自行声明 `@Bean`。连接地址、凭据、池、路由和事务管理器都由应用与 Spring 管理。Jimmer 不重复配置这些资源，也不按名称枚举工厂或批量注册客户端。

自动配置在 `R2dbcAutoConfiguration` 之后生效。参照 Boot 的 `R2dbcTransactionManagerAutoConfiguration`，使用 [`@ConditionalOnSingleCandidate(ConnectionFactory.class)`](https://docs.spring.io/spring-boot/api/java/org/springframework/boot/autoconfigure/condition/ConditionalOnSingleCandidate.html)。Spring 能确定唯一候选时直接注入，包括存在明确 `@Primary` 的情况。没有候选或无法消歧时跳过自动装配。应用已提供对应类型的客户端时，`@ConditionalOnMissingBean` 让用户定义优先。Kotlin 模式在同一个 `ReactorJSqlClient` 上提供 `ReactorKSqlClient`。

[自动配置](../jimmer-reactive-spring-boot/jimmer-reactive-spring-boot-starter/src/main/java/io/github/flynndi/jimmer/reactive/spring/autoconfigure/JimmerReactiveAutoConfiguration.java) 接受可选的原生 `EntityManager` Bean，沿用上游 `JSpringSqlClient` 和 Quarkus 的 `JimmerMetadataBeans`。缺省时按 APT 资源扫描。共享测试模型包含多个应用和 `@Serialized` 属性，测试应用只注册自身使用的实体。RP03 已用未注册 `EntityManager` 的 Boot 上下文验证 `@Serialized` 属性的元数据初始化。

### Jimmer 配置

[JimmerReactiveProperties](../jimmer-reactive-spring-boot/jimmer-reactive-spring-boot-starter/src/main/java/io/github/flynndi/jimmer/reactive/spring/autoconfigure/JimmerReactiveProperties.java) 在 `jimmer.reactive` 下绑定 34 个配置键，starter JAR 包含 IDE 配置元数据。Spring 和 Quarkus 通过 [ReactiveSqlClientConfig](../jimmer-reactive-sql/src/main/java/io/github/flynndi/jimmer/reactive/runtime/ReactiveSqlClientConfig.java) 共用 16 个同名选项的 Builder 映射和方言选择。两端自行处理属性默认值、可选整数、容器候选和驱动实现。SQL 模块不依赖 Spring、Quarkus 或 R2DBC。

**方言优先级**　[Spring 元数据装配](../jimmer-reactive-spring-boot/jimmer-reactive-spring-boot-starter/src/main/java/io/github/flynndi/jimmer/reactive/spring/autoconfigure/JimmerMetadataBeans.java) 和 [Quarkus 装配](../quarkus-jimmer-reactive/runtime/src/main/java/io/github/flynndi/jimmer/reactive/quarkus/runtime/di/JimmerMetadataBeans.java) 共用 `ReactiveSqlClientConfig.resolveDialect`。Spring 依次选择 `jimmer.reactive.dialect` 指定的类、应用提供的 `Dialect` Bean、由当前 `ConnectionFactory` 推断的方言。显式配置通用 `PostgresDialect` 类名时仍映射到 `R2dbcPostgresDialect`。Bean 保持原实例。

`R2dbcDriver.from(factory)` 只读取工厂元数据，选择方言时无需借连接。PostgreSQL 使用 `R2dbcPostgresDialect`，MySQL、MariaDB、Microsoft SQL Server、Oracle、H2 分别使用 Jimmer 的 `MySqlDialect`、`MariaDbDialect`、`SqlServerDialect`、`OracleDialect` 和 `H2Dialect`。[MariaDB](DATABASE-TASKS.md#mariadb-验收记录) 使用原生 `org.mariadb:r2dbc-mariadb`，缺少版本信息时使用无参方言。单行插入取键委托给驱动，带返回列的 SQL 通过查询通道读取。驱动的参数标记和绑定仍需识别产品，代理隐藏工厂产品名时即使配置了方言也会启动失败。各库实际验证范围见[交付记录](DATABASE-TASKS.md#交付记录)。

[SQL Server](DATABASE-TASKS.md#sql-server-验收记录) 的连接工厂报告 `Microsoft SQL Server`，连接元数据还可能包含版本和发行版。R2DBC 用 `@P0` 起始的命名参数，按 `P0` 绑定。插入时由 `SqlServerDialect` 提供 `OUTPUT INSERTED`，沿用返回行的查询通道。

[Oracle](DATABASE-TASKS.md#oracle-验收记录) 使用应用提供的 `oracle-r2dbc`。参数从 `:P0` 开始，按 `P0` 绑定。自增键通过 `returnGeneratedValues` 请求物理 ID 列，序列使用 `OracleDialect` 生成取值 SQL。驱动依赖 Oracle JDBC Reactive Extensions，无需配置 JDBC 数据源。

[H2 内存测试](DATABASE-TASKS.md#h2-验收记录) 使用 Boot 创建的 `ConnectionFactory` 和已有的 `H2Dialect`。保存与回滚由同一个 Spring 响应式事务管理器协调。测试保留一条连接，直到回滚后查完数据才关闭，防止内存库提前销毁。`h2Test` 单独加载 H2 驱动，验证范围限于内存模式。

```yaml
jimmer:
  reactive:
    enabled: true
    language: java
    default-list-batch-size: 32
    mutation-transaction-required: true
```

配置统一绑定到 `jimmer.reactive`。默认 `enabled=true`、`language=java`、`database-validation-mode=NONE`。`enabled` 控制整个 starter 的自动配置，省去 Quarkus 中逐个启停客户端的 `active`。下表保留 [Quarkus 运行配置](../quarkus-jimmer-reactive/runtime/src/main/java/io/github/flynndi/jimmer/reactive/quarkus/runtime/JimmerDataSourceRuntimeConfig.java) 中适用的 23 个普通选项和 3 个事务缓存选项，另列事件来源、时区和 Builder 补充项。

| 范围 | 配置与默认值 |
| --- | --- |
| 映射 | `dialect` 未配置且无方言 Bean 时按连接工厂推断、`default-schema` 未指定、`zone-id` 默认系统时区、`default-enum-strategy=NAME`、`is-foreign-key-enabled-by-default=true` |
| 抓取 | `default-reference-fetch-type=SELECT`、`default-batch-size=128`、`default-list-batch-size=16`、`max-join-fetch-depth=3` |
| SQL 形态 | `in-list-padding-enabled=false`、`expanded-in-list-padding-enabled=false`、`offset-optimizing-threshold=2147483647`、`reverse-sort-optimization-enabled=false` |
| 保存 | `constraint-violation-translatable=true`、`mutation-transaction-required=false`、`id-only-target-checking-level=NONE`、`default-dissociation-action-checkable=true`、`target-transferable=false`、`dissociation-logical-delete-enabled=false`、`max-command-join-count=2` |
| 日志 | `show-sql=false`、`pretty-sql=false`、`inline-sql-variables=false`、`executor-context-prefixes` 为空 |
| 缓存 | `transaction-cache.enabled=false`、`transaction-cache.batch-size=32`、`transaction-cache.flush-interval=1s` |
| 事件来源 | `trigger-type` 默认沿用核心的 `TRANSACTION_ONLY`，与缓存开关独立 |
| [Builder](../jimmer-reactive-sql/src/main/java/io/github/flynndi/jimmer/reactive/impl/ReactiveJSqlClientBuilder.java) 补充项 | `default-type-change-allowed=false`、`default-save-returning-enabled=true`、`default-save-result-reads-all-properties=false` |

`explicit-batch-enabled` 和 `dumb-batch-acceptable` 仅适用于 JDBC。Spring 端沿用 Quarkus 的 [ReactiveSqlClientCreator](../quarkus-jimmer-reactive/runtime/src/main/java/io/github/flynndi/jimmer/reactive/quarkus/runtime/ReactiveSqlClientCreator.java) 的装配顺序，框架专属的差异如下。

### Bean 装配和执行顺序

1. [SqlClientBeans](../jimmer-reactive-spring-boot/jimmer-reactive-spring-boot-starter/src/main/java/io/github/flynndi/jimmer/reactive/spring/autoconfigure/SqlClientBeans.java) 通过 Spring 的 `getBeanProvider` 解析单值、`@Primary` 和父容器。多个候选无法消歧时阻止启动。集合使用 `orderedStream`，相同实例只注册一次。按名称引用使用 Spring 自身的类型检查。
2. [JimmerMetadataBeans](../jimmer-reactive-spring-boot/jimmer-reactive-spring-boot-starter/src/main/java/io/github/flynndi/jimmer/reactive/spring/autoconfigure/JimmerMetadataBeans.java) 复用原生 `EntityManager`、命名和 schema 策略、`ScalarProvider` 与 `PropScalarProviderFactory`。`DatabaseSchemaStrategy` Bean 优先于 `default-schema`，`ZoneId` Bean 优先于 `zone-id`。未提供 `MetaStringResolver` 时由 Spring 的 `EmbeddedValueResolver` 解析表名、列名和 schema 占位符。
3. [JimmerJsonBeans](../jimmer-reactive-spring-boot/jimmer-reactive-spring-boot-starter/src/main/java/io/github/flynndi/jimmer/reactive/spring/autoconfigure/JimmerJsonBeans.java) 优先使用 `JsonCodec` Bean，再依次查找 Jackson 3 的 `JsonMapper` 和 Jackson 2 的 `ObjectMapper`，缺省时保留核心延迟探测。[JacksonCodecs](../jimmer-reactive-sql/src/main/java/io/github/flynndi/jimmer/reactive/runtime/JacksonCodecs.java) 与 Quarkus 共用，隔离两代可选类，保留应用 Mapper 的原始模块设置。
4. [ReactiveStrategyProviders](../jimmer-reactive-sql/src/main/java/io/github/flynndi/jimmer/reactive/di/ReactiveStrategyProviders.java) 优先使用应用提供的主键、逻辑删除值和瞬态解析器 Provider。默认策略按名称或类型解析。具体类没有直接候选时，[Spring 适配](../jimmer-reactive-spring-boot/jimmer-reactive-spring-boot-starter/src/main/java/io/github/flynndi/jimmer/reactive/spring/autoconfigure/JimmerProviderBeans.java) 检查接口代理的目标类，仅在确实没有匹配时才回退到 Jimmer 的默认实例化。多个代理目标匹配时显式指定引用名。元数据按目标类验证，业务方法通过原代理调用。
5. `Filter`、`DraftPreProcessor`、`DraftInterceptor` 和 `ReactiveExceptionTranslator` 交由原有核心注册。默认使用 `AopUtils.getTargetClass` 识别目标泛型。应用提供的 `ReactiveExecutor` 由 `R2dbcReactiveExecutor` 保留 NULL 类型，已有 R2DBC 执行器直接使用。`SqlFormatter` Bean 优先于日志格式配置。`inline-sql-variables` 只影响格式化日志，开启后注意敏感信息。
6. `ReactiveCustomizer` 在元数据创建前执行。最后由自动配置指定注入工厂的主连接管理器并清除从库，保持普通读取和缓存回源一致。核心构建完成后按顺序执行 `ReactiveInitializer`。初始化失败时扩展不会关闭外部连接池，Spring 仍按容器归属处理销毁。

### 语言与扩展点

- `language` 支持 Java 和 Kotlin，忽略大小写。Java 模式不解析 Kotlin SQL 类。Kotlin 模式缺少 `jimmer-reactive-sql-kotlin` 时给出依赖提示。语言判断和配置类共用 Boot 枚举绑定规则。Java 模式装配 `Filter`、`ReactiveCustomizer` 和 `ReactiveInitializer`。Kotlin 模式改用 `KFilter`、`ReactorKCustomizer` 和 `ReactorKInitializer`。定制器在共享 Builder 构建前执行，初始化器接收自动创建的 `ReactorKSqlClient`。用户已提供 Kotlin 客户端时自动配置退让。
- [KotlinFilters](../jimmer-reactive-sql-kotlin/src/main/java/io/github/flynndi/jimmer/reactive/kt/runtime/KotlinFilters.java) 在 Quarkus 与 Spring 中共用 Jimmer 的过滤器转换。DI 代理擦除实体泛型时，[元数据适配](../jimmer-reactive-sql-kotlin/src/main/kotlin/io/github/flynndi/jimmer/reactive/kt/runtime/KotlinFilterMetadata.kt) 通过 `AopProxyProvider` 查找目标类，调用仍经过代理。保留缓存、分片和关联完整性接口，按类型启停过滤器可使用 `disableByTypes` 和 `enableByTypes`。

### 事件与启动顺序

Spring 负责数据库初始化。PostgreSQL、MySQL、MariaDB、SQL Server、Oracle 和 H2 的 R2DBC 连接均可启用数据库结构校验与事务缓存。普通对象缓存可独立使用。各驱动的验证范围见[逐库验收](DATABASE-TASKS.md#逐库验收)。

Builder 和 `ReactiveInitializer` 完成后，按下列顺序接入校验、缓存和事件。

1. `database-validation-mode=NONE` 跳过校验，默认不会为此借连接。`WARNING` 汇总并记录差异，`ERROR` 归还连接后中止启动。两个模式都在事务缓存建表前完成。R2DBC 与 Vert.x 共用 [ReactiveDatabaseValidator](../jimmer-reactive-sql/src/main/java/io/github/flynndi/jimmer/reactive/runtime/ReactiveDatabaseValidator.java)。先核对实际连接的产品与客户端方言，再按产品查询系统目录，核对 schema、表、列、可空性、主外键及中间表。产品未知或方言不匹配时，同样按校验模式处理。
2. 开启自动事务缓存时，[ReactorCacheFlusher](../jimmer-reactive-spring-boot/jimmer-reactive-spring-boot-starter/src/main/java/io/github/flynndi/jimmer/reactive/spring/cache/ReactorCacheFlusher.java) 在单例就绪后初始化日志表，再安排首轮消费。等待初始化的操作只在容器启动线程上执行。
3. [SpringEventDispatcher](../jimmer-reactive-spring-boot/jimmer-reactive-spring-boot-starter/src/main/java/io/github/flynndi/jimmer/reactive/spring/autoconfigure/SpringEventDispatcher.java) 在上下文刷新时匹配已有的实体和关联监听器，并按 `trigger-type` 订阅 Jimmer 触发器。这样通用的 Spring 监听器不会让所有写操作都读取旧值。请在刷新前声明具体事件监听器，运行时添加监听器不会重新计算需要订阅的类型。

普通 `@EventListener` 在写入期间收到原生 `EntityEvent<T>` 或 `AssociationEvent`。同步监听器抛错会使当前操作失败。事务事件携带本次订阅的 Spring `TransactionContext`，`@TransactionalEventListener` 可选择提交后或回滚后执行。外部变更不会伪造事务。核心仅传递当前连接管理器，Spring 类型和事务发布逻辑留在 starter。

### 缓存与停机

[TC09a](DATABASE-TASKS.md#框架与数据库验收) 在六种数据库中分别启动 Spring Boot 自动配置，开启事务缓存。测试通过 `TransactionalOperator` 回滚和提交同一条保存命令，核对业务行和失效日志，再通过 `ReactorCacheFlusher` 验证只投递一次。MySQL 8.4 和 MariaDB 11.4 在关闭事务观测、仅授权测试库的条件下通过。

Spring Boot starter 的单数据源沿用核心的 `ReactiveCaches.DEFAULT_DATA_SOURCE`（`default`）。这个名称用于缓存键的作用域和失效日志的 `data_source` 列，与 Spring 的 Bean 名及数据库名无关。

- 查询缓存沿用 `ReactiveCacheFactory` 和 `CacheAbandonedCallback`。事务与显式连接跳过共享对象缓存。按租户派生的过滤视图使用独立参数，无法区分参数的缓存会收到放弃原因。
- `transaction-cache.enabled` 默认关闭。启用自动消费需要同一连接工厂的 `R2dbcTransactionManager`，还需要至少一个缓存区域或 `ReactiveCacheInvalidator`。应用提供 `ReactiveTransactionCacheOperator` 时自行初始化和消费，starter 只在开启时把它装入客户端。应用提供 `ReactorJSqlClient` 时自行管理整个生命周期。
- 自动配置从 `R2dbcDriver.from(factory).product()` 取得 `DatabaseProduct`。Builder 核对操作器与方言，初始化、写入和消费时再核对实际连接的产品和事务状态。这些检查独立于 `database-validation-mode`。自行构造操作器时，未传 `DatabaseProduct` 的重载默认使用 PostgreSQL。
- MySQL 和 MariaDB 使用 InnoDB 和 `FOR UPDATE SKIP LOCKED`。启动时先检查锁语法，再初始化日志表。应用账号需要相应的建表及日志读写权限，无需开启 `performance_schema` 或授予事务监控表的读取权限。
- 写入与失效记录属于同一个事务。Spring 和 Quarkus 共用 [ReactiveTransactionCacheOperator](../jimmer-reactive-sql/src/main/java/io/github/flynndi/jimmer/reactive/cache/ReactiveTransactionCacheOperator.java) 和 [TransactionCacheTargets](../jimmer-reactive-sql/src/main/java/io/github/flynndi/jimmer/reactive/cache/TransactionCacheTargets.java)。先失效本地缓存，再通知可选的外部接收方。[日志删除](../jimmer-reactive-sql/src/main/java/io/github/flynndi/jimmer/reactive/cache/TransactionCacheLog.java) 按数据源和本批领取的日志 ID 删除记录。删除行数与领取数不符时，消费事务回滚。处理失败会重试，接收方应支持重复投递。
- 每批最多 `batch-size` 条，使用 Spring `REQUIRES_NEW`。调用方取消订阅后，投递仍会继续，因此消费任务独立订阅，不复制调用方的 Reactor Context。否则取消等待时，调用方的事务可能仍处于挂起状态。上一批结束后再等 `flush-interval`。手动订阅 `ReactorCacheFlusher.flush()` 和定时任务共享正在执行的批次。取消单个订阅不会打断消费。关闭时停止调度并等待当前事务完成，未处理的记录留待下次消费。

**[TC 事务边界](DATABASE-TASKS.md#先验证框架的事务边界)**　`SpringConnectionManager` 通过 `ConnectionHolder` 检查连接是否参与当前事务。业务订阅取消后，`PendingOperation.beforeCompletion` 等待驱动操作及 `DatabaseClient` 清理完成，Spring 再回滚并归还连接。单连接池复用和独立消费事务的取消路径已在 PostgreSQL 验证。缓存 SQL 不再读取数据库事务 ID。

### WebFlux 应用与消费验证

[Java 示例](../jimmer-reactive-spring-boot/integration-tests-java/src/main/java/io/github/flynndi/jimmer/reactive/spring/example/BookApplication.java) 使用 `ReactorJSqlClient` 和 `Mono`。[Kotlin 示例](../jimmer-reactive-spring-boot/integration-tests-kotlin/src/main/kotlin/io/github/flynndi/jimmer/reactive/spring/example/BookApplication.kt) 选择 `language=kotlin`，使用 `ReactorKSqlClient`、Kotlin DSL 和挂起函数。两个应用的入口类都是 `io.github.flynndi.jimmer.reactive.spring.example.BookApplication`，Kotlin 的 `main` 位于同名文件顶层。写入通过 `BookService` 的 `@Transactional` 方法完成。

在仓库根目录任选一条命令启动。两个应用默认都监听 8080 端口。

```sh
./gradlew :jimmer-reactive-spring-boot:integration-tests-java:bootRun
./gradlew :jimmer-reactive-spring-boot:integration-tests-kotlin:bootRun
```

JVM 示例默认使用 `r2dbc:h2:mem:///books?DB_CLOSE_DELAY=-1`。最后一条连接关闭后，H2 会在当前进程内保留已初始化的表。每个应用只使用 Boot 配置的一个 `ConnectionFactory`，图书和角色共用同一个内存库。启动时加载 [schema.sql](../jimmer-reactive-spring-boot/integration-tests-java/src/main/resources/schema.sql) 建表并写入样例数据。[Kotlin 构建](../jimmer-reactive-spring-boot/integration-tests-kotlin/build.gradle.kts) 直接复用 Java 应用的脚本。无需启动 PostgreSQL，重启应用后样例数据重置。

| 请求 | 观察结果 |
| --- | --- |
| `GET /books/1`、`GET /books/1/authors` | 查看图书详情、所属书店及关联作者 |
| `GET /books?name=GraphQL&minPrice=50&maxPrice=60&page=0&size=10` | 用可选条件查询分页 DTO，页码从 0 开始 |
| `GET /stores/1`、`GET /trees/1` | 查看书店的图书与均价、递归子节点 |
| `GET /roles` | 按 `example.user` 过滤用户，并排除已逻辑删除的角色 |
| `POST /books`、`PUT /books/8` | 通过输入 DTO 新增图书，再用实体更新已加载的字段 |
| `POST /books/9?name=discard&rollback=true` | 写入后触发回滚，返回 409。再次请求 `GET /books/9` 返回 404 |

```sh
curl -H 'Content-Type: application/json' -d '{"id":8,"name":"Jimmer","edition":1,"price":68,"storeId":1}' http://localhost:8080/books
curl -X PUT -H 'Content-Type: application/json' -d '{"name":"Updated"}' http://localhost:8080/books/8
curl http://localhost:8080/books/8
```

两个应用的 `h2Test` 共用 [AbstractBookWebFluxTest](../jimmer-reactive-spring-boot/jimmer-reactive-spring-boot-starter/src/testFixtures/java/io/github/flynndi/jimmer/reactive/spring/AbstractBookWebFluxTest.java)，`postgresTest` 共用 [AbstractPostgresWebFluxTest](../jimmer-reactive-spring-boot/jimmer-reactive-spring-boot-starter/src/testFixtures/java/io/github/flynndi/jimmer/reactive/spring/AbstractPostgresWebFluxTest.java)。运行命令见[框架测试](SPRING-BOOT-TASKS.md#运行本轮测试)。

**HTTP 实体读写。** starter 按类路径分别提供 Jackson 3 的 `ImmutableModuleV3` 和 Jackson 2 的 `ImmutableModuleV2` Bean，已有同类型 Bean 时沿用应用配置。Boot 创建 Mapper 时收集对应模块，WebFlux 控制器可以直接接收和返回实体。应用自行构建且未经过 Boot 定制的 Mapper 需要自行注册对应模块。SQL JSON 列仍由 `JimmerJsonBeans` 独立选择编解码器。

独立消费验证将 SQL、Kotlin SQL、R2DBC 和 starter 发布到临时文件仓库。Gradle 9.7.0 读取模块元数据，Maven 3.9.3 导入 Boot BOM 并读取 POM。两个 Java 消费者都直接引用 `io.github.flynndi:jimmer-reactive-spring-boot-starter:0.1.0-preview`，另选 WebFlux、APT 和 PG 驱动。分别比对生产 JAR 和生成类来源，确认未引入上游 SQL、Kotlin SQL、Spring JDBC、PG JDBC、Vert.x、Mutiny 或 Quarkus。此验证不向公共仓库发布。

### 原生验收

生产代码按 JDK 21 编译。示例应用通过 `-Pnative` 启用 GraalVM 插件。普通 JVM 构建和 starter 消费端无需启用插件。原生构建使用 GraalVM 25，示例命令从仓库根目录执行。原生构建默认选择 PostgreSQL，需用匹配的 URL 覆盖应用内置的 H2 地址。AOT 阶段无需真实数据库或口令。

```sh
export SPRING_R2DBC_URL=r2dbc:postgresql://localhost:5432/test
./gradlew -Pnative :jimmer-reactive-spring-boot:integration-tests-java:nativeCompile
./gradlew -Pnative :jimmer-reactive-spring-boot:integration-tests-kotlin:nativeCompile
```

[两个示例的构建脚本](../jimmer-reactive-spring-boot/build.gradle.kts) 在 `-Pnative` 下通过 `-PnativeDatabase` 只引入一个 R2DBC 驱动。可选 `postgresql`（默认）、`mysql`、`mariadb`、`sqlserver`、`oracle`、`h2`。使用 H2 时需确保地址为内存库，其他数据库需同步设置匹配的 `SPRING_R2DBC_URL`。以下命令分别检查 H2 和 MySQL 的 AOT 生成。

```sh
SPRING_R2DBC_URL='r2dbc:h2:mem:///books?DB_CLOSE_DELAY=-1' \
  ./gradlew -Pnative -PnativeDatabase=h2 :jimmer-reactive-spring-boot:integration-tests-java:processAot
SPRING_R2DBC_URL=r2dbc:mysql://localhost:3306/test \
  ./gradlew -Pnative -PnativeDatabase=mysql :jimmer-reactive-spring-boot:integration-tests-java:processAot
```

将 `processAot` 换为 `nativeCompile` 可构建对应的原生程序。SQL Server 在登录时根据数据库排序规则选择字符集。消费示例仅在 `-PnativeDatabase=sqlserver` 时启用 `-H:+AddAllCharsets`，使用默认 `Cp1252` 排序规则的原生应用也需要该选项。AOT 生成、Native 编译和原生程序连接真库的结果分别记录在[逐库验收](DATABASE-TASKS.md#逐库验收)。

[JimmerRuntimeHints](../jimmer-reactive-spring-boot/jimmer-reactive-spring-boot-starter/src/main/java/io/github/flynndi/jimmer/reactive/spring/autoconfigure/JimmerRuntimeHints.java) 扫描 `META-INF/jimmer/entities`，保留版本资源 `META-INF/jimmer/code_generation`，按 APT 和 KSP 的命名规则注册模型、Draft、用于读入 JSON 的 Builder、表和实现类，并保留属性枚举常量与 `@JsonConverter` 的无参构造器。仅在 Kotlin SQL 在类路径上时，才为语言检查注册 `ReactiveKSqlClient`。手动提供且未进入实体索引的类型需要应用自行补提示。Netty 4.2.20 的泄漏检测会按方法名扫描排除项，[对应声明](../jimmer-reactive-spring-boot/integration-tests-java/src/native/resources/META-INF/native-image/io.github.flynndi/webflux-it/reachability-metadata.json) 仅供两个示例共用。Kotlin 采用顶层 `main`，使 Boot 生成和查找的 AOT 初始化器名称一致。

分别运行 `jimmer-reactive-spring-boot/integration-tests-java/build/native/nativeCompile/` 和 `jimmer-reactive-spring-boot/integration-tests-kotlin/build/native/nativeCompile/` 下的原生程序。连接外部 PostgreSQL 时，请在独立的空测试库中先执行 [schema.sql](../jimmer-reactive-spring-boot/integration-tests-java/src/main/resources/schema.sql)，再为进程配置 `SPRING_R2DBC_URL`、`SPRING_R2DBC_USERNAME` 和 `SPRING_R2DBC_PASSWORD`。其他外部数据库需根据方言准备等价的表和数据。H2 可使用内置的内存库地址和脚本。

每轮使用独立数据。依次请求 `GET /books/8`、`POST /books/8?name=Jimmer`、`GET /books/8`、`PUT /books/8`（JSON 请求体 `{"name":"Updated"}`）、`POST /books/9?name=discard&rollback=true` 和 `GET /books/9`。预期状态码依次为 404、200、200、200、409、404。除预置图书外，数据库应仅新增 ID 为 8、书名为 `Updated` 的记录。

SX 阶段曾使用两列图书表在 PostgreSQL 上验证 Java 与 Kotlin 原生程序。扩展后的示例需要单独编译并运行原生程序，JVM 测试和 AOT 生成不能替代该项验证。
