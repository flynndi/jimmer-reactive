# Spring Boot 与 WebFlux 接入设计

[任务清单](SPRING-WEBFLUX-TASKS.md) · [项目设计约束](README.md#设计约束--优先复用-jimmer-的类与接口) · [Quarkus 接入](README.md#quarkus-接入)

**评审结论**　沿用 `ReactiveJSqlClient`、SQL 生成、映射和异步调度。新增 R2DBC 适配、Reactor 业务入口和 Spring 事务接入。本轮只建模块、接通依赖并验证 Spring 自身的行为。应用目前还不能注入 Jimmer 的 Reactor 客户端。

**待评审**　单行 SQL NULL 如何表示，以及预构建命令如何取得订阅时的连接。先跑通按 ID 查询和一次真实事务，再全面补齐 API。当前没有修改 SQL 核心。若执行作用域、类型信息或取消时序无法在适配层正确表达，须由失败用例说明最小改动。

## 模块和命名

沿用上游 `jimmer-spring-boot-starter` 的组织方式，按 [Spring Boot 第三方扩展命名约定](https://docs.spring.io/spring-boot/reference/features/developing-auto-configuration.html) 提供一个 starter。当前只有一套 Spring R2DBC 集成，依赖聚合、自动配置和业务入口归同一模块。R2DBC 适配器保留独立模块，方便非 Spring 应用复用。WebFlux、定时任务和消息消费者都可以使用相同的客户端。

| 模块 | 当前生产依赖 | 计划职责 |
| --- | --- | --- |
| [jimmer-reactive-r2dbc](../jimmer-reactive-r2dbc/build.gradle.kts) | `jimmer-reactive-sql`、R2DBC SPI，内部用 Reactor | 适配单连接、参数、结果和错误。首个数据库为 PostgreSQL，无 Spring 依赖 |
| [jimmer-reactive-spring-boot-starter](../jimmer-reactive-spring-boot-starter/build.gradle.kts) | `jimmer-reactive-r2dbc`、Reactor Core、`spring-boot-starter-r2dbc`，按 Boot BOM 对齐 | 提供 `ReactorJSqlClient`、`ReactorKSqlClient`、事务桥接、自动配置和 Bean 注册 |

沿用 `io.github.flynndi`、JDK 21 和普通库 JAR。驱动包为 `io.github.flynndi.jimmer.reactive.r2dbc`，公开 Spring API 放在 `io.github.flynndi.jimmer.reactive.spring`，内部按 `autoconfigure`、`transaction` 等职责分包。模块名不进入 Java 类型名。`Reactor` 加完整的 `JSqlClient` 或 `KSqlClient`，与 Quarkus 的 `MutinyJSqlClient`、`MutinyKSqlClient` 一致。

版本见[版本目录](../gradle/libs.versions.toml)和 [Boot 依赖清单](https://docs.spring.io/spring-boot/4.2/appendix/dependency-versions/coordinates.html)。本轮以 Boot 4.2.0、Spring Framework 7.1.0、Reactor 3.9.0、R2DBC SPI 1.0.0.RELEASE、PostgreSQL 驱动 1.1.3.RELEASE 为验证基线。独立驱动模块直接声明 SPI 和 Reactor 版本，避免向非 Spring 消费端引入 Boot 平台。暂未验证其他 Boot 版本。

应用自行选择 `org.postgresql:r2dbc-postgresql`、连接池和 `spring-boot-starter-webflux`。不要求 Spring Data 仓库。官方 `jimmer-spring-boot-starter` 中的配置、Bean 优先级和定制流程可作为上游对照，其 JDBC 客户端和连接管理不进入依赖树。Java 默认路径不引入 Kotlin SQL DSL。Kotlin 模式由应用追加 `jimmer-reactive-sql-kotlin`，沿用它对官方 Kotlin DSL 和 `jimmer-sql` 排除规则的处理。

## 与 Quarkus 对照

| 能力 | 现有 Quarkus | Spring 目标 |
| --- | --- | --- |
| 数据源 | Quarkus 管理的 Vert.x Pool | 直接注入 Boot 或用户提供的 `ConnectionFactory`，Jimmer 不创建池 |
| 单连接 | `VertxReactiveConnection` | R2DBC `Connection` 适配同一 [ReactiveConnection](../jimmer-reactive-sql/src/main/java/io/github/flynndi/jimmer/reactive/ReactiveConnection.java) |
| 业务 API | `MutinyJSqlClient`、`MutinyKSqlClient`，终结方法返回 `Uni` | `ReactorJSqlClient`、`ReactorKSqlClient`，终结方法返回 `Mono` |
| 事务 | `JimmerTransactionalPool`，Vert.x duplicated context 与 Quarkus 拦截器 | Spring `R2dbcTransactionManager`，响应式 `@Transactional` 或 `TransactionalOperator`，按订阅获取 Reactor Context |
| 装配 | Processor、合成 Bean、`SqlClientBeans` | `@AutoConfiguration`、`AutoConfiguration.imports`、`@ConfigurationProperties`，使用 Spring 的候选 Bean 选择和自动配置退让规则 |
| 扩展点 | CDI 策略、Provider、事件、事务缓存和校验 | Spring 容器提供对应策略，复用核心事件类型和缓存操作，单独适配生命周期与 AOT |

### 现有验证

合并后用独立 Gradle 项目通过 `--include-build` 引用本地 starter，未声明其他依赖。消费端成功编译 `ReactiveJSqlClient.newBuilder()`、`ConnectionFactory`、`Mono`、`DatabaseClient` 和 `TransactionalOperator` 的调用。合并前后的 39 个外部运行时依赖及版本一致。发布后的 Maven 依赖解析留到 SX10 验证。

[R2dbcStarterTest](../jimmer-reactive-spring-boot-starter/src/test/java/io/github/flynndi/jimmer/reactive/spring/R2dbcStarterTest.java) 在 Boot 自动配置启用的普通 Spring 上下文中运行。它没有启动 HTTP 服务，也没有经过待实现的 Jimmer R2DBC 适配器。

| 试验 | PostgreSQL 17.12 或应用上下文中的实际观测 | 对实现的约束 |
| --- | --- | --- |
| 只引入 starter 及测试驱动 | Boot 提供的 `DatabaseClient`、`R2dbcTransactionManager` 使用同一工厂，能创建核心 Builder。无 Spring JDBC、PG JDBC、WebFlux、Vert.x、Quarkus 或 Kotlin SQL 客户端 | 继续把服务器、驱动和可选 DSL 留给应用 |
| 在 `TransactionalOperator` 内以 `DatabaseClient` 取得 `txid_current()`，另经 `ConnectionFactoryUtils` 查询 | `Mono.fromCompletionStage(() -> work.toFuture())` 转出的查询得到不同事务 ID。改为 `work.contextWrite(subscriber).toFuture()` 后两者一致 | 保存订阅上下文，覆盖每个独立订阅点。只延迟创建 Stage 不能保证事务传播 |
| `select $1 is null` | `bindNull(0, Object.class)` 得到 SQLSTATE `42P18`，`bindNull(0, Long.class)` 返回 true | SQL 不能推断参数类型时，必须在解包前保留类型。不能对所有 NULL 猜固定类型 |

## 业务 API 与空值

下面是**目标用法**。查询参数、投影、配置、结果对象沿用 Jimmer。Java 示例中的 `@Transactional` 来自 Spring，业务方法由 Spring 代理调用。

```java
// sql 由 Spring 注入，类型为 ReactorJSqlClient
@Transactional
public Mono<Book> saveAndRead(Book book) {
    return sql.save(book)
            .flatMap(result -> sql.findOneById(Book.class, result.getModifiedEntity().id()));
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
- `execute()` 返回 `Mono<List<R>>`。零行发出空列表，列表中保留 SQL NULL。`Page`、`Slice`、保存与删除结果直接包入 `Mono`。现有 [ReactiveResultSet](../jimmer-reactive-sql/src/main/java/io/github/flynndi/jimmer/reactive/ReactiveResultSet.java) 已物化结果，逐行背压和游标单独设计。
- 先由 [SingleResultMode](../jimmer-reactive-sql/src/main/java/org/babyfish/jimmer/sql/ast/impl/query/SingleResultMode.java) 判断行数，再将结果转为 [Mono](https://projectreactor.io/docs/core/release/api/reactor/core/publisher/Mono.html)。`findById` 未命中返回空完成，`findOneById` 和 `fetchOne` 缺行报 `EmptyResultException`。要求唯一时多行报 `TooManyResultsException`。单行标量的 SQL NULL 转为空完成，`fetchOneOrNull` 无法区分缺行和一行 NULL。需要区分时用列表或投影。`Mono<Void>` 后续步骤用 `then`。
- Java 以 [MutinyApiParityTest](../quarkus-jimmer-reactive/integration-tests-java/src/test/java/io/github/flynndi/jimmer/reactive/quarkus/it/MutinyApiParityTest.java) 的 17 组类型为核对起点。保留泛型、重载、链式返回值和回调内的客户端类型。反射只用于签名测试。
- Kotlin 保留 `Book::class`、隐式子查询、命令配置、`KSimpleSaveResult` 和 `KBatchSaveResult`。直接复用 [Kotlin 执行入口](../jimmer-reactive-sql-kotlin/src/main/kotlin/io/github/flynndi/jimmer/reactive/kt/runtime) 和已接入的官方 DSL 字节码签名。单独验证普通保存、显式模式保存、显式模式命令各自的关联默认值。可选协程层在 Reactor 入口之上使用 [Spring 协程支持](https://docs.spring.io/spring-framework/reference/languages/kotlin/coroutines.html)，覆盖 `awaitSingleOrNull`、挂起事务、取消及恢复。

## 执行与事务

### 订阅时选择执行作用域

1. 终结方法以 `Mono.deferContextual` 在每次订阅取得 `ContextView`。将它显式传给这一轮执行。任何独立的 R2DBC `toFuture()` 都会创建订阅，获取、执行、清理三条路径都要验证上下文可见性。禁止把订阅上下文存在单例、共享可变字段或 `ThreadLocal` 中。
2. 先以按 ID 查询验证作用域。再测在事务外构造、在事务内订阅的 Java 查询、保存命令和集合查询。[ReactiveJSqlClientImpl](../jimmer-reactive-sql/src/main/java/io/github/flynndi/jimmer/reactive/impl/ReactiveJSqlClientImpl.java) 的 `withConnection` 只派生回调内客户端。旧查询持有原来的 [QueryExecution](../jimmer-reactive-sql/src/main/java/io/github/flynndi/jimmer/reactive/impl/QueryExecution.java)，换掉外层客户端并不会换掉旧查询的连接管理器。
3. Kotlin 可先复用按订阅执行的 DSL 工厂。Java 优先保留现有可链式 API，验证能否在同一作用域重建操作，避免复制 AST、重复执行有副作用的用户配置或跨订阅复用已冻结的租户条件。`union` 两侧、嵌套子查询及 Fetcher 都要使用同一执行环境。
4. 普通非事务查询保留共享缓存，事务和显式绑定连接绕过共享缓存。`limit(0)`、参数校验失败不得提前借连接。若适配层必须预借连接或强制禁用缓存才能解决作用域，优先评审一个只接受现有连接管理契约的内部派生入口。框架类型留在扩展模块。
5. Spring 首版注入 Reactor 入口。仅凭原始 `CompletionStage` 无法恢复订阅者上下文，不将裸 `ReactiveJSqlClient` 或 `ReactiveKSqlClient` 注册为可透明参与 Spring 事务的入口。显式 `withConnection` 的连接仍归调用方，回调结束后所有派生操作失效。

### 连接所有权

- Spring 在业务边界开启和结束事务。使用同一工厂和同一订阅上下文配对调用 [ConnectionFactoryUtils.getConnection 和 releaseConnection](https://docs.spring.io/spring-framework/docs/current/javadoc-api/org/springframework/r2dbc/connection/ConnectionFactoryUtils.html)。事务内复用已绑定的连接，Jimmer 不对它调用 `close`、`commit` 或 `rollback`。非事务操作经同一工具按需借还。核心级联保存不会自动开启事务。
- [Spring R2DBC 事务](https://docs.spring.io/spring-framework/reference/data-access/r2dbc.html)按工厂绑定资源。`mutation-transaction-required` 在首条写 SQL 前检查注入的工厂是否已参与实际事务。结合[响应式事务上下文](https://docs.spring.io/spring-framework/docs/current/javadoc-api/org/springframework/transaction/reactive/TransactionSynchronizationManager.html)与当前连接验证。仅注册同步清理、持有资源或关闭自动提交都不能单独证明已入事务。严格模式下无法确认时拒绝写入。
- [Spring 会处理取消导致的回滚](https://docs.spring.io/spring-framework/reference/data-access/transaction/programmatic.html)。[ReactiveConnectionManager](../jimmer-reactive-sql/src/main/java/io/github/flynndi/jimmer/reactive/ReactiveConnectionManager.java) 对调用方暴露的 Future 可以先取消，底层已发 SQL 仍可能运行。取消后阻止后续 SQL，已提交给驱动的操作必须结束后才能归还连接。用锁和单连接池验证事务清理顺序。若发生提前回滚或归还，先验证事务同步回调能否等待底层完成，再决定是否需要核心提供独立的完成信号。

### R2DBC 驱动适配

| 路径 | 复用和差异 |
| --- | --- |
| SQL | 沿用 Jimmer 方言和 [ParameterMarkers](../jimmer-reactive-vertx/src/main/java/io/github/flynndi/jimmer/reactive/vertx/ParameterMarkers.java) 中的纯渲染逻辑。首次有第二个调用方时评估移到共享的 SQL 包。`variablePositions` 是片段末尾，`?::jsonb` 改为 `$1::jsonb`，保留字面量与运算符中的问号。R2DBC 索引从 0 开始 |
| 参数 | [ReactiveExecutor](../jimmer-reactive-sql/src/main/java/io/github/flynndi/jimmer/reactive/ReactiveExecutor.java) 的默认路径会将 `DbLiteral.DbNull` 解成 Java null。先验证专用执行器能否在 `select`、`update`、`selectBatch` 解包前保留数据库类型，再调用 [Statement.bindNull](https://r2dbc.io/spec/1.0.0.RELEASE/api/io/r2dbc/spi/Statement.html)。另测自定义执行器和绕开执行器直接 `connection.update` 的事务缓存 SQL。仅在 SQL 可推断类型时使用 PG 的未知类型绑定 |
| 结果 | [Row](https://r2dbc.io/spec/1.0.0.RELEASE/api/io/r2dbc/spi/Row.html) 仅在映射回调中可读。按索引顺序快照值，复制可能失效的二进制内容，及时消费驱动 JSON。保留重复列名和 SQL NULL。复用 `ReactiveResultSet`、`MemoryResultSet` 和 Jimmer Reader |
| 批次 | 每个 [Result](https://r2dbc.io/spec/1.0.0.RELEASE/api/io/r2dbc/spi/Result.html) 只消费一次。更新数累加检查溢出，`RETURNING` 读行。`Statement.add()` 只在两组参数之间调用。不能保证输入与结果逐组对应时，在同一连接按顺序执行 |
| 类型与错误 | 复用 `PostgresDialect`、`ScalarProvider` 和 `SaveErrors`。适配 [PostgreSQL 驱动的 Json](https://github.com/pgjdbc/r2dbc-postgresql)、时间、数组、UUID 和二进制类型。保留 SQLSTATE、表、约束名和 cause，先按核心规则恢复保存点并翻译冲突。避免丢失原始诊断或引入 JDBC 的 `PGobject` |

## Spring 自动配置

**Starter 直接注入 Spring 提供的 `io.r2dbc.spi.ConnectionFactory`。** 应用可以通过 [`spring.r2dbc.*`](https://docs.spring.io/spring-boot/reference/data/sql.html) 让 Boot 创建工厂，也可以自行声明 `@Bean`。连接地址、凭据、池、路由和事务管理器都由应用与 Spring 管理。Jimmer 不重复配置这些资源，也不按名称枚举工厂或批量注册客户端。

自动配置在 `R2dbcAutoConfiguration` 之后生效。参照 Boot 的 `R2dbcTransactionManagerAutoConfiguration`，使用 [`@ConditionalOnSingleCandidate(ConnectionFactory.class)`](https://docs.spring.io/spring-boot/api/java/org/springframework/boot/autoconfigure/condition/ConditionalOnSingleCandidate.html)。Spring 能确定唯一候选时直接注入，包括存在明确 `@Primary` 的情况。没有候选或无法消歧时跳过自动装配。应用已提供对应类型的客户端时，`@ConditionalOnMissingBean` 让用户定义优先。Kotlin 模式在同一个 `ReactorJSqlClient` 上提供 `ReactorKSqlClient`。

### Jimmer 配置

以下是拟议用法。已有 `ConnectionFactory` 的应用可以只配置 Jimmer 选项，全部沿用默认值时无需写这段配置。

```yaml
jimmer:
  reactive:
    language: java
    mutation-transaction-required: true
    default-batch-size: 128
```

配置统一绑定到 `jimmer.reactive`。默认 `enabled=true`、`language=java`、`database-validation-mode=NONE`。`enabled` 控制整个 starter 的自动配置，省去 Quarkus 中逐个启停客户端的 `active`。下表保留 [Quarkus 运行配置](../quarkus-jimmer-reactive/runtime/src/main/java/io/github/flynndi/jimmer/reactive/quarkus/runtime/JimmerDataSourceRuntimeConfig.java) 中适用的 23 个普通选项和 3 个事务缓存选项，另列事件来源和 Builder 补充项。

| 范围 | 配置与默认值 |
| --- | --- |
| 映射 | `dialect` 默认 R2DBC PostgreSQL 方言、`default-schema` 未指定、`default-enum-strategy=NAME`、`is-foreign-key-enabled-by-default=true` |
| 抓取 | `default-reference-fetch-type=SELECT`、`default-batch-size=128`、`default-list-batch-size=16`、`max-join-fetch-depth=3` |
| SQL 形态 | `in-list-padding-enabled=false`、`expanded-in-list-padding-enabled=false`、`offset-optimizing-threshold=2147483647`、`reverse-sort-optimization-enabled=false` |
| 保存 | `constraint-violation-translatable=true`、`mutation-transaction-required=false`、`id-only-target-checking-level=NONE`、`default-dissociation-action-checkable=true`、`target-transferable=false`、`dissociation-logical-delete-enabled=false`、`max-command-join-count=2` |
| 日志 | `show-sql=false`、`pretty-sql=false`、`inline-sql-variables=false`、`executor-context-prefixes` 为空 |
| 缓存 | `transaction-cache.enabled=false`、`transaction-cache.batch-size=32`、`transaction-cache.flush-interval=1s` |
| 事件来源 | `trigger-type` 可选，沿用客户端默认行为，与缓存开关独立 |
| [Builder](../jimmer-reactive-sql/src/main/java/io/github/flynndi/jimmer/reactive/impl/ReactiveJSqlClientBuilder.java) 补充项 | `default-type-change-allowed=false`、`default-save-returning-enabled=true`、`default-save-result-reads-all-properties=false` |

- JDBC 专用的 `explicit-batch-enabled` 和 `dumb-batch-acceptable` 不迁移。按 [ReactiveSqlClientCreator](../quarkus-jimmer-reactive/runtime/src/main/java/io/github/flynndi/jimmer/reactive/quarkus/runtime/ReactiveSqlClientCreator.java) 的装配顺序核对默认值、策略、定制器和初始化器。连接管理适配器和事务缓存共用注入的工厂。
- 单值策略由 Spring 按类型解析，集合策略按 Spring 排序规则收集。核对 `EntityManager`、命名、schema、占位符、方言、Filter、KFilter、ScalarProvider、草稿处理器、执行器、格式化器及异常翻译。JSON 优先用户 `JsonCodec`，再尝试 Jackson 3、Jackson 2 和延迟探测。Java 模式不能要求 Kotlin SQL 类型可加载。
- 按类和名称解析 `ReactiveUserIdGeneratorProvider`、`ReactiveLogicalDeletedValueGeneratorProvider`、`ReactiveTransientResolverProvider` 提供的实现。识别 AOP 目标类型，调用仍走代理。衍生查询、关联和解析器必须复用当前连接与过滤条件。
- 先校验数据库，再初始化缓存。`NONE` 不借连接，`WARNING` 汇总，`ERROR` 清理后失败。复用数据库比较规则，拆开现有 Vert.x 元数据读取中的驱动调用。沿用核心事件时点，区分同步变更通知与成功提交后的可见性。复用 [ReactiveTransactionCacheOperator](../jimmer-reactive-sql/src/main/java/io/github/flynndi/jimmer/reactive/cache/ReactiveTransactionCacheOperator.java)，失效记录随业务事务写入，由 Spring 在独立事务中消费，失败可重试，关闭时停止调度并等待在途操作。
