# 流式查询与背压任务清单

**目标**　用现有 Jimmer 查询写法处理大结果集。下游暂停时，Jimmer 停止申请新行。下游提前结束时，Jimmer 停止交付并等待驱动清理，连接交回原所有者。驱动可以预取、缓存或排空响应。参见[流式查询使用指南](BACKPRESSURE.md)。

**状态**　已完成 BP 至 BF 的验收。Java 和 Kotlin 根查询都提供 `stream()` 与 `stream(int)`。Vert.x 支持五种数据库的普通流式查询，R2DBC 支持六种。Vert.x JDBC 桥的 H2 示例不提供流式查询，Oracle R2DBC 仅支持普通列。支持根查询的组合见[驱动矩阵](#bx-验收记录)，需要关联或临时字段的组合见[同连接验收](#bf-验收记录)。消费期间须保持事务有效。Quarkus 4.0.1 在返回 `Uni` 的事务方法内消费 `Multi`，暂不支持直接返回事务行流。Spring 支持声明式 `@Transactional Flux`，WebFlux 断连已用 PostgreSQL 验证。Kotlin 支持协程 `Flow`、`Multi` 和 `Flux`。现有 `execute()`、分页、保存、缓存和事务契约保持不变。[提前归还连接与池直接执行](QUERY-OPTIMIZATION.md)继续暂缓。打开游标的连接必须留到消费结束。

## 一次只要两行，会发生什么

| 路径 | 谁控制读取 | 首期判断 |
| --- | --- | --- |
| Quarkus / Mutiny `Multi` → Vert.x PG | Jimmer 在同一连接、同一事务上调用 `Cursor.read(min(尚欠行数, B))`，上次读取结束后再发下一次 | 能直接控制每次读取的行数。Quarkus 等待游标清理和最后一批装配结束后再归还连接 |
| Spring WebFlux / Reactor `Flux` → R2DBC PG | 将需求和取消传给 `Result.map` 的订阅，`Statement.fetchSize(B)` 提示驱动使用分批读取 | 能控制交付与映射。驱动可能提前取得多批，必须单独验证预取边界 |

`B` 为批大小。`request(n)` 表示下游允许再接收 n 个元素。两者都无法限制数据库为了排序、聚合或连接所做的内部工作。应用自己加的 `publishOn`、`flatMap`、`buffer`、HTTP 编码器也会改变上游看到的需求。验收先用手动订阅者测查询，再单测框架边界。

[Reactive Streams 规则 1.1](https://github.com/reactive-streams/reactive-streams-jvm) 限制发布者向订阅者发出的元素数。[R2DBC 1.0](https://r2dbc.io/spec/1.0.0.RELEASE/spec/html/) 允许驱动忽略 `fetchSize` 提示。Vert.x 的 [PostgreSQL](https://vertx.io/docs/vertx-pg-client/java/) 和 [MySQL](https://vertx.io/docs/vertx-mysql-client/java/) 文档分别说明了游标读取和暂停时的缓存行为。本项目分开验证业务有没有收到超额的行、驱动是否分批取数、游标暂停时能否在同一事务里继续查库。

### PostgreSQL 实测与复现

对照仓库 `bd135d4` 的依赖，JDK 21、PostgreSQL 17.12、Mutiny 3.3.1、Vert.x 5.2.3、Reactor 3.9.0、r2dbc-postgresql 1.1.3.RELEASE。临时 Java 程序直连真库，未经过 Jimmer、CDI、Spring 事务或 HTTP。两条路径均已持有连接。Vert.x 在事务内先建游标，原型仅处理不重叠的两次请求。R2DBC 沿 `Statement.execute → concatMap(Result.map, 1) → JdkFlowAdapter` 往返桥接，表中默认延迟到第一次正需求才订阅驱动。

在专用 schema 创建 `CACHE 1` 序列。每轮从 1 重置，观察连接独立于查询连接。无参组将 `$1` 替换为字面量 `10000`，其余组绑定整数 10000。

```sql
CREATE SEQUENCE demand_seq CACHE 1;
ALTER SEQUENCE demand_seq RESTART WITH 1;
SELECT nextval('demand_seq') AS n FROM generate_series(1, $1);
-- 另一条连接在每个检查点观察
SELECT CASE WHEN is_called THEN last_value ELSE 0 END FROM demand_seq;
```

手动订阅后先不请求，再 `request(2)`、`request(1)`、`cancel()`。临时实验在各检查点等待约 350 ms。所有组下游累计收到 **0 / 2 / 3 / 3** 行，值依次为 1、2、3。下表记录的是 PostgreSQL 调用 `nextval` 的累计次数，只衡量本条 SQL 的投影求值。事务组取消后回滚，所有组都成功在原连接执行 `SELECT 1`。

| 驱动和场景 | 初始 | 要 2 行后 | 再要 1 行后 | 取消后 |
| --- | ---: | ---: | ---: | ---: |
| Vert.x 游标，事务，有参数，B=8 | 0 | 2 | 3 | 3 |
| R2DBC，事务，有参数，B=8 | 0 | 8 | 8 | 8 |
| R2DBC，事务，无参数，B=8 | 0 | 264 | 264 | 272 |
| R2DBC，事务，无参数，B=128 | 0 | 384 | 384 | 512 |
| R2DBC，事务，无参数，B=8，订阅时立即订阅驱动 | 256 | 264 | 264 | 272 |
| R2DBC，自动提交，有参数，B=8，`compatibilityMode=true` | 0 | 10000 | 10000 | 10000 |
| R2DBC，事务，有参数，B=8，`compatibilityMode=true` | 0 | 8 | 8 | 8 |

- Vert.x 的两次读取分别为 2、1。`PreparedStatement.cursor(tuple)` 可以复用当前参数绑定。`RowStream` 也能暂停和恢复，首选显式游标，便于观察每次读取与关闭。[Vert.x PG 游标](https://vertx.io/docs/vertx-pg-client/java/#_cursors_and_streaming)
- R2DBC 各组只映射 3 行。该版本 `PostgresqlStatement` 的无参数分支经 `windowUntil` 分组，`ExtendedFlowDelegate` 负责 portal 续取和关闭。只把外层 `concatMap` 预取从 1 改到 0，无参组在零需求时仍观察到 256 次求值。需要控制**何时订阅驱动**，仅用 `defer` 延迟到订阅时仍可能提前取数。[驱动源码 1.1.3](https://repo.maven.apache.org/maven2/org/postgresql/r2dbc-postgresql/1.1.3.RELEASE/r2dbc-postgresql-1.1.3.RELEASE-sources.jar)
- `fetchSize` 在 SPI 中是提示。取消后协议收尾也可能继续推进一批。264、272 等是本次观测值，不写成固定断言。首期两侧都要求可确认的活动事务，这是本项目的范围选择。R2DBC PG 默认模式也有自动提交游标路径，兼容模式可能一次读完。[R2DBC Statement](https://r2dbc.io/spec/1.0.0.RELEASE/api/io/r2dbc/spi/Statement.html) · [PG 驱动游标模式](https://github.com/pgjdbc/r2dbc-postgresql#cursors)

把结果集从 1 万行增到 10 万行后，表中各事务组在四个检查点的计数不变。自动提交且开启兼容模式的组变为 **0 / 100000 / 100000 / 100000**。这组对照能识别全量读取，不能单凭两次实验推导所有驱动版本的内存上界。

## API 和复用边界

在已有根查询上增加 `stream()` 与 `stream(int batchSize)`。沿用 Jimmer `TypedRootQuery.forEach` 的批大小习惯，无参读取 `client.getDefaultBatchSize()`，当前默认 128。显式批大小要求正数。`limit` 仍是 SQL 总行数限制。以下三行分别代表三种客户端的同一条查询。

```java
Flow.Publisher<Book> rows = reactive.createQuery(book).select(book).stream(64);
Multi<Book> books = mutiny.createQuery(book).select(book).stream(64);
Flux<Book> flux = reactor.createQuery(book).select(book).stream(64);
```

| 入口 | 适配方式 |
| --- | --- |
| [ReactiveTypedRootQuery](../jimmer-reactive-sql/src/main/java/io/github/flynndi/jimmer/reactive/ReactiveTypedRootQuery.java) | JDK 21 `java.util.concurrent.Flow.Publisher<R>`。保留现有 `CompletionStage<List<R>>` 终结方法。SQL 模块不引入 Reactor、Mutiny 或驱动类型 |
| [MutinyTypedRootQuery](../quarkus-jimmer-reactive/runtime/src/main/java/io/github/flynndi/jimmer/reactive/quarkus/MutinyTypedRootQuery.java)、[MutinyKTypedRootQuery](../quarkus-jimmer-reactive/runtime/src/main/kotlin/io/github/flynndi/jimmer/reactive/quarkus/MutinyKConfigurableRootQuery.kt) | `Multi.createFrom().publisher(...)`，直接传递 JDK Flow 的需求和取消。[Mutiny 转换](https://smallrye.io/smallrye-mutiny/latest/guides/converters/) |
| [ReactorTypedRootQuery](../jimmer-reactive-spring-boot/jimmer-reactive-spring-boot-starter/src/main/java/io/github/flynndi/jimmer/reactive/spring/ReactorTypedRootQuery.java)、[ReactorKTypedRootQuery](../jimmer-reactive-spring-boot/jimmer-reactive-spring-boot-starter/src/main/kotlin/io/github/flynndi/jimmer/reactive/spring/ReactorKConfigurableRootQuery.kt) | 复用 `SpringConnectionManager.forFactory` 中的 `Mono.deferContextual` 按订阅绑定事务，使用 [JdkFlowAdapter](https://projectreactor.io/docs/core/release/api/reactor/adapter/JdkFlowAdapter.html) 桥接。Context 显式传至驱动 |
| [ReactiveKTypedRootQuery](../jimmer-reactive-sql-kotlin/src/main/kotlin/io/github/flynndi/jimmer/reactive/kt/ReactiveKConfigurableRootQuery.kt) | `fun stream(...): kotlinx.coroutines.flow.Flow<R & Any>`，收集时执行。复用协程适配器，明确缓冲大小和取消传播 |

Java 和 Kotlin 的根查询都支持两个重载。Kotlin 的流元素类型为 `R & Any`，表示根元素必须非空，投影内部依然可以有可空列。

**单条 SQL 的投影**　实体、标量、Tuple、DTO、`@IdView`、本表公式、局部嵌入和单条 JOIN Fetch 按实际计划判断。排序、过滤、分页限制、`union` 和 `unionAll` 沿用原 AST。空结果正常完成。根元素为 SQL NULL 时带说明失败，建议改用含可空列的 Tuple 或原 `execute()`，禁止丢行、发出 `null` 或改写为默认值。

**拒绝条件**　拒绝行锁和不能确认事务归属的连接。驱动能否限制预取量不影响普通流式查询的使用。需要追加查询的 Fetcher 或 Resolver 还要检查[同连接能力](#bf-验收记录)。能从计划识别的在借连接前拒绝，其余在发 SQL 前拒绝。禁止把 ORM 列表展开成流、另建无界队列、丢弃慢消费者的数据或循环 OFFSET。Vert.x JDBC 桥缺少显式关闭游标和语句的命令，H2 示例仅使用列表查询或分页。

**Resolver 边界**　[ReactiveTransientResolver](../jimmer-reactive-sql/src/main/java/io/github/flynndi/jimmer/reactive/ReactiveTransientResolver.java) 按一批源 ID 返回 `CompletionStage<Map<ID, V>>`。由 [resolveTransient](../jimmer-reactive-sql/src/main/java/io/github/flynndi/jimmer/reactive/impl/ReactiveJSqlClientImpl.java) 传入当前连接绑定的客户端。流式根查询无需把这个接口改成逐行发布。在已验证的连接上按[有界批次](#批次与查询次数)装配，复用去重、默认值、关联 ID 转换和递归保护。

### 不支持时如何报错

`stream()` 创建冷流。单纯创建查询不会探测数据库，也不会自动退回 `execute()`。以下情况以非空、正常请求的根查询为例。订阅者通过 `onError` 收到执行错误，Mutiny 对应 failure，Reactor 对应 error，Kotlin Flow 在收集时抛出异常。

| 条件 | 异常 | 检查时机 |
| --- | --- | --- |
| 显式批大小不大于 0 | `IllegalArgumentException` | Java 核心在创建流时校验。延迟构造核心流的包装 API 在实际调用时校验 |
| `request(n)` 的 n 不大于 0 | `IllegalArgumentException` | 第一次请求无效时不借连接，读取期间则停止后续工作并等待清理 |
| 锁查询 | `UnsupportedOperationException` | 首次正需求，借连接前 |
| 当前连接没有可确认的事务 | `IllegalStateException` | 使用连接后，发送 SQL 前 |
| H2 通过 Vert.x JDBC 桥执行 | `UnsupportedOperationException` | 在有效事务中，准备语句前 |
| 自定义连接或执行器未实现流式 SPI，或当前连接不允许该投影所需的追加查询 | `UnsupportedOperationException` | 在有效事务中，发根 SQL 前 |
| Oracle R2DBC 投影含 BLOB、CLOB 或 NCLOB | `UnsupportedOperationException` | 首行映射时检查列元数据，SQL 已执行，空结果不会进入映射 |

若需要限制 SQL 的结果规模，可以使用 `limit` 或分页。自定义执行器未实现流式 SPI 时，可以使用 `execute()`。若仅不支持追加查询，优先考虑单条 SQL 能完成的关联投影。不要在已经交付部分行后自动重试整个列表，以免重复处理。

## 执行和资源约束

现有 [VertxReactiveConnection.select](../jimmer-reactive-vertx/src/main/java/io/github/flynndi/jimmer/reactive/vertx/VertxReactiveConnection.java) 等待整个 RowSet，[R2dbcReactiveConnection.rows](../jimmer-reactive-r2dbc/src/main/java/io/github/flynndi/jimmer/reactive/r2dbc/R2dbcReactiveConnection.java) 通过 `collectList()` 聚合所有行。两条路径都在上层开始消费前完成物化。改动集中在新的终结方法、执行 SPI 和驱动读行过程。Table、Predicate、Fetcher、QueryPlan 和 Reader 继续共用。

1. 一次订阅一份状态。`onSubscribe` 只发一次。首个正需求到达后才能由 Jimmer 借连接、发 SQL。外层框架可能已为事务借好连接。零需求和非法的 `request(0)` 分开测试。[JDK Flow.Subscription](https://docs.oracle.com/en/java/javase/21/docs/api/java.base/java/util/concurrent/Flow.Subscription.html)
2. 从 [QueryExecution](../jimmer-reactive-sql/src/main/java/io/github/flynndi/jimmer/reactive/impl/QueryExecution.java) 进入现有 `QueryPlan.prepare → onQueryConnection → StatementExecution`，保留绑定检查、连接路由、全局过滤、占位符、日志和异常翻译。读取阶段使用 [ReactiveResultSet.Row](../jimmer-reactive-sql/src/main/java/io/github/flynndi/jimmer/reactive/ReactiveResultSet.java) 和现有 Reader。草稿上下文只覆盖同步映射。
3. 保留 [ReactiveConnectionManager](../jimmer-reactive-sql/src/main/java/io/github/flynndi/jimmer/reactive/ReactiveConnectionManager.java) 的工作回调。在 [ReactiveExecutor](../jimmer-reactive-sql/src/main/java/io/github/flynndi/jimmer/reactive/ReactiveExecutor.java) 和 [ReactiveConnection](../jimmer-reactive-sql/src/main/java/io/github/flynndi/jimmer/reactive/ReactiveConnection.java) 增加流式默认方法。内部订阅传递行、`request` 和 `cancel`，返回的 `CompletionStage<Void>` 负责表示该次驱动工作的结束，包含取消后的资源处理。内部订阅只把行交给映射器，把正常结束或失败传给工作回调。对外终止由连接回调的结果统一决定，取消后不再向下游发终止信号。
4. 正常或失败时先结束驱动工作，再退出连接回调，最后对外发一次终止信号。取消时只停止交付并发起清理，外层 Future 被取消不能证明资源已经释放。保留主异常，清理错误附加为 suppressed，单独的取消清理错误需有观测入口。显式连接由调用方持有，事务由框架或提供连接的一方完成。
5. Jimmer 同时最多发起一次拉取，最多按一批装配关联。驱动单次返回的行数可能超过批大小。收到 `Long.MAX_VALUE` 仍分批。驱动内部预取和下游算子的缓冲独立记录。不能证明安全收尾的路径保持不可用，不向用户承诺取消返回时连接已空闲。

## 任务清单

按 **BP → BC → BV / BR → BJ → BQ / BS → BK → BA** 推进。BP 先把本次实验固化为测试。BV、BR 可并行，验证后再发布业务入口。BX、BF 单独评审。每项括号内是含测试的预计增删总行数，超过 160 行先拆为 a/b。测试归入已有模块的 `src/test` 功能包，跨驱动才共享夹具，不新建测试或压测模块。

### BP · 固定验收方法

- [x] **BP01 手动订阅者**（80–110 行） 在 SQL `testFixtures` 提供可分步请求、取消和等待事件的 JDK Flow 测试订阅者。记录请求总数、收到的键、终止次数和事件顺序。测试未请求、`2 → 1 → cancel` 和超时诊断。
- [x] **BP02 PG 观测夹具**（80–120 行） 复用两个驱动的 `PostgresTestSupport`。共享序列 SQL 和断言，独立观察连接使用唯一 schema 或序列名，结束清理。以条件等待和稳定区间代替固定休眠，超时输出计数轨迹。
- [x] **BP03 Vert.x 原生对照**（70–100 行） 在 `postgresTest` 用事务、`prepare`、`cursor`、`read(2)`、`read(1)` 验证计数、关闭顺序和回滚后连接复用。加入提前取消与正常 EOF。
- [x] **BP04 R2DBC 原生对照**（90–130 行） 同一夹具跑有参、无参、`fetchSize(8)` 与 `fetchSize(0)` 全取对照。并列记录订阅时间、传给驱动的 request、映射数、求值数和取消。覆盖兼容模式加自动提交退化，证明夹具能抓到全取。
- [x] **BP05 定义驱动预取上界**（60–100 行） 固定需求 3，比较 N=1 万和 10 万、B=8 和 128。结合当前驱动的预取队列和批次给出可解释的保守上界并写成断言，分别检查暂停与取消后的额外求值。仅凭两次样本不能承诺固定上界。无法验证上界的 SQL 形态单独记录。

#### BP 验收记录

基于 `aa3fd7d`，JDK 21、PostgreSQL 17.12。复用 [ManualSubscriber](../jimmer-reactive-sql/src/testFixtures/java/io/github/flynndi/jimmer/reactive/testing/ManualSubscriber.java) 和 [PostgresDemand](../jimmer-reactive-sql/src/testFixtures/java/io/github/flynndi/jimmer/reactive/testing/PostgresDemand.java) 观察需求与序列变化。每例使用独立序列，连续 100 ms 计数无变化且满足下限才继续。超过上界立即失败，等待超时输出轨迹。[订阅者单测](../jimmer-reactive-sql/src/test/java/io/github/flynndi/jimmer/reactive/ManualSubscriberTest.java) 覆盖零初始需求、分次请求、取消和超时诊断。

[Vert.x 游标](../jimmer-reactive-vertx/src/test/java/io/github/flynndi/jimmer/reactive/vertx/postgres/PostgresCursorTest.java) 和 [R2DBC fetchSize](../jimmer-reactive-r2dbc/src/test/java/io/github/flynndi/jimmer/reactive/r2dbc/postgres/PostgresFetchSizeTest.java) 直接调用驱动。这里的 R2DBC **在订阅时即订阅驱动**，用来量出 BC03 延迟启动前的真实预取。下表按「首次请求前 / 请求 2 行后 / 再请求 1 行后 / 取消并复用原连接后」列出 PG 求值次数。事务内 N=1 万和 10 万的结果相同。

| 路径 | B=8 | B=128 | 本轮回归上界 |
| --- | --- | --- | --- |
| Vert.x 显式读取 2、1 行 | `0 / 2 / 3 / 3` | 同一组读取，不依赖 B | 每次读取不超过请求量 |
| R2DBC 单次参数绑定 | `8 / 8 / 8 / 8` | `128 / 128 / 128 / 128` | 3 行小于 B，暂停和取消后均不超过 B |
| R2DBC 无参 | `256 / 264 / 264 / 272` | `256 / 384 / 384 / 512` | 暂停时 ≤ Q + 1 + 3 + B，取消后 ≤ 暂停实测值 + B |

无参 SQL 的 `PostgresqlStatement` 走 `windowUntil`。Reactor 3.9.0 的 `FluxWindowPredicate` 先请求 Q 个消息（`Queues.SMALL_BUFFER_SIZE` 默认 256），再为一个 Result 窗口和交付的 3 行补充请求。为尚在途的一次 Execute 预留 B。取消时 `ExtendedFlowDelegate` 可能已发出下一批。这个上界仅用于当前版本、固定投影、串行需求的回归，不能推广到任意 SQL、并发取消或字节级内存。无法验证的场景在 BC / BR 接入时保持关闭。

R2DBC 各组只映射并交付 3 行。N=1 万时，`fetchSize(0)` 和开启兼容模式的自动提交查询均求值 1 万次。相同兼容模式下开启事务且 B=8 时只求值 8 次。两条驱动路径均验证关闭或取消后原连接能执行 `SELECT 1`。

按文末 BP 命令运行，SQL、Vert.x、R2DBC 离线测试共 288 项，两个 PostgreSQL 套件分别为 265、58 项。合计 611 项（含 BP 新增 17 项），零失败、零跳过。三个模块的 `spotlessCheck` 通过。测试后未残留观测序列或其他测试连接。

### BC · SQL 模块与连接生命周期

- [x] **BC01 最小流式 SPI**（80–110 行） 两个 SPI 默认明确报告不支持，保留 `ReactiveExecutor` 函数式接口。`DEFAULT` 显式转发并复用参数解包。覆盖旧 Lambda、自定义 Executor 及不支持的连接，不绕开装饰器调用底层。
- [x] **BC02 需求记账**（80–120 行） 每个订阅只建立一次驱动订阅。累加需求至饱和，按剩余需求限制上游请求，验证重入 `request(1)`、无限需求、非正数只报一次错以及多次取消。
- [x] **BC03 延迟启动**（80–120 行） 首次正请求才执行连接回调。在订阅即取消、借连接排队和借到后尚未绑定驱动这三个时点取消。未借时不借，迟到连接归还一次，均无 SQL。
- [x] **BC04 关闭与错误**（90–130 行） 用可控的读、关闭、释放三个 Future 验证完成顺序。覆盖在途取消、同步异常、映射失败、关闭和释放双失败。取消后丢弃迟到信号，已交付行不重放。
- [x] **BC05 查询预检**（70–110 行） [QueryPlan](../jimmer-reactive-sql/src/main/java/org/babyfish/jimmer/sql/ast/impl/query/QueryPlan.java) 与 [QueryRows](../jimmer-reactive-sql/src/main/java/io/github/flynndi/jimmer/reactive/impl/QueryRows.java) 复用原选择项和 [AssociationFetch](../jimmer-reactive-sql/src/main/java/org/babyfish/jimmer/sql/fetcher/impl/AssociationFetch.java)，另查 `FetchTarget.transientFields`。过期 binding 先于 `limit(0)` 校验。验证单 SQL Fetcher 放行、行锁拒绝。需要追加查询的投影按 [BF](#bf-验收记录) 检查。
- [x] **BC06 读取与投影**（90–130 行） 对单行或有界行块复用 `QueryRows.read / raw / finish`、`MemoryResultSet`、`Readers`。以 `execute()` 为结果对照，覆盖实体、类型转换、可空列、根 NULL、Tuple 和 DTO。下游回调不占用草稿上下文。
- [x] **BC07 连接接线**（90–130 行） 在 `QueryExecution` 新增内部流式入口。保留显式绑定、主从选择与取消继承，外部连接不自行关闭。重复订阅不复用游标，过期作用域订阅失败。验证绑定回调等待流消费完毕。
- [x] **BC08 SQL 观测**（70–110 行） 通过 [StatementExecution](../jimmer-reactive-sql/src/main/java/io/github/flynndi/jimmer/reactive/impl/StatementExecution.java) 复用方言校验、SQL 渲染、绑定、日志及异常翻译。启用日志时每次执行只记录一次语句。覆盖第二批报错、异常翻译保留 SQL 和参数以及取消不被翻译成数据库异常。

#### BC 验收记录

基于 `66be086`。生产代码集中在 SQL 模块。新增的 [QuerySubscription](../jimmer-reactive-sql/src/main/java/io/github/flynndi/jimmer/reactive/impl/QuerySubscription.java) 连接 JDK Flow 的需求、驱动行信号和异步清理。查询计划、参数转换、Reader、过滤器、异常翻译和连接路由继续复用现有实现。没有引入 Mutiny、Reactor 或第三方流式库。

| 评审顺序 | 行为和对应测试 |
| --- | --- |
| BC01 | [执行 SPI](../jimmer-reactive-sql/src/main/java/io/github/flynndi/jimmer/reactive/ReactiveExecutor.java) 保持函数式接口。默认执行器转发给连接，已有 Lambda 和未适配的连接明确拒绝流式执行。[测试](../jimmer-reactive-sql/src/test/java/io/github/flynndi/jimmer/reactive/ReactiveExecutorTest.java) |
| BC02 | 先看 `request / drain` 的需求累加和单批在途限制，再看 [需求测试](../jimmer-reactive-sql/src/test/java/io/github/flynndi/jimmer/reactive/impl/QueryStreamDemandTest.java) 的一万次同步重入、跨线程请求和非正需求。 |
| BC03 / BC04 | [时序测试](../jimmer-reactive-sql/src/test/java/io/github/flynndi/jimmer/reactive/impl/QueryStreamLifecycleTest.java) 分开控制借出、读取、关闭和归还。驱动发出 EOF 或错误后，等驱动 Stage 和连接回调结束才对外终止。下游取消后不再发信号，清理失败单独记录。 |
| BC05 / BC06 | [投影测试](../jimmer-reactive-sql/src/test/java/io/github/flynndi/jimmer/reactive/impl/QueryStreamProjectionTest.java) 对照同一查询的 `execute()`。每次订阅创建一次 Reader，逐行使用独立草稿上下文。行锁在借连接前拒绝。BF 之后，需要额外 SQL 和 Resolver 的投影在取得连接后、执行根 SQL 前检查能力。 |
| BC07 | 先看 [QueryExecution](../jimmer-reactive-sql/src/main/java/io/github/flynndi/jimmer/reactive/impl/QueryExecution.java) 的冷订阅与读路由，再看 [连接测试](../jimmer-reactive-sql/src/test/java/io/github/flynndi/jimmer/reactive/impl/QueryStreamConnectionTest.java)。绑定回调中取消流后，清理完成才结束作用域。外层被取消时，暂停的流也会收到取消通知。 |
| BC08 | [异常测试](../jimmer-reactive-sql/src/test/java/io/github/flynndi/jimmer/reactive/impl/QueryStreamFailureTest.java) 覆盖第二批失败和取消。单条语句在翻译失败原因时提供 `Args.variables()`，为驱动绑定前的参数快照。批量语句不提供单行参数，保留原四参数构造器。 |

**运行结果**　JDK 21、PostgreSQL 17.12。SQL、Kotlin、Vert.x、R2DBC 离线测试 336 项，三个 PostgreSQL 套件分别为 Kotlin 15、Vert.x 265、R2DBC 58 项，共 674 项（含 BC 新增 26 项），零失败、零跳过。`spotlessCheck`（SQL）和 `checkDatabaseDependencies` 通过。临时加载本机日志实现验证第二批失败仍只记录一次 SQL，取消后的关闭失败产生告警。

BC 通过 [可控驱动替身](../jimmer-reactive-sql/src/test/java/io/github/flynndi/jimmer/reactive/impl/QueryStreamTestSupport.java) 验证订阅和资源顺序。真库运行覆盖已接入的查询和 BP 原生驱动基线。两侧驱动的流式 SPI 真库验收分别记录在 BV04、BR04，业务入口由 BJ 接通。

### BV · Vert.x PostgreSQL

- [x] **BV01 打开游标**（80–110 行） [VertxReactiveConnection](../jimmer-reactive-vertx/src/main/java/io/github/flynndi/jimmer/reactive/vertx/VertxReactiveConnection.java) 复用 `submit / dispatch`、参数转换和事务身份校验。先在 PG 活动事务中验证 `prepare → cursor(tuple)`，其他组合见 [BX](#bx-验收记录)。覆盖方言错误、无事务、准备失败和准备期间取消。
- [x] **BV02 按需读取**（90–130 行） 所有读取在原 Vert.x Context 串行执行。每次读 `min(未满足需求, B)`，成功后才检查 `hasMore()`。覆盖跨线程请求、重入、空集、最后一批不足和恰好整批。记录整批末尾需要追加读取才能确认 EOF 的情况，绝不调用 `read(0)`。
- [x] **BV03 关闭顺序**（80–120 行） 停止新读取，等待读取回调，依次关闭 cursor、statement，再结束工作。清理不受普通提交路径的取消短路影响。逐个注入失败，验证不会漏关或向同一连接的新事务提交旧游标操作。
- [x] **BV04 真库验证**（80–120 行） 重跑 BP03，用业务 SPI 记录 `read` 序列。`request(2) → request(1)` 只产生两次读取。再测 `request(2B+1)`、取消后复用、PG 游标清理和池大小为 1 时后续查询不挂起。

#### BV 验收记录

基于 `e51492f`，JDK 21、Vert.x 5.2.3、PostgreSQL 17.12。只改 Vert.x 模块。沿用 BC 的 `ReactiveExecutor.DEFAULT.stream` 与 JDK Flow，保留已有的列表查询和连接所有权。没有新增依赖。

| 评审顺序 | 对应代码和验证 |
| --- | --- |
| BV01a | [连接适配](../jimmer-reactive-vertx/src/main/java/io/github/flynndi/jimmer/reactive/vertx/VertxReactiveConnection.java) 复用 `submit / dispatch`、产品识别、`tuple` 和行转换。创建适配器时须在活动事务所属的 Vert.x Context 上，才能记录原事务和 Context。无法确认归属时在准备语句前拒绝。 |
| BV01b | [可控驱动测试](../jimmer-reactive-vertx/src/test/java/io/github/flynndi/jimmer/reactive/vertx/postgresdriver/VertxCursorTest.java) 以独立 Promise 控制准备、读取、关闭游标和关闭语句。覆盖方言冲突、无事务、准备失败、准备期间取消和创建游标同步失败。 |
| BV02a | [VertxCursor](../jimmer-reactive-vertx/src/main/java/io/github/flynndi/jimmer/reactive/vertx/VertxCursor.java) 的 `request / wake / advance` 合并并发和重入请求。驱动操作在原 Context 串行执行，暂停时不读，最多一次读取在途。 |
| BV02b | `deliver / resume` 在交付前复查事务，逐行复用 `adaptRow`。驱动超量返回时保留当前 RowSet 的迭代器，耗尽后才检查 `hasMore()`。测试覆盖跨线程完成、回调内再次请求、空集、类型转换、超量返回后续读和取消。 |
| BV03a | `close / finish` 在准备或读取回调结束后依次关闭游标和语句。清理可以越过取消检查，每条命令仍须核对原事务。事务已切换时拒绝向新事务发命令。 |
| BV03b | 在途取消丢弃迟到行，连接管理器等待清理后再归还连接。读取错误保留两次关闭失败的先后顺序。取消后只通过工作 Stage 报告清理失败。 |
| BV04 | [PostgreSQL 游标测试](../jimmer-reactive-vertx/src/test/java/io/github/flynndi/jimmer/reactive/vertx/postgres/PostgresCursorTest.java) 保留 BP03 原生对照。新增用例通过执行 SPI 发起带参数的查询，用原驱动记录实际 `read` 参数，独立连接观测序列。 |

批大小为 8，事务由调用方管理。在首次请求前及各次请求后观察 `nextval` 累计求值次数。取消组最后一个数在取消、回滚和复用连接后复查。

| 总行数 | 下游请求 | 实际 `Cursor.read` | PG 累计求值 | 结束方式 |
| --- | --- | --- | --- | --- |
| 1 万、10 万 | 2、1 | 2、1 | 0 → 2 → 3 → 3 | 取消 |
| 1 万 | 17 | 8、8、1 | 0 → 17 → 17 | 取消 |
| 11 | `Long.MAX_VALUE` | 8、8 | 0 → 11 | 末批返回 3 行，正常完成 |
| 8 | 8、1 | 8、1 | 0 → 8 → 8 | 第二次读取为空，正常完成 |

结果恰好填满一批且需求已用尽时，PostgreSQL 仍可能报告游标暂停。此时等待新的正需求才能确认 EOF，不主动多读一行，也不调用 `read(0)`。消费方只打算取固定行数时，可以主动取消。取消前后，同一事务的 `pg_cursors` 中该 SQL 的游标数由 1 变为 0。事务仍由调用方回滚，原连接和容量为 1 的池均能继续查询。

**运行结果**　离线测试 350 项，PostgreSQL 真库测试 343 项（Vert.x 270、R2DBC 58、Kotlin 15）。合计 693 项，含 BV 新增的 14 项可控驱动测试和 5 项真库测试，零失败、零跳过。Vert.x 的 `spotlessCheck` 和根项目 `checkDatabaseDependencies` 通过。临时测试库未残留观测序列或其他测试会话。此处验证到驱动 SPI，公开查询入口、Mutiny 和框架事务分别由 BJ、BQ 验收。

### BR · R2DBC PostgreSQL

- [x] **BR01 绑定与分批**（80–110 行） [R2dbcReactiveExecutor](../jimmer-reactive-r2dbc/src/main/java/io/github/flynndi/jimmer/reactive/r2dbc/R2dbcReactiveExecutor.java) 保留带类型的 `DbNull`，在 [R2dbcReactiveConnection](../jimmer-reactive-r2dbc/src/main/java/io/github/flynndi/jimmer/reactive/r2dbc/R2dbcReactiveConnection.java) 复用 `execute` 和 `driver.bind`，仅流式路径使用 `statement.fetchSize(B)` 的返回值。验证类型、占位符和未确认事务时拒绝执行。
- [x] **BR02 行发布**（80–120 行） 用 `Result.map` 在行有效期内完成快照，通过 `JdkFlowAdapter` 转接。按序单次消费每个 Result，显式传递 `contextWrite(context)`。行路径去掉 `collectList()` 与 `toFuture()`，验证首行可在末行前交付。
- [x] **BR03 取消与可复用性**（90–130 行） 区分向上游发送取消和驱动处理完剩余协议。验证请求停止、已消费 Result 不再订阅、错误可见。用真库验证取消后同事务下一条 SQL、回滚和借出连接的顺序。若 SPI 无关闭回执，必须验证驱动串行处理命令的顺序或采用可验证的收尾机制，`doFinally(CANCEL)` 单独不算证据。
- [x] **BR04 真库预取回归**（80–120 行） 用 SPI 重跑 BP04、BP05。有参与无参查询分开验证。首次正需求前求值 0，手动请求 3 时只映射并交付 3 行，预取在 BP05 的范围内。对不能满足边界的模式验证快速失败。

#### BR 验收记录

基于 `758c359`，JDK 21、PostgreSQL 17.12、Reactor 3.9.0、r2dbc-postgresql 1.1.3.RELEASE。改动集中在 R2DBC 模块。沿用 BC 的执行 SPI、连接管理和 JDK Flow 契约。没有新增依赖。

| 评审顺序 | 行为和对应测试 |
| --- | --- |
| BR01a | [执行器](../jimmer-reactive-r2dbc/src/main/java/io/github/flynndi/jimmer/reactive/r2dbc/R2dbcReactiveExecutor.java) 保留带类型的 `DbNull`。[连接适配](../jimmer-reactive-r2dbc/src/main/java/io/github/flynndi/jimmer/reactive/r2dbc/R2dbcReactiveConnection.java) 复用 `execute` 和 `driver.bind`，仅流式执行使用 `fetchSize` 返回的 Statement。 |
| BR01b | [语句测试](../jimmer-reactive-r2dbc/src/test/java/io/github/flynndi/jimmer/reactive/r2dbc/R2dbcStatementTest.java) 覆盖占位符、带类型的 NULL、驱动选择、批量和事务检查。首次正需求时再次检查 `transactionAllowed && !connection.isAutoCommit()`。R2DBC SPI 不暴露事务身份，调用方须让同一事务覆盖消费和清理。 |
| BR02a | `queryRows` 用 `concatMap(..., 1)` 顺序消费每个 Result，在 `Result.map` 内复用 `snapshot`。流式路径逐行交付，原列表查询继续汇总。查询和取消后的验证都传回原 Reactor Context。 |
| BR02b | [R2dbcRowStream](../jimmer-reactive-r2dbc/src/main/java/io/github/flynndi/jimmer/reactive/r2dbc/R2dbcRowStream.java) 用 `JdkFlowAdapter` 转接，`Operators.addCap` 合并待处理需求。下游订阅回调返回且收到首次正需求后才订阅驱动，整个查询只订阅一次。 |
| BR03a | [连接管理测试](../jimmer-reactive-r2dbc/src/test/java/io/github/flynndi/jimmer/reactive/r2dbc/R2dbcConnectionManagerTest.java) 覆盖零需求取消、非法请求、注册期间取消、验证完成后才归还连接。取消后的清理失败交给工作 Stage，已有映射异常时保留原异常并附加清理失败。 |
| BR03b | [真库连接测试](../jimmer-reactive-r2dbc/src/test/java/io/github/flynndi/jimmer/reactive/r2dbc/postgres/PostgresConnectionTest.java) 在首行回调内取消，同事务查 `pg_cursors` 确认游标已关闭，再由测试连接管理器回滚并重新借出同一连接。另测行快照和第二批 SQL 除零，校验原始异常与回滚后连接复用。 |
| BR04 | [预取测试](../jimmer-reactive-r2dbc/src/test/java/io/github/flynndi/jimmer/reactive/r2dbc/postgres/PostgresFetchSizeTest.java) 保留 BP04 原生对照。通过执行 SPI 对真实 `Result.map` 计数，用独立连接观察序列。兼容模式下自动提交在执行前被拒绝，开启事务后有参 B=8 组通过。 |

**取消的代价**　R2DBC 的 `cancel()` 没有完成回执。当前 PostgreSQL 驱动由 `FluxDiscardOnCancel` 消费余下消息，`ExtendedFlowDelegate` 处理暂停后的关闭和同步。利用 `ReactorNettyClient` 按序处理同一连接上的命令，驱动已订阅且事务仍活动时，主动取消或本地映射失败会等待一次 `validate(REMOTE)`（额外一趟 `SELECT 1`）再结束工作 Stage。正常读完、首次需求前取消和已收到 PostgreSQL 服务端错误时省去这次验证。事务的提交、回滚和连接归还仍由原所有者负责。

事务内查询 1 万和 10 万行时两组观测一致。下表是 PostgreSQL 的累计求值数，每组只映射并交付了 3 行。无参查询仍有驱动的 `windowUntil` 预取，测试沿用 BP05 的上界，表中实测值不作为通用保证。

| SQL | 批大小 | 首次请求前 | 请求 2 行后 | 再请求 1 行后 | 取消并复用连接后 |
| --- | ---: | ---: | ---: | ---: | ---: |
| 有参 | 8 | 0 | 8 | 8 | 8 |
| 有参 | 128 | 0 | 128 | 128 | 128 |
| 无参 | 8 | 0 | 264 | 264 | 272 |
| 无参 | 128 | 0 | 384 | 384 | 512 |

**运行结果**　离线测试 362 项，PostgreSQL 真库测试 357 项（Vert.x 270、R2DBC 72、Kotlin 15）。合计 719 项，含 BR 新增的 12 项离线测试和 14 项真库测试，零失败、零跳过。R2DBC 的 `spotlessCheck` 和根项目 `checkDatabaseDependencies` 通过。本轮覆盖到驱动 SPI，公开 Java 查询和 Spring 事务分别由 BJ、BS 验收。

### BJ · 一次接通 Java 业务入口

- [x] **BJ01 准备 API 对照**（60–90 行） 扩展 [ReactiveApiParity](../jimmer-reactive-sql/src/testFixtures/java/io/github/flynndi/jimmer/reactive/testing/ReactiveApiParity.java) 区分单结果和多结果映射。用测试接口验证 `CompletionStage → Uni / Mono`、`Flow.Publisher → Multi / Flux`，保留参数、泛型与返回值检查。
- [x] **BJ02 订阅作用域**（70–110 行） 在 [ReactorJSqlClient](../jimmer-reactive-spring-boot/jimmer-reactive-spring-boot-starter/src/main/java/io/github/flynndi/jimmer/reactive/spring/ReactorJSqlClient.java) 增加内部多结果入口。复用 `managers`、[ReactiveStatements.bind](../jimmer-reactive-sql/src/main/java/io/github/flynndi/jimmer/reactive/impl/ReactiveStatements.java) 与 `SpringConnectionManager.forFactory`。两次订阅使用不同 Context、连接及取消状态，装配阶段不借连接。
- [x] **BJ03 发布终结方法**（90–140 行） 同批给 [ReactiveTypedRootQueryImpl](../jimmer-reactive-sql/src/main/java/io/github/flynndi/jimmer/reactive/impl/ReactiveTypedRootQueryImpl.java)、Java 接口、Mutiny 与 Reactor 两个包装类加 `stream` 重载。只做委托，保持 [MutinyApiParityTest](../quarkus-jimmer-reactive/integration-tests-java/src/test/java/io/github/flynndi/jimmer/reactive/quarkus/it/mutiny/MutinyApiParityTest.java) 与 [ReactorApiParityTest](../jimmer-reactive-spring-boot/integration-tests-java/src/test/java/io/github/flynndi/jimmer/reactive/spring/client/ReactorApiParityTest.java) 全绿。验证默认批量、显式正数和非法值。
- [x] **BJ04 原生 DSL 回归**（80–120 行） 比对过滤、排序、`limit / offset`、合并查询、普通 Fetcher 和 DTO 的 SQL 与输出。冷流重复订阅重新执行。确认已有列表、单值与分页的 SQL 次数不变，流式读取不把部分结果写进缓存。

#### BJ 验收记录

基于 `4ff51f9`。Java 入口直接委托给已有的查询执行、连接管理和驱动适配器。未新增生产类或依赖。配置后的查询和 `union`、`unionAll` 共用两个流式终结方法。

| 评审顺序 | 实现与验证 |
| --- | --- |
| BJ01 | [签名测试](../jimmer-reactive-sql/src/test/java/io/github/flynndi/jimmer/reactive/testing/ReactiveApiParityTest.java) 分别检查单结果、多结果、元素类型和参数。两套框架对照继续覆盖全部 17 组 Java 业务类型。 |
| BJ02 | `submitMany` 复用 `managers.flatMapMany`，每次订阅用 `ReactiveStatements.bind` 绑定原查询，再由 `JdkFlowAdapter` 转接。[零需求与过期作用域](../jimmer-reactive-spring-boot/jimmer-reactive-spring-boot-starter/src/test/java/io/github/flynndi/jimmer/reactive/spring/client/ReactorClientTest.java) 不借连接。[同一 Flux 并发订阅](../jimmer-reactive-spring-boot/integration-tests-java/src/test/java/io/github/flynndi/jimmer/reactive/spring/postgres/client/ReactorQueryTest.java) 分别核对事务 ID 和后端进程 ID，一个订阅取首行取消，另一个读完两行。 |
| BJ03 | [核心查询](../jimmer-reactive-sql/src/main/java/io/github/flynndi/jimmer/reactive/impl/ReactiveTypedRootQueryImpl.java) 无参时读取客户端的默认批量，显式批量要求正数。[编译测试](../jimmer-reactive-vertx/src/test/java/io/github/flynndi/jimmer/reactive/vertx/ReactiveQueryCompilationTest.java) 接受 `Flow.Publisher<Long>`，拒绝同步 `Stream<Long>` 和 JDBC 连接。[Mutiny](../quarkus-jimmer-reactive/integration-tests-java/src/test/java/io/github/flynndi/jimmer/reactive/quarkus/it/postgres/client/MutinyQueryTest.java) 在调用方开启的 Vert.x 事务内验证普通与合并查询。 |
| BJ04 | [投影测试](../jimmer-reactive-sql/src/test/java/io/github/flynndi/jimmer/reactive/impl/QueryStreamProjectionTest.java) 对照列表与流式查询的 SQL、参数和结果，覆盖过滤、排序、分页限制、集合运算、Fetcher、DTO。重复订阅执行两次。列表、单行和非空分页分别执行 1、1、2 条 SQL。[缓存测试](../jimmer-reactive-spring-boot/integration-tests-java/src/test/java/io/github/flynndi/jimmer/reactive/spring/postgres/cache/CacheFactoryTest.java) 首行取消后对象缓存读写均为零，随后普通按 ID 查询仍可填充和命中缓存。 |

Java 核心和 Java Mutiny 在调用 `stream(int)` 时校验批量。Reactor 在订阅时绑定查询，非法批量通过 `onError` 报告。三条路径均在借连接和执行 SQL 前拒绝非法批量。批大小影响分批读取，结果行数由查询条件和 `limit` 决定。

**运行结果**　JDK 21、PostgreSQL 17.12。离线测试 486 项，PostgreSQL 真库测试 535 项，合计 1,021 项，零失败、零跳过。`spotlessCheck` 和 `checkDatabaseDependencies` 通过。首次全量运行发现旧编译用例禁止所有 `stream()` 调用，改为分别验证响应式和阻塞式类型后重跑通过。框架事务的取消顺序与 HTTP 断连仍需 BQ、BS 单独验收。

### BQ · Quarkus 与 Mutiny

Quarkus 4.0.1 的 `TransactionalInterceptorBase` 在调用 CDI 方法时检查 EventLoop，`proceedUni` 只接受 `Uni`。在安全的 duplicated context 内调用事务方法，事务必须覆盖**实际消费**。下面的计数只演示作用域，计数算子可能请求无限行，精确需求另用 BP01 测试。[Quarkus 4.0.1 事务源码](https://repo.maven.apache.org/maven2/io/quarkus/quarkus-reactive-transactions/4.0.1/quarkus-reactive-transactions-4.0.1-sources.jar)

```java
@Transactional
public Uni<Long> countBooks() {
    var book = BookTable.$;
    return sql.createQuery(book).select(book).stream(64)
            .collect().with(Collectors.counting());
}
```

- [x] **BQ01 Mutiny 转接**（60–100 行） 对原 `Multi` 和普通 `map` 执行 BP01，核对首个 request 前不借连接、跨线程请求转回原 Context、取消直达驱动。禁止内部自行订阅或把 `Uni<List<R>>` 展开。
- [x] **BQ02 事务归属**（90–130 行） 扩展 [TransactionalPoolTest](../quarkus-jimmer-reactive/integration-tests-java/src/test/java/io/github/flynndi/jimmer/reactive/quarkus/it/postgres/transaction/TransactionalPoolTest.java)，复用 [JimmerTransactionalPool](../quarkus-jimmer-reactive/runtime/src/main/java/io/github/flynndi/jimmer/reactive/quarkus/runtime/JimmerTransactionalPool.java)。流式首读加入事务，同一事务能看到未提交写入，跨数据源拒绝。覆盖成功、映射失败回滚及返回 `Multi`、`Uni<Multi>` 无法覆盖消费的反例。
- [x] **BQ03 事务取消**（90–140 行） 池大小为 1，分别在请求中途取消外层 `Uni`、在流内只取前三行、在读回调到达前触发回滚。记录取消、关闭、框架提交或回滚、下一次借用的顺序。若框架先回滚，验证游标由谁回收、旧回调不会操作新事务。无法证明时暂停开放该场景。
- [x] **BQ04 HTTP 使用边界**（70–110 行） 评估 Quarkus 已有框架 API 是否能把事务覆盖整个返回的 `Multi`，包括 HTTP 断开。可行时补逐行及断连测试。若当前版本仅支持 `Uni` 内部消费，记录限制并保留该用法，禁止把 `@Transactional Multi` 写入示例或由 Jimmer 悄悄开事务。

#### BQ 验收记录

基于 `a756360`。Quarkus 4.0.1、Mutiny 3.3.1、Vert.x 5.2.3，PostgreSQL 真库。继续由 Quarkus 决定事务结果。按下表分段 review，BQ03 分开看事务接线、终止信号与真库时序。

| 任务 | 代码与结论 |
| --- | --- |
| BQ01 | [MutinyTypedRootQuery](../quarkus-jimmer-reactive/runtime/src/main/java/io/github/flynndi/jimmer/reactive/quarkus/MutinyTypedRootQuery.java) 直接适配 Flow，在每次订阅时捕获 EventLoop 上下文。沿用 Mutiny 的 `runSubscriptionOn` 转回该上下文处理请求。同一个上下文直接执行。[跨线程测试](../quarkus-jimmer-reactive/integration-tests-java/src/test/java/io/github/flynndi/jimmer/reactive/quarkus/it/postgres/transaction/TransactionCancellationTest.java) 在无 Vert.x 上下文的线程请求，原始流与 `map` 均先零借用，再依次读取 2、1 行，取消后无终止信号。 |
| BQ02 | [TransactionalPoolTest](../quarkus-jimmer-reactive/integration-tests-java/src/test/java/io/github/flynndi/jimmer/reactive/quarkus/it/postgres/transaction/TransactionalPoolTest.java) 在安全的 duplicated context 上调用 CDI 方法。首条流式查询和后续更新的事务 ID 一致，第二次读能看到未提交写入。另测成功提交、映射失败回滚、跨库拒绝和两个错误的返回类型。 |
| BQ03a | [JimmerTransactionalPool](../quarkus-jimmer-reactive/runtime/src/main/java/io/github/flynndi/jimmer/reactive/quarkus/runtime/JimmerTransactionalPool.java) 在框架持有的物理连接外加一层[事务连接](../quarkus-jimmer-reactive/runtime/src/main/java/io/github/flynndi/jimmer/reactive/quarkus/runtime/JimmerTransactionalConnection.java)。复用 [VertxCursor](../jimmer-reactive-vertx/src/main/java/io/github/flynndi/jimmer/reactive/vertx/VertxCursor.java) 的取消与清理 Stage。需要追加查询时，再通过 `withStreamBatches` 登记核心订阅及其装配完成信号。提交、回滚和连接关闭都要等待清理，仅靠 `beforeCommit` 无法覆盖后两条路径。 |
| BQ03b | [QuerySubscription](../jimmer-reactive-sql/src/main/java/io/github/flynndi/jimmer/reactive/impl/QuerySubscription.java) 区分驱动发出的 EOF 和清理结束。框架先关闭游标时，禁止把半份结果当作成功的完整结果。[独立回归](../jimmer-reactive-sql/src/test/java/io/github/flynndi/jimmer/reactive/impl/QueryStreamLifecycleTest.java) 同时覆盖正常 EOF 和仅清理。 |
| BQ03c | [取消测试](../quarkus-jimmer-reactive/integration-tests-java/src/test/java/io/github/flynndi/jimmer/reactive/quarkus/it/postgres/transaction/TransactionCancellationTest.java) 复用单连接池和独立观察连接。[TrackedPgPool](../quarkus-jimmer-reactive/integration-tests-java/src/test/java/io/github/flynndi/jimmer/reactive/quarkus/it/postgres/support/TrackedPgPool.java) 记录真实读取、关闭确认、事务结果与释放顺序。复用后核对后端 PID，按原 SQL 检查 `pg_cursors` 和 `pg_prepared_statements` 均无残留。 |
| BQ04 | 当前开放上面 `Uni<Long>` 的消费方式。直接返回 `Multi` 时 CDI 代理抛出 `ClassCastException`。返回 `Uni<Multi<T>>` 时外层成功提交，之后再订阅会因没有活动事务而失败。 |

**池大小为 1 时的实测顺序**

| 操作 | 观察结果 |
| --- | --- |
| 流内取前三行，批大小 2 | 读两批 → 上游收到取消 → 关闭游标和语句 → 提交 → 归还 → 同一会话复用。业务得到三行，前面的写入已提交。 |
| 消费第一行时暂停，取消外层 `Uni` | 框架先发起关闭 → 关闭游标和语句 → 物理连接关闭请求触发回滚 → 归还 → 取消传到 `Multi`。前面的写入已回滚。 |
| 首次读取被观察连接的事务锁阻塞，取消外层 `Uni` | 连接仍由本次读取持有。解锁后丢弃迟到行，再按上一行的顺序清理。不触发收集结果的回调。同一上下文的下一笔事务可以提交。 |

**为什么先报类型转换错误**　事务拦截器 `doIntercept` 在 EventLoop 上返回延迟执行的 `Uni`，订阅后才通过 `proceedUni` 调用业务方法。用 `javap -c` 检查本轮 ArC 生成的 `TransactionTestSupport$Boundary_Subclass`，两个方法都先调用 `InvocationContexts.performAroundInvoke`，再按声明的返回类型转换。声明为 `Multi` 时立即在 `checkcast Multi` 失败。[反例测试](../quarkus-jimmer-reactive/integration-tests-java/src/test/java/io/github/flynndi/jimmer/reactive/quarkus/it/postgres/transaction/TransactionalPoolTest.java) 验证业务回调尚未执行。声明为 `Uni<Multi<T>>` 时能通过 `checkcast Uni`，但事务只等待外层发出流对象。只有在 `Uni` 内完成消费，事务才会覆盖实际读取。

**HTTP 边界**　[Quarkus REST 4.0.1 的 PublisherResponseHandler](https://repo.maven.apache.org/maven2/io/quarkus/resteasy/reactive/resteasy-reactive/4.0.1/resteasy-reactive-4.0.1-sources.jar) 能向上游申请数据并在断连时取消订阅。事务拦截器只跟踪 `Uni`，Vert.x 的 `Pool.withTransaction` 也按回调的 `Future` 结束事务。HTTP 写出和断连缺少能覆盖整个行流的现成事务作用域。本轮仅验证 CDI 返回类型和事务内消费，未进行 HTTP 断连或 Native Image 测试。后续框架提供对应作用域后再补断连验收。

**运行结果**　JDK 21、PostgreSQL 17.12。离线测试 487 项，PostgreSQL 真库测试 545 项，合计 1,032 项，零失败、零跳过。`spotlessCheck` 和 `checkDatabaseDependencies` 通过。加强 CDI 反例断言后重跑 Quarkus Java PostgreSQL 组 75 项通过，未重复计数。

### BS · Spring WebFlux 与 Reactor

- [x] **BS01 连接持有**（80–120 行） 优先复用 [SpringConnectionManager](../jimmer-reactive-spring-boot/jimmer-reactive-spring-boot-starter/src/main/java/io/github/flynndi/jimmer/reactive/spring/transaction/SpringConnectionManager.java) 的 `DatabaseClient.inConnection`，回调的 Stage 等待实际流式工作结束。若需 [inConnectionMany](https://docs.spring.io/spring-framework/docs/current/javadoc-api/org/springframework/r2dbc/core/ConnectionAccessor.html)，以它替换该路径的获取逻辑，禁止嵌套借连接。验证同一 factory、连接身份、显式连接与订阅隔离。
- [x] **BS02 事务同步**（90–130 行） 复用 `PendingOperation.beforeCompletion`。手动阻塞测试替身的清理信号，断言 Spring 不会因下游已经取消就提前归还连接。取消在借连接前、执行中和映射失败后均能收尾。
- [x] **BS03 事务与截断**（90–130 行） 在 [SpringTransactionTest](../jimmer-reactive-spring-boot/integration-tests-java/src/test/java/io/github/flynndi/jimmer/reactive/spring/postgres/transaction/SpringTransactionTest.java) 内写入标记，再比较 `tx.transactional(rows.take(3))` 和 `tx.transactional(rows).take(3)`。前者事务看到正常完成，后者收到取消时应回滚。用另一条连接看标记，覆盖声明式 `@Transactional Flux`、完整消费和异常回滚。[Spring 取消语义](https://docs.spring.io/spring-framework/reference/data-access/transaction/programmatic.html#tx-prog-operator-cancel)
- [x] **BS04 WebFlux 断连**（80–120 行） 复用 PG Java HTTP 测试应用。用 NDJSON 分批响应，控制末批尚不可用时已收到首行。主动断开请求，观察事务结束、连接复用和无后续无限读取。HTTP 编解码缓冲与 ORM 测试分开计数。

#### BS 验收记录

基于 `b1d4a03`。Spring Boot 4.2.0、Spring Framework 7.1.0、Reactor 3.9.0、r2dbc-postgresql 1.1.3.RELEASE。只扩展现有测试和共享测试夹具，生产代码、依赖与 H2 示例保持原样。

[SpringConnectionManager](../jimmer-reactive-spring-boot/jimmer-reactive-spring-boot-starter/src/main/java/io/github/flynndi/jimmer/reactive/spring/transaction/SpringConnectionManager.java) 继续调用 `DatabaseClient.inConnection`。行经订阅者逐条交付，回调只返回一个表示驱动读取及清理结束的 `CompletionStage<Void>`。因此不需要为每行打开连接，也无需另建 `inConnectionMany` 执行路径。Spring 自己可以在订阅事务时借连接，Jimmer 的查询在首次正需求到达时才请求执行。

| 任务 | 测试证据 |
| --- | --- |
| BS01 | [连接身份](../jimmer-reactive-spring-boot/integration-tests-java/src/test/java/io/github/flynndi/jimmer/reactive/spring/postgres/transaction/StrictMutationTest.java) 用同一事务中的 `txid_current()` 和 `pg_backend_pid()` 对照显式连接读取前、中、后的身份。另一工厂、同一工厂的另一条手动事务连接均被拒绝。[订阅隔离](../jimmer-reactive-spring-boot/integration-tests-java/src/test/java/io/github/flynndi/jimmer/reactive/spring/postgres/client/ReactorQueryTest.java) 继续验证同一个 Flux 在两笔并发事务中各用自己的会话。 |
| BS02 | [清理时序](../jimmer-reactive-spring-boot/jimmer-reactive-spring-boot-starter/src/test/java/io/github/flynndi/jimmer/reactive/spring/transaction/SpringConnectionManagerTest.java) 在连接到达前取消，迟到连接只关闭一次，零 SQL。执行中取消和 `Result.map` 失败时，手动挂起 `validate(REMOTE)`。放行前事务仍然有效，放行后先回滚再关闭。托管连接和显式连接的操作共享当前事务的一个同步器，全部结束后才能归还连接。 |
| BS03 | [SpringTransactionTest](../jimmer-reactive-spring-boot/integration-tests-java/src/test/java/io/github/flynndi/jimmer/reactive/spring/postgres/transaction/SpringTransactionTest.java) 通过 Spring 代理调用声明式 `Flux`。首行后暂停申请数据，独立连接仍看不到标记。正常读完九行后标记可见，第三行映射失败时标记回滚。下面两种截断均先等单连接池的原会话可复用，再从独立连接检查写入。 |
| BS04 | [BookWebFluxTest](../jimmer-reactive-spring-boot/integration-tests-java/src/test/java/io/github/flynndi/jimmer/reactive/spring/postgres/controller/BookWebFluxTest.java) 复用 Java 示例应用和真实 HTTP 端口。测试专用 NDJSON 接口在事务内先写入标记，按每批 8 行读取。观察连接用 PostgreSQL 事务锁挡住第 9 行，客户端收到前 2 行后断开，服务端收到取消才释放锁。随后同一后端会话可复用，标记已回滚。 |

| 取前三行的位置 | 事务接收到的信号 | 标记写入 |
| --- | --- | --- |
| `tx.transactional(rows.take(3))` | 正常完成 | 提交 |
| `tx.transactional(rows).take(3)` | 取消 | 回滚 |

HTTP 用例通过序列统计 10 万行候选集中的投影求值次数。客户端收到 2 行，数据库求值限制在 8 至 16 行，允许已有一批在途。该范围仅适用于本用例的有参查询、驱动版本、批大小和锁的位置，不代表通用的 HTTP 缓冲或数据库扫描上限。

**运行结果**　JDK 21、PostgreSQL 17.12。离线测试 490 项，PostgreSQL 真库测试 550 项，合计 1,040 项，零失败、零跳过。驱动及 Jackson 的 6 组隔离测试已单独重跑，未重复计数。`spotlessCheck` 与 `checkDatabaseDependencies` 通过。本轮验证 JVM 上的 Java 流式入口，未运行 Native Image 或其他数据库的真库测试。

### BK · Kotlin 调用体验

- [x] **BK01 Kotlin 协程**（80–120 行） `ReactiveKTypedRootQuery.stream` 返回冷 `Flow`，不要求调用处先挂起。先检查现有协程依赖，必要时只在 Kotlin 模块通过版本目录引入 `kotlinx-coroutines-jdk9`。验证桥接的默认请求量，限定缓冲，测试慢收集、`take(3)`、取消及异常。
- [x] **BK02 Mutiny Kotlin**（60–100 行） `MutinyKTypedRootQuery` 按订阅重建查询，返回 `Multi<R & Any>`。沿用 Kotlin 的 `where`、`select`、Fetcher 和联合查询写法，验证 `Uni` 事务内消费和取消。
- [x] **BK03 Reactor Kotlin**（60–100 行） `ReactorKTypedRootQuery` 在当前订阅的客户端上调用 `build(it)`，返回 `Flux`。复用 Java 的事务桥。KSP 模型覆盖投影、可空列、重复订阅和 Context 隔离。
- [x] **BK04 外部连接**（70–100 行） 扩展 [KotlinExternalTransactionTest](../jimmer-reactive-sql-kotlin/src/test/kotlin/io/github/flynndi/jimmer/reactive/kt/postgres/KotlinExternalTransactionTest.kt)。在 `withConnection` 内收集、提前结束和取消子协程，检查作用域结束顺序。泄漏出去的冷流在作用域结束后订阅应报错。

#### BK 验收记录

三种 Kotlin 客户端共用 KSP 模型和投影写法，`stream()` 都无需挂起。下例中的 `bound` 在 `withConnection` 回调内使用，`mutiny` 和 `reactor` 分别在各自框架的事务内消费。

```kotlin
val ids: Flow<Long> = bound.createQuery(Book::class) { select(table.id) }.stream(2)
val firstThree = ids.take(3).toList()

val books: Multi<Book> = mutiny.createQuery(Book::class) { select(table.fetchBy { name() }) }.stream(64)
val titles: Flux<Tuple2<Long, String?>> = reactor.createQuery(Book::class) { select(table.id, table.subtitle) }.stream()
```

| 任务 | 实现与验收 |
| --- | --- |
| BK01a | 仅 Kotlin SQL 模块通过 `implementation` 引入 `kotlinx-coroutines-jdk9`，与现有协程版本对齐。`jdk9` 指 JDK 9 引入的 `java.util.concurrent.Flow` API。`asFlow()` 将 Java 的 `Flow.Publisher` 转为协程冷流。查询构造方式不变，每次收集独立执行。派生和联合查询沿用客户端的默认批大小。 |
| BK01b | [KotlinStreamTest](../jimmer-reactive-sql-kotlin/src/test/kotlin/io/github/flynndi/jimmer/reactive/kt/KotlinStreamTest.kt) 记录实际请求。当前环境下直接调用 `asFlow()` 首次请求 64 行。适配后批大小为 2，暂停在首行时只有一次 `request(2)`，`take(3)` 共请求两批并取消。再次收集重新执行。收集器抛错时保留原异常。 |
| BK02 | [MutinyKTransactionTest](../quarkus-jimmer-reactive/integration-tests-kotlin/src/test/kotlin/io/github/flynndi/jimmer/reactive/quarkus/it/postgres/transaction/MutinyKTransactionTest.kt) 在返回 `Uni` 的事务方法里消费 `Multi`。重复订阅同一个 `unionAll`，每次都在当前 Vert.x 上下文重建两侧的条件和 Fetcher。另一个用例在事务内写入、读到新行后暂停，取消外层 `Uni` 后验证回滚。 |
| BK03 | [ReactorKQueryTest](../jimmer-reactive-spring-boot/integration-tests-kotlin/src/test/kotlin/io/github/flynndi/jimmer/reactive/spring/postgres/client/ReactorKQueryTest.kt) 在不同 Reactor Context 中并发订阅同一个 `Flux`，每次用当前事务的客户端重建查询。各自只读到本事务的未提交修改，两边回滚后再次订阅读到原值。可空 Tuple 列正常保留，根标量为 NULL 时明确报错。 |
| BK04a | [KotlinExternalTransactionTest](../jimmer-reactive-sql-kotlin/src/test/kotlin/io/github/flynndi/jimmer/reactive/kt/postgres/KotlinExternalTransactionTest.kt) 在 PostgreSQL 事务内收集。子协程暂停时同一连接有 1 个命名游标和 1 条命名预处理语句。取消子协程、退出回调后两者均为 0，连接仍可用，调用方回滚成功。作用域外收集泄漏的流会失败。 |
| BK04b | [KotlinStreamTest](../jimmer-reactive-sql-kotlin/src/test/kotlin/io/github/flynndi/jimmer/reactive/kt/KotlinStreamTest.kt) 延迟完成驱动清理，分别取消子协程与整个作用域。业务协程及时停止，`withConnection` 用 `NonCancellable` 保护等待清理结果这一步，确保外部调用方能在游标关闭后再处理连接。 |

**预取范围**　对于正批大小 B，协程桥接默认使用 `buffer(min(B, 128))`，上限取自 `ReactiveJSqlClient.Builder.DEFAULT_BATCH_SIZE`。B 仍原样传给驱动。这里限制的是桥接层向发布者申请的行数，驱动预取和下游自行添加的缓冲要分别计算。协程入口在创建流时校验批大小。Kotlin 的 Mutiny 与 Reactor 入口在订阅时构建查询并校验。三者都在借连接前拒绝非正批大小。

**运行结果**　JDK 21、Kotlin 2.4.21、KSP 2.3.16、PostgreSQL 17.12。重跑离线测试 495 项和 PostgreSQL 真库测试 555 项，共 1,050 项，零失败、零跳过。离线结果含 6 组驱动和 Jackson 隔离测试。`spotlessCheck` 和 `checkDatabaseDependencies` 通过。本轮未运行 Native Image 或其他数据库的真库测试。

### BA · PostgreSQL 发布前验收

- [x] **BA01 两条链路同一组断言**（90–130 行） 每条支持的路径跑 N=0、1、B、B+1、2B、10 万。分别验证全读、暂停恢复、取消、映射失败。记录订阅次数、借还次数、根 SQL 次数、请求/映射/交付行数、驱动拉取与 PG 求值。完整消费顺序与同一有序 SQL 的列表一致。
- [x] **BA02 慢消费者与回收**（80–120 行） 以固定 B 和相同单行宽度增大 N。记录 Jimmer 待处理行数峰值、最大在途读取数和驱动预取上界。池大小 1 重复交错取消和下一次借用，有超时保护。GC 后的堆大小仅作诊断，不用固定 MiB 阈值判定。
- [x] **BA03 文档和回归**（60–100 行） 分框架写清首批支持的数据库、事务要求、NULL、预取、取消和连接占用。补 Java/Kotlin 示例、版本和验收结果。核对 API 对照、APT/KSP、依赖隔离和 PostgreSQL 报告。未跑的 Native、HTTP 或数据库场景标明未验证。

#### BA 验收记录

以 `48eae4b` 为基线。JDK 21、PostgreSQL 17.12、Vert.x 5.2.3、r2dbc-postgresql 1.1.3.RELEASE，默认兼容模式关闭。复用 [PostgresCursorTest](../jimmer-reactive-vertx/src/test/java/io/github/flynndi/jimmer/reactive/vertx/postgres/PostgresCursorTest.java) 的 Vert.x 事务和 [SpringTransactionTest](../jimmer-reactive-spring-boot/integration-tests-java/src/test/java/io/github/flynndi/jimmer/reactive/spring/postgres/transaction/SpringTransactionTest.java) 的 Spring 事务，各用容量为 1 的池。第二个独立连接观察序列，不和被测查询抢槽位。

- **BA01a**　[PostgresStreamTests](../jimmer-reactive-sql/src/testFixtures/java/io/github/flynndi/jimmer/reactive/testing/PostgresStreamTests.java) 用 APT 生成的 `DatabaseItemTable` 选择有序的 bigint ID。带一个绑定参数，用 `id + 0 * nextval(...)` 统计每次投影求值。先执行 `execute()`，再对照流式 SQL、绑定值、结果和顺序。每次订阅独立复位计数。空结果没有可注入的映射故障，0 行和 1 行的取消在需求到达前验证。
- **BA01b**　[StreamMeasurements](../jimmer-reactive-sql/src/testFixtures/java/io/github/flynndi/jimmer/reactive/testing/StreamMeasurements.java) 包装测试的连接管理器与执行器。每次正需求订阅有一借一还、一个根查询、一个驱动订阅。零需求时三者均未启动。下面的拉取次数计 Jimmer 向驱动的 `request` 调用，两种驱动在这一层的结果相同。额外一次请求可以用来确认整批边界处的 EOF。

| 行数 N，B = 128 | 0 | 1 | B | B + 1 | 2B | 100,000 |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 全读的拉取次数 | 1 | 1 | 2 | 2 | 3 | 782 |
| 完整消费的映射、交付和 PG 求值数 | 0 | 1 | 128 | 129 | 256 | 100,000 |

**BA02**　从 128 行到 10 万行，先请求 1 行，暂停后再请求 2 行。每个检查点都等序列值稳定。第 3 行后取消时两边都只映射并交付了 3 行，Vert.x 的 PG 求值数为 3，R2DBC 为 128。若恢复并读完 10 万行，两边共拉取 784 次。直接全读时在第 3 行注入映射异常，两边均尝试映射 3 行、交付 2 行并保留原异常。

每次驱动请求都断言上一批的待交付额度为 0，同时最多一批在途。单批额度峰值 128，单列 Reader 已开始映射但尚未交付的行数峰值 1。下游为核对顺序保存的结果及驱动内部缓冲单独计算。10 万行组连续取消 5 次，等每次事务收尾后再借连接，最终后端 PID 与初始相同。无参 R2DBC 有额外消息预取，边界见 [BR 验收记录](#br-验收记录)。

**BA03**　Java 和 Kotlin 分别沿用[查询入口](#api-和复用边界)和[Kotlin 示例](#bk-验收记录)。Quarkus 在返回 `Uni` 的事务方法内消费 `Multi`，Spring 的声明式事务可返回 `Flux`。两端都需要在消费期间保留事务和连接，不能把 `cancel()` 返回视为已可复用。根 NULL 会失败，可空列用 Tuple 保留。见 [Quarkus 事务](#bq-验收记录)与 [Spring HTTP 断连](#bs-验收记录)。

### BX · 其他数据库的流式交付与预取

勾选表示已完成驱动验收，实际开放范围见[下表](#bx-验收记录)。每项先做 60–110 行驱动探针，再按驱动拆为 80–140 行的接入和回归。要求满足 BP、BA 的请求协议和资源回收约束。取数上界作为驱动实测结果记录。范围沿用[已有数据库清单](DATABASE-TASKS.md)。

- [x] **BX01 MySQL / MariaDB · Vert.x**　从 `ExtendedQueryMySQLCommand` 检查服务端预处理和 `COM_STMT_FETCH`。两种服务器分别测无参、有参、事务、取消和回收。
- [x] **BX02 MySQL · R2DBC**　验证 `useServerPrepareStatement`、无参 SQL 选择和客户端预处理时 `fetchSize` 是否生效。验证取消后驱动排空响应的行为。
- [x] **BX03 MariaDB · R2DBC**　核对 `MariadbStatement.fetchSize` 的空实现与底层读取节流。若无可验证的分批机制，记录限制和负向测试。
- [x] **BX04 SQL Server**　分别验证 Vert.x `ExtendedCursorQueryMSSQLCommandMessage` 收到 16954 时回退直接执行的路径，以及 R2DBC `sp_cursorfetch` 与关闭。分别记录回退时的交付顺序和连接状态。
- [x] **BX05 Oracle**　分别从 Vert.x `OracleCursorQueryCommand` 和 R2DBC `OracleStatementImpl` 检查底层 JDBC 预取、LOB 生命周期与取消。普通行通过后再评估 LOB。
- [x] **BX06 H2**　区分 R2DBC 遍历现有结果与真正按需读取。Quarkus 的 H2 示例验证两个流式重载明确报错，普通查询正常执行。

#### BX 验收记录

下表适用于 `stream()` 与 `stream(batchSize)` 的单条只读查询。两个重载只差批大小。生产代码复用 [VertxReactiveConnection](../jimmer-reactive-vertx/src/main/java/io/github/flynndi/jimmer/reactive/vertx/VertxReactiveConnection.java) 的游标、[R2dbcReactiveConnection](../jimmer-reactive-r2dbc/src/main/java/io/github/flynndi/jimmer/reactive/r2dbc/R2dbcReactiveConnection.java) 的订阅与行快照，以及框架已有的事务管理。没有增加驱动依赖或复制 ORM 的映射流程。

| 数据库 | Vert.x 5.2.3 / Mutiny | R2DBC / Reactor |
| --- | --- | --- |
| PostgreSQL 17.12 | 支持 | 支持，1.1.3.RELEASE |
| MySQL 8.4.13 | 支持 | 1.4.3 取消后仍可能排空结果 |
| MariaDB 11.4.14 | 支持，共用 MySQL 驱动 | 1.4.2 未观察到分批抓取 |
| SQL Server 2022 Developer 16.0.4335.5 | 回退直接执行时按需交付已返回的行 | 1.0.7.RELEASE 多语句大结果回退后可能断连 |
| Oracle Free 26ai | JDBC 预取可超过本次请求量 | 1.3.0 支持普通列，拒绝 BLOB、CLOB、NCLOB |
| H2 内存库 | JDBC 桥不支持流式查询 | 1.1.0.RELEASE 遍历已求值结果 |

**BX01 · Vert.x MySQL 与 MariaDB**　[MySqlBookTestSupport](../jimmer-reactive-vertx/src/test/java/io/github/flynndi/jimmer/reactive/vertx/MySqlBookTestSupport.java) 与 [MySqlDemand](../jimmer-reactive-sql/src/testFixtures/java/io/github/flynndi/jimmer/reactive/testing/MySqlDemand.java) 统计同会话的 `Com_stmt_fetch`、`Com_stmt_reset` 和 `Bytes_sent`。事务中 1 万行的有参、无参查询先读 2 行，再读 1 行并关闭，两库均抓取 2 次、重置 1 次。按 128 行一批读完 BA 的六种规模，抓取次数分别为 1、1、2、2、3、782，顺序与列表一致。三轮取消及 NULL 映射失败后连接可复用。[MariaDbDataSourceTest](../quarkus-jimmer-reactive/integration-tests-java/src/test/java/io/github/flynndi/jimmer/reactive/quarkus/it/mysqlmariadb/MariaDbDataSourceTest.java) 在两个 Quarkus 命名数据源上分别截断和重新订阅。这里验证客户端取数与回收，服务器仍可能为了排序或打开游标物化结果。

**BX02–BX03 · R2DBC MySQL 与 MariaDB**　[MySqlFetchSizeProbe](../jimmer-reactive-r2dbc/src/test/java/io/github/flynndi/jimmer/reactive/r2dbc/MySqlFetchSizeProbe.java) 在事务内设 `fetchSize(8)`，请求 2 行和 1 行后取消。下游只收到 3 行。字节计数包括从查询开始直到取消后原会话完成远程校验并再次读取状态的流量，不能据此推断取消前已有多少行抵达客户端。

- [MySqlFetchSizeTest](../jimmer-reactive-r2dbc/src/test/java/io/github/flynndi/jimmer/reactive/r2dbc/mysql/MySqlFetchSizeTest.java) 的 `useServerPrepareStatement=true` 只让带参数的用例走服务端预处理，无参需要谓词显式选中。首次 BX 原生探针中，两种走游标的用例仍抓取 1,251 次，传输约 804 KB。其余用例没有发起分批抓取，传输约 739 KB。
- [MariaDbFetchSizeTest](../jimmer-reactive-r2dbc/src/test/java/io/github/flynndi/jimmer/reactive/r2dbc/mariadb/MariaDbFetchSizeTest.java) 的客户端预处理、无参和服务端有参均未发出抓取命令，传输约 739–790 KB。服务端预处理对照关闭管线，分离准备与执行。默认管线下曾在取消后复用连接时出现解码错误，该配置未通过回收验收。

**BX04 · SQL Server**　[SqlServerDatabaseTest](../jimmer-reactive-vertx/src/test/java/io/github/flynndi/jimmer/reactive/vertx/sqlserver/SqlServerDatabaseTest.java) 的普通单条查询按请求返回 2 行，[SqlServerCursorTest](../jimmer-reactive-r2dbc/src/test/java/io/github/flynndi/jimmer/reactive/r2dbc/sqlserver/SqlServerCursorTest.java) 观察到 `fetch_buffer_size=8`，正常游标取消后关闭。带序列的 Snapshot 查询可在只交付少量行时完成全部投影求值，这一现象本身不能证明客户端全量缓冲。另用 `SET NOCOUNT ON` 加 SELECT 做多语句负对照。Vert.x 收到 16954 后一次返回 1,000 行，R2DBC 观察到无游标且会话行数已到 10,000。所测单条 SELECT 未复现这个回退。Vert.x 对超量返回的行保留原迭代器，按需求继续交付。R2DBC 1.0.7.RELEASE 在上述多语句大结果暂停后，原生驱动也能复现 `StreamDecoder` 的 `IllegalReferenceCountException` 并关闭连接。取消时若远程校验失败，清理阶段报告异常，不能把连接视为可复用。

**BX05 · Oracle**　[OracleDemand](../jimmer-reactive-sql/src/testFixtures/java/io/github/flynndi/jimmer/reactive/testing/OracleDemand.java) 使用独立会话观察 `NOCACHE` 序列。[OracleCursorTest](../jimmer-reactive-vertx/src/test/java/io/github/flynndi/jimmer/reactive/vertx/oracle/OracleCursorTest.java) 的 Vert.x 连接在 `defaultRowPrefetch=1024` 时只读 1 行，512 行已全部求值。[OracleFetchSizeTest](../jimmer-reactive-r2dbc/src/test/java/io/github/flynndi/jimmer/reactive/r2dbc/oracle/OracleFetchSizeTest.java) 的 R2DBC 有参和无参查询设同一预取参数，N 取 1 万、10 万，B 取 8、128。首次请求前、读 1 行、再读 B 行、取消后复用时，求值数均为 0、B、2B、2B。[OracleStreamTest](../jimmer-reactive-r2dbc/src/test/java/io/github/flynndi/jimmer/reactive/r2dbc/oracle/OracleStreamTest.java) 验证六种规模的有序 ID、提前结束与映射失败。[OracleStarterTest](../jimmer-reactive-spring-boot/jimmer-reactive-spring-boot-starter/src/test/java/io/github/flynndi/jimmer/reactive/spring/oracle/OracleStarterTest.java) 在 Spring 单连接池内写入后从事务外截断，重新查询确认已回滚。

Oracle R2DBC 默认取值会物化大字段。独立驱动配合 ojdbc11 23.6.0.24.10，设 `oracle.jdbc.defaultLobPrefetchSize=1` 后读取临时 BLOB 曾在关闭时报 ORA-17008。流式路径在读取对应列前检查元数据并拒绝 BLOB、CLOB、NCLOB，验证了报错后远程校验、回滚和关闭。空结果不会进入行映射。列表查询不受这项限制。

**BX06 · H2**　[H2DatabaseTest](../jimmer-reactive-r2dbc/src/test/java/io/github/flynndi/jimmer/reactive/r2dbc/h2/H2DatabaseTest.java) 设 `fetchSize(8)`，用 `SYSTEM_RANGE` 在事务中产生 10,000 行。有参和无参两组在只映射 2 行时，下一序列值都已是 10,001。再请求 1 行后取消，累计交付 3 行，同一事务仍可查询。Vert.x JDBC 5.2.3 缺少游标和预编译语句的关闭命令。H2 通过该桥请求流式查询时，连接适配器会在准备语句前拒绝请求。两个重载都不会自动退回列表查询。见 [Quarkus H2 测试](../quarkus-jimmer-reactive/integration-tests-java/src/test/java/io/github/flynndi/jimmer/reactive/quarkus/it/transaction/H2TransactionTest.java)和 [Spring H2 测试](../jimmer-reactive-spring-boot/jimmer-reactive-spring-boot-starter/src/test/java/io/github/flynndi/jimmer/reactive/spring/h2/H2StarterTest.java)。

#### BA 与 BX 回归结果

JDK 21 下重新运行根项目的测试及驱动隔离用例。按本轮 Gradle XML 统计，1,388 个用例全部通过，无跳过。普通测试 466 个，驱动和 Jackson 隔离测试 28 个，PostgreSQL 567 个，MySQL 105 个，MariaDB 64 个，SQL Server 51 个，Oracle 65 个，H2 36 个，跨库 6 个。这是调整流式查询支持范围之前的基线，包含当时的驱动拒绝测试。Java APT、Kotlin KSP 生成物的编译与调用、API 对照、`spotlessCheck` 和 `checkDatabaseDependencies` 均通过。

PostgreSQL 覆盖两框架的 Java 和 Kotlin 流式入口，以及 Spring WebFlux 的 NDJSON 客户端断连与回滚。新增组合的框架流式验收覆盖 Quarkus Java 的 MySQL、MariaDB 和 Spring Java 的 Oracle。尚未逐库验证这些新增组合的 Kotlin 流式调用和 HTTP 断连。本轮未运行 Native Image。

### BF · 追加查询的 Fetcher 与 Resolver

- [x] **BF01a**　Vert.x 分别验证 PostgreSQL、MySQL、MariaDB 的有参和无参游标。暂停后用同一事务读临时表，再续读、取消、复用。
- [x] **BF01b**　R2DBC 分别验证 PostgreSQL 两种兼容模式和 Oracle 普通列。独立会话观察求值，在同一物理连接对比追加语句何时完成。
- [x] **BF02a**　预检关联和临时字段，在发根 SQL 前检查连接能力。[QueryRows](../jimmer-reactive-sql/src/main/java/io/github/flynndi/jimmer/reactive/impl/QueryRows.java) 共用列表查询的装配和 DTO 转换逻辑。
- [x] **BF02b1**　[QuerySubscription](../jimmer-reactive-sql/src/main/java/io/github/flynndi/jimmer/reactive/impl/QuerySubscription.java) 管理一批根行的需求和尾批，装配完成后才会再请求数据。
- [x] **BF02b2**　异步失败和取消后停止后续 SQL，等待驱动关闭与批次收尾。分别验证根 SQL 和追加查询的异常上下文。
- [x] **BF02c1**　[Resolver 用例](../jimmer-reactive-sql/src/test/java/io/github/flynndi/jimmer/reactive/impl/QueryStreamBatchTest.java)覆盖默认值、关联 ID、递归和绑定客户端取消。
- [x] **BF02c2**　[批次生命周期用例](../jimmer-reactive-sql/src/test/java/io/github/flynndi/jimmer/reactive/impl/QueryStreamBatchLifecycleTest.java)覆盖尾批完成、驱动超发和清理竞态。
- [x] **BF02d1**　Vert.x PostgreSQL 验证 DTO 转换、同批去重和逐行请求的 SQL 次数。
- [x] **BF02d2**　MySQL 和 MariaDB 验证一对多关联。Oracle 验证混合投影，PostgreSQL R2DBC 验证执行前拒绝。
- [x] **BF02e**　用单连接池验证 Quarkus 和 Spring 的事务与取消。

#### BF 验收记录

基线 `596e0bc`，JDK 21，版本沿用 [BX 矩阵](#bx-验收记录)。以下范围只涉及需要第二条 SQL 或调用 Resolver 的投影。独立观察会话只用于测试计数，实际装配从头到尾沿用根查询的事务连接。

| 驱动 | 追加查询 | 暂停、续读与取消的证据 |
| --- | --- | --- |
| Vert.x PostgreSQL | 支持 | [PostgresCursorTest](../jimmer-reactive-vertx/src/test/java/io/github/flynndi/jimmer/reactive/vertx/postgres/PostgresCursorTest.java) 读 2 行、查临时表、再读 1 行、再查临时表。每次追加后根游标仍在，序列保持 2 和 3。取消后游标数归零，事务可用。 |
| Vert.x MySQL、MariaDB | 支持 | [MySqlBookTestSupport](../jimmer-reactive-vertx/src/test/java/io/github/flynndi/jimmer/reactive/vertx/MySqlBookTestSupport.java) 交错取 2 行和 1 行、查未提交数据。两库都只有 2 次游标抓取，取消后 1 次重置，同一事务可继续查询。 |
| R2DBC Oracle | 支持普通列 | [OracleFetchSizeTest](../jimmer-reactive-r2dbc/src/test/java/io/github/flynndi/jimmer/reactive/r2dbc/oracle/OracleFetchSizeTest.java) 设 B = 8，先读 1 行或 8 行，再查会话 ID，然后续读 8 行并取消。四组用例的序列值都依次是 8、8、16、16，SID 不变。 |
| R2DBC PostgreSQL | 拒绝追加查询 | [PostgresFetchSizeTest](../jimmer-reactive-r2dbc/src/test/java/io/github/flynndi/jimmer/reactive/r2dbc/postgres/PostgresFetchSizeTest.java) 设 B = 8。读 1 行后提交第二条 SQL，再读 8 行，第二条仍未完成。取消根查询后才收到结果，后端 PID 和事务 ID 相同，根游标数为 0。有参、无参及两种兼容模式结论一致。 |

PostgreSQL R2DBC 仍支持普通流式查询。如果先等关联加载完成才请求下一批，驱动又在等待根查询结束，两条语句就会互相等待。[PostgresOrmTest](../jimmer-reactive-r2dbc/src/test/java/io/github/flynndi/jimmer/reactive/r2dbc/postgres/PostgresOrmTest.java) 用序列验证了需要追加查询的投影在根 SQL 求值前失败。可以改用能在单条 SQL 完成的 JOIN 投影，或用 `execute()`。自定义连接默认关闭此能力。验证过以上条件后，可通过实现 [`streamBatchExecutor()`](../jimmer-reactive-sql/src/main/java/io/github/flynndi/jimmer/reactive/ReactiveConnection.java) 指定恢复批次交付的执行器。Vert.x 会切回连接所属的上下文，Oracle R2DBC 直接在完成线程交付。

#### 批次与查询次数

```java
var node = TreeNodeTable.$;
var fields = TreeNodeFetcher.$.name().parent(TreeNodeFetcher.$.name());
var rows = sql.createQuery(node).orderBy(node.id()).select(node.fetch(fields)).stream(2);
```

只读根列的投影仍逐行交付。需要关联或临时属性时，每次最多申请 `min(当前需求, B)` 行，读满或收到 EOF 后装配。每一行先在同步草稿作用域内读取。批内复用 `AssociationIndex` 去重，沿用 `AssociationLoader` 和 [`resolveTransient`](../jimmer-reactive-sql/src/main/java/io/github/flynndi/jimmer/reactive/impl/ReactiveJSqlClientImpl.java) 的批大小、默认值和目标 ID 处理。[`TransientValues.Path`](../jimmer-reactive-sql/src/main/java/io/github/flynndi/jimmer/reactive/impl/TransientValues.java) 检查递归。最后按原顺序转换 DTO 和 Tuple，再响应下一批需求。批大小限制根行数，单个父对象的子集合仍可能很大。

[PostgresStreamFetchTest](../jimmer-reactive-vertx/src/test/java/io/github/flynndi/jimmer/reactive/vertx/postgres/PostgresStreamFetchTest.java) 的 3 行都指向同一个父对象。一次请求 2 行再读完，共 1 条根 SQL、2 条追加 SQL。逐行请求时共 1 条根 SQL、3 条追加 SQL。`execute()` 一次装配完整结果，只需 1 条追加 SQL。相同 ID 不会为了省查询跨批驻留。下游算子可能改变上游实际看到的需求。

取消后停止交付和后续 SQL，已提交的查询与正在执行的 Resolver 仍须收尾。即使驱动已经报告 EOF，也要等最后一批完成才能结束连接回调。[Quarkus 用例](../quarkus-jimmer-reactive/integration-tests-java/src/test/java/io/github/flynndi/jimmer/reactive/quarkus/it/postgres/provider/ProviderIntegrationTest.java) 在一个事务内截断后重新订阅，按名称注入的 Resolver 在同一池连接查询，回调在工作线程完成后也会在原 Vert.x 上下文交付。[Spring 用例](../jimmer-reactive-spring-boot/jimmer-reactive-spring-boot-starter/src/test/java/io/github/flynndi/jimmer/reactive/spring/oracle/OracleStarterTest.java) 在同一事务读取未提交的父对象，在事务外截断 `Flux` 后验证回滚。[Oracle 组合投影](../jimmer-reactive-r2dbc/src/test/java/io/github/flynndi/jimmer/reactive/r2dbc/oracle/OracleStreamTest.java) 在同一批加载临时字段和父关联。MySQL、MariaDB 另测一对多的空集合和短尾批。

关联加载的 SQL 失败时，异常翻译器保留该语句的 SQL、绑定值和 `LOAD` 用途。根查询与追加查询同时在途时，等两者收尾后按主异常选择 SQL 和参数。即使追加查询晚于根查询失败，根查询的读取异常仍报告 `QUERY`。见[失败场景](../jimmer-reactive-sql/src/test/java/io/github/flynndi/jimmer/reactive/impl/QueryStreamFailureTest.java)。

**事务结束时的装配。** [Quarkus 单连接池测试](../quarkus-jimmer-reactive/integration-tests-java/src/test/java/io/github/flynndi/jimmer/reactive/quarkus/it/postgres/provider/ProviderIntegrationTest.java) 在 Resolver 等待期间取消外层 `Uni`。批大小分别为 1 和 2，单行结果覆盖整批和不足一批的情况。即使游标已经关闭，连接也要等 Resolver 收尾。取消后不再发出追加 SQL 或交付结果。[Spring Oracle 测试](../jimmer-reactive-spring-boot/jimmer-reactive-spring-boot-starter/src/test/java/io/github/flynndi/jimmer/reactive/spring/oracle/OracleStarterTest.java) 使用 `stream(1)` 连续装配 64 行，每批通过绑定客户端查询标签。整个事务只新增一个 Jimmer 同步器。

#### BF 回归结果

在 JDK 21 下重跑 52 个产生 JUnit XML 的任务，共 1,428 个用例，零失败、零跳过。相对 BA、BX 的 1,388 个用例增加 40 个。普通及驱动、Jackson 隔离用例 509 个，PostgreSQL 577 个，MySQL 111 个，MariaDB 67 个，SQL Server 51 个，Oracle 71 个，H2 36 个，两个跨库组合各 3 个。`spotlessCheck` 和 `checkDatabaseDependencies` 通过。

首次回归的 SQL Server 容器在 ARM 主机模拟运行时以退出码 139 结束。重新启动并确认测试库可连接后，最终一轮六库回归全部通过。新增的框架装配场景以 Quarkus Java / PostgreSQL 和 Spring Java / Oracle 为准。已回归原有 Kotlin 及 HTTP 测试，未逐库新增 Kotlin 和 HTTP 断连的关联装配用例，未运行 Native Image。

## 普通流式查询开放后的回归

以 `62d6d8e` 为基线，移除依据预取表现设置的驱动白名单。保留事务、行锁、根元素非空、Oracle R2DBC 大字段及追加查询的校验。驱动的取数差异见[使用指南](BACKPRESSURE.md)。

移除 Vert.x JDBC 桥的 H2 流式分支前，在 JDK 21 下运行 `test integrationTest spotlessCheck checkDatabaseDependencies`，52 个产生 JUnit XML 的任务共 1,436 个用例，零失败、零跳过。包含六种数据库与两个跨库组合。Spring H2 测试验证提前取消后可以在同一事务中重新查询。六个查询入口和两个驱动包的注释已核对打包后的源码，Javadoc 引用检查通过。本轮未运行 Native Image。

移除 Vert.x JDBC 桥的 H2 流式分支后，重跑 Vert.x 单元测试、驱动隔离测试和五库集成测试（567 项）、Quarkus Java 常规测试（21 项）、R2DBC 和 Spring Boot 的 H2 专项（24 项）。共 612 项通过，无失败、无跳过。`spotlessCheck` 通过。

修复事务收尾和流式异常归属后，重跑常规测试、驱动隔离测试、六库及两个跨库组合。首次运行时，SQL Server 模拟容器退出（退出码 139），重建后重跑受影响的两个 Spring 任务通过。按 52 个任务的最终 JUnit XML 统计，1,443 个用例全部通过，无跳过。`spotlessCheck` 和 `checkDatabaseDependencies` 通过。本轮未运行 Native Image。

## 如何验收

从仓库根目录运行。沿用[测试分包规则和测试库](TEST-TASKS.md)及 [PostgreSQL 双数据源说明](QUARKUS-TASKS.md#postgresql-真库测试)。专用测试库为 `test`，Quarkus 双池另需 `inventory`。观察连接独立创建，不能占住被测的单连接池。验收项以本次 JUnit XML 中实际执行的用例为准，编译成功、跳过或没有发现测试均不能勾选。

```bash
# BP / BC / BV / BR
./gradlew :jimmer-reactive-sql:test :jimmer-reactive-vertx:test :jimmer-reactive-r2dbc:test
./gradlew :jimmer-reactive-vertx:postgresTest :jimmer-reactive-r2dbc:postgresTest

# BJ / BQ / BS / BK
./gradlew -p quarkus-jimmer-reactive test postgresTest
./gradlew -p jimmer-reactive-spring-boot test postgresTest
./gradlew :jimmer-reactive-sql-kotlin:test :jimmer-reactive-sql-kotlin:postgresTest

# BA，单独复现 PostgreSQL
./gradlew test postgresTest spotlessCheck checkDatabaseDependencies

# BA / BX / BF，六库及两个跨库组合
./gradlew test integrationTest spotlessCheck checkDatabaseDependencies
```

每轮记录提交、驱动和服务器版本、SQL 是否带参数、事务与兼容模式、B、各检查点计数、连接复用结果及剩余限制。首批交付截至 BA，BX、BF 的完成情况单独列出。
