# 单条只读查询的连接占用优化

**决策（2026-12-19）**　暂缓 OPT01–OPT08。保留现有查询、连接归还和事务处理方式。后续优先研究大结果集的流式读取与背压，单独确定 API 和验收范围。本文记录备选方案，不代表已经实现或启用。

## 为什么暂缓

虚拟线程让同步 JDBC 成为普通 CRUD 的可选方案。Jimmer Reactive 的主要价值在于让 Jimmer 查询和命令直接参与 Quarkus Reactive 和 Spring WebFlux 的事务、上下文与取消处理。单条查询的优化也要保留这些行为。

在 Quarkus 4.0.1、Vert.x 5.2.3 和 PostgreSQL 17.12 下，使用 1,000 条 HTTP 长连接、64 条数据库连接，每次读取 100 行、10 列。六轮共记录 377,736 个 Reactive 请求。按每轮均值等权汇总，得到以下基线。

| 计时区间 | 平均耗时 |
| --- | ---: |
| 取得连接至开始归还 | 8.033 ms |
| 其中，提交查询至收到完整结果 | 8.016 ms |
| 其中，收到完整结果至开始归还 | 0.016 ms |
| 发起归还至归还完成 | 0.004 ms |

在这个负载下，收到结果后仍占用连接的时间约为 **16 µs，占持有时间的 0.2%**。提前归还只能移出其中一部分处理，实体映射仍要执行。这个比例无法直接换算为吞吐量或 P99 改善。两项优化均未做过改造前后的对照测试，池直接执行的额外收益未知。

如果实际业务中的复杂投影、JSON 解码或自定义 `ScalarProvider` 让结果处理明显延长了连接占用，且连接池确实出现排队，再复核本方案。

## 两项方案共用的判定条件

在 [QueryExecution.execute](../jimmer-reactive-sql/src/main/java/io/github/flynndi/jimmer/reactive/impl/QueryExecution.java) 中判定。先校验绑定连接的生命周期，保留 `limit(0)` 短路，再复用查询计划和字段分析结果。避免在通用的 `StatementExecution.select` 上分流，写入的 `RETURNING` 和关联加载也使用这个入口。

首轮实验仅覆盖 Vert.x 原生 PostgreSQL 驱动，且需同时满足以下条件。

- [QueryPlan.isReadOnly](../jimmer-reactive-sql/src/main/java/org/babyfish/jimmer/sql/ast/impl/query/QueryPlan.java) 对原查询返回真，执行目的为 `QUERY`，无锁定语义。
- [QueryRows](../jimmer-reactive-sql/src/main/java/io/github/flynndi/jimmer/reactive/impl/QueryRows.java) 已确认无需关联补查，`FetchTarget.transientFields` 为空。可覆盖简单实体、标量、Tuple、单条 SQL 完成的 DTO 及无缓存的按 ID 查询。
- 未绑定 `withConnection` 连接，无框架事务、缓存、主从路由或自定义 `ReactiveExecutor`。框架在实际执行时确认连接归属。
- 驱动确认结果可离线读取。多语句分页、游标、保存、删除及所有无法确认的场景保持现有路径。只允许在提交 SQL 前选择路径，提交后失败不能切换路径重试。

保持 Java、Kotlin、Mutiny 和 Reactor 的业务 API 不变。SQL 模块不依赖 Vert.x，Quarkus 负责判断事务及数据源归属，Spring R2DBC 保留现有实现。

## 方案一 · 结果就绪后归还连接

当前流程由 [ReactiveConnectionManager](../jimmer-reactive-sql/src/main/java/io/github/flynndi/jimmer/reactive/ReactiveConnectionManager.java) 等待整个查询回调完成，实体映射和 DTO 转换也在连接占用期间执行。

拟将符合条件的查询分为三个步骤。

1. 显式借用连接，沿用方言校验、参数绑定、SQL 日志和执行器，等待驱动返回完整的 `ReactiveResultSet`。
2. 由连接管理器归还本次借用的连接，等待归还完成。调用方或框架持有的连接不参与此流程。
3. 复用 `QueryRows.read(client, plan, result)` 和原有的最终结果转换。继续使用 Jimmer 的 Reader、Fetcher 转换器和 Tuple 构造器。

[VertxReactiveConnection.rows](../jimmer-reactive-vertx/src/main/java/io/github/flynndi/jimmer/reactive/vertx/VertxReactiveConnection.java) 通过 Lambda 持有驱动的 `Row`，部分值在读取列时转换。先验证连接归还并被下一条语句复用后，旧结果中的数值、二进制、数组和 JSON 仍可正确读取。如果需要复制全部列，应重新衡量分配和复制成本。

保持取消信号、异常翻译与连接清理的原有边界。直接在 `executeCancellable` 返回值外追加 `thenApply` 会影响取消传播和映射异常的翻译。排队期间取消应跳过 SQL，在途取消应等驱动结束并只归还一次，归还期间取消应跳过映射。

## 方案二 · 由 Vert.x Pool 直接执行

```java
pool.preparedQuery(sql).execute(tuple)
```

Vert.x 5.2.3 的 [SqlConnectionPool.execute](https://github.com/eclipse-vertx/vertx-sql-client/blob/5.2.3/vertx-sql-client/src/main/java/io/vertx/sqlclient/impl/pool/SqlConnectionPool.java#L211-L263) 仍需申请连接。正常执行完成时，驱动先调用 `lease.recycle()`，随后通知结果回调。它已经包含提前归还的效果，还可能省去显式获取、包装和关闭连接的开销。两项方案作为独立对照，收益不能相加。普通 Pool 直接执行也不会自动开启命令管线化。

池执行应复用占位符渲染、`PostgresParameters`、Tuple 构造和结果转换。保留数据库产品与方言校验，不将 Pool 伪装为单条 `ReactiveConnection`。启用前需解决两项额外风险。

- **事务与多数据源。** Quarkus 4.0.1 的 `TransactionalContextPool.preparedQuery()` 直接调用底层池，绕过 [JimmerTransactionalPool.getConnection](../quarkus-jimmer-reactive/runtime/src/main/java/io/github/flynndi/jimmer/reactive/quarkus/runtime/JimmerTransactionalPool.java) 的事务登记和数据源校验。在订阅执行时检查事务标志和上下文持有的连接。事务内第一条 SELECT 可能尚未取得连接，只检查连接是否为空会误判。
- **排队取消。** 调用 `pool.preparedQuery(sql).execute(tuple)` 后，驱动内部的排队过程对管理器不可见。取消外层 Stage 不能保证阻止后续 SQL。用只有一条连接的池占满连接，提交第二个查询后将它取消，再释放第一条连接，从数据库侧核对第二条 SQL 未执行。若无法保持这个契约，放弃透明切换。

## 暂缓任务

| 编号 | 恢复评估时的验收项 |
| --- | --- |
| OPT01 | 复用现有查询计划判定独立只读查询，验证不符合条件的查询沿用原路径 |
| OPT02 | 在真实 PostgreSQL 上验证归还及复用连接后仍可读取旧结果 |
| OPT03 | 验证显式连接在结果就绪后归还，映射在归还完成后开始 |
| OPT04 | 覆盖取消、释放失败、映射异常、异常翻译、SQL 日志及显式连接归属 |
| OPT05 | 在 Vert.x 适配器中试验池直接执行，对齐参数、结果和方言校验 |
| OPT06 | 扩展 [TransactionalPoolTest](../quarkus-jimmer-reactive/integration-tests-java/src/test/java/io/github/flynndi/jimmer/reactive/quarkus/it/postgres/transaction/TransactionalPoolTest.java)，验证首条 SELECT、回滚及跨数据源拒绝 |
| OPT07 | 对照 [ConnectionCancellationTest](../jimmer-reactive-sql/src/test/java/io/github/flynndi/jimmer/reactive/ConnectionCancellationTest.java)，验证池排队取消及在途清理 |
| OPT08 | 用临时工程对比现有实现、提前归还和池直接执行，记录连接占用、等待、分配、吞吐量与 P99。无需恢复仓库内的压测模块 |

## 后续优先方向 · 数据库流式读取与背压

当前 [Quarkus 查询](QUARKUS-DESIGN.md#查询接口与执行顺序) 和 [Spring 查询](SPRING-BOOT-DESIGN.md) 都先物化完整结果。把现成的列表包装成 `Multi`、`Flux` 或 Kotlin `Flow`，数据库读取量和峰值内存仍然取决于整个结果集。

按[流式查询与背压清单](BACKPRESSURE-TASKS.md)验证下游需求能否控制驱动分批拉取，分别观测请求行数、驱动预取和实际读取批次。慢消费者应有明确的缓冲上限，取消后停止后续拉取、清理游标，并遵守外部事务与连接的归属。游标仍需连接时，不能套用本文的提前归还策略。
