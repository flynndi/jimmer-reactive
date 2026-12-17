# Jimmer Reactive 核心与 Quarkus 任务清单

[架构与事务设计](QUARKUS-DESIGN.md) · [连接与驱动](#连接与驱动) · [基础查询](#基础查询) · [关联加载](#关联加载) · [级联保存](#级联保存) · [扩展覆盖](#扩展覆盖) · [Kotlin 兼容](#kotlin-兼容) · [独立 Quarkus 扩展](#独立-quarkus-扩展) · [下一轮开发任务](#下一轮开发任务) · [验收方法](#验收方法) · [R2DBC 与 Vert.x 数据库适配](DATABASE-TASKS.md) · [响应式测试收敛](TEST-TASKS.md)

Spring Boot 与 R2DBC 的后续任务见 [WebFlux 任务清单](SPRING-BOOT-TASKS.md)，对应 [Spring 设计](SPRING-BOOT-DESIGN.md)。

本清单保留各阶段的实现顺序和 review 记录。含 `-Prequire*` 的命令仅记录迁移前的验收基线，当前命令见[验收方法](#验收方法)。新增能力沿用[纯响应式运行时与命名约束](QUARKUS-DESIGN.md#命名与源码边界)。每个复选框对应一份能独立编译、能跑针对性测试的改动。勾选表示代码和验收证据都已 review。

| 里程碑 | 最后核对的行为 |
| --- | --- |
| C → V | 向真实 PostgreSQL 发出带参数的查询。调用方传入的连接仍可继续使用 |
| Q → R | 从 `ReactiveJSqlClient` 查到 APT 生成的 Book，断言实际 SQL、参数及对象的已加载字段 |
| F | 用原生 Fetcher 读两层树，三条 SQL 用同一连接，结果互不串扰 |
| S | 先取到书店主键再保存图书。第二条失败时，能分别证明回滚、严格拒绝和部分提交 |
| A / P / T / W / D | 逐项扩展已有路径，用固定输入验证查询结果、影响行数和失败后的数据库状态 |
| KT | 分开验证 Kotlin 调用 Java API、KSP 模型与 `ReactiveKSqlClient` 的挂起执行 |
| K | 在独立扩展验证 Mutiny 业务 API 与核心客户端对齐、惰性订阅、声明式事务、资源释放和 Native Image |

## 每轮设计检查

每轮实现、重构和修复都遵守[优先复用 Jimmer 的类与接口](QUARKUS-DESIGN.md#设计约束--优先复用-jimmer-的类与接口)和[命名与源码边界](QUARKUS-DESIGN.md#命名与源码边界)。

1. 开工前对照上游入口、实现类和扩展点，确认可以直接复用的类型与行为。涉及 Quarkus 时同时核对原扩展。
2. 提交前逐一检查新增类型。能复用现有实现的就复用。必须适配的部分沿用上游职责、命名和内部类归属，保留响应式连接、取消和框架事务的生命周期。
3. 在本轮评审说明中列出复用点、必要差异和对应测试。按改动范围核对模型生成、Java 与 Mutiny API 对齐、Kotlin 调用体验及真实数据库行为，再勾选任务。

## 如何控制每次 Review 的大小

- 括号内是**实现与构建配置 + 测试与夹具 = 预计总变更行数**。新增和删除都计入，含手写 SQL、测试模型、快照及新文件。生成源码、构建产物不计入。这里只给预算，实际以本次 diff 为准。
- 你熟悉上游 Jimmer 和 Quarkus，所以按一次要推演的行为划分。普通实现尽量控制在 80–140 行，机械重载最多 180 行。涉及连接归还、草稿解析、写入顺序或回滚时，每次只追一条状态变化，尽量在 120 行内。
- 一项超过 180 行，或需要同时判断两种独立行为，就在动手前拆成 `a/b`。例如 Q02 可先提取原方法并跑查询计划测试，再暴露只读计划并测试。移动大段代码也计入，避免夹带格式化。前三次 review 后按实际反馈调整预算。
- 同节默认从上往下做，节首注明跨节前置条件。中间步骤先用内部类型和可控的 Future 测试，接通后再公开能力。未支持的路径在发 SQL 前明确拒绝，禁止退回 JDBC、`join()`、`get()` 或用线程池包同步调用。

**已完成的基线**包括迁入 `jimmer-reactive-sql`、保留上游包名、统一 JDK 21、版本目录和测试模型分层。Java 和 Kotlin 共用模型分别由各自 SQL 模块的[测试夹具](TEST-TASKS.md#tf-验收记录)提供。本轮覆盖 Java APT、响应式 API 与真实 PostgreSQL。Kotlin 调用 Java 客户端及 KSP 模型生成见 [KT01–KT03](#kotlin-兼容)。

下文的 **SQL 模块** 即 [jimmer-reactive-sql](../jimmer-reactive-sql)，包含 Java 响应式客户端、连接契约、ORM 规则和 SQL 准备代码。它依赖官方 `jimmer-core`。**Vert.x 模块** 即 [jimmer-reactive-vertx](../jimmer-reactive-vertx)，依赖 SQL 模块并对接 Vert.x SQL Client。Java 包与生成模型所需签名保持稳定。

## 连接与驱动

### C · 一次操作的连接归属

从 [连接契约](QUARKUS-DESIGN.md#谁负责获取和释放连接) 开始。连接契约使用 JDK 异步类型及项目的连接与行接口。用测试替身记录获取、工作完成、释放三个事件，测试自己决定 Future 的完成顺序。

- [x] **C01 显式连接归调用方**（40 + 60 = 100 行）\
  客户端定义最小 `ReactiveConnection` 与 `ReactiveConnectionManager.execute(existing, work)`，用 `@Nullable` 标记 `existing`，补测试用 JUnit。SQL 与 Vert.x 模块统一使用 `jimmer-core` 已公开的 `org.jspecify.annotations.Nullable`。传入连接 A，回调收到同一个 A，获取和释放均为 0 次。
- [x] **C02 借来的连接等工作结束再归还**（45 + 55 = 100 行）\
  客户端为无传入连接的分支接入借用和异步释放函数。依次放行工作、释放两个 Future，验证工作未完时不释放，释放未完时对外结果仍未完成。
- [x] **C03 异常时只归还一次**（35 + 65 = 100 行）\
  覆盖获取失败、回调直接抛错、返回失败 Stage。获取失败释放 0 次，其余各 1 次，原始异常可追溯。
- [x] **C04 释放失败保留主因**（25 + 45 = 70 行）\
  工作成功而释放失败时对外报告释放异常。两者都失败时保留工作异常为主因，并可找到释放异常。
- [x] **C05 取消后等待在途操作结束**（40 + 65 = 105 行）\
  定义本次操作可观测的取消信号，停止安排下一步。模拟首条 SQL 仍在执行，确认不会提前归还连接，待驱动完成后只归还一次。驱动是否真正中断另作实测。
- [x] **C06 固定最小查询执行契约**（50 + 50 = 100 行）\
  客户端在 `ReactiveConnection` 定义返回行的 `select` 和事务状态。`ReactiveExecutor` 使用已有连接，负责参数解包、执行观测和异常转换。替身核对连接、SQL、参数顺序和空行集，禁止二次借用。影响行数通道见 W03。

### V · 用真实 PostgreSQL 检查连接契约

接 C06。沿用 [版本目录](../gradle/libs.versions.toml) 中的 Vert.x 版本。此处只验证驱动和连接归属，ORM 查询留给 Q、R。

- [x] **V01 建立真库测试入口**（10 + 75 = 85 行）\
  真库测试通过 `postgresTest` 套件引入版本目录中的 `libs.vertx.pg.client`。W14 另以 `compileOnly` 使用驱动的错误类型。连接本机 PostgreSQL 测试库，运行 `select 1` 并关闭池。普通 `test` 排除真库用例，`postgresTest` 连接失败时直接报错。
- [x] **V02 绑定外部 SqlConnection**（60 + 50 = 110 行）\
  包装调用者的 `SqlConnection`，用 `conn.preparedQuery` 绑定 `$1`。验证数字、字符串和传入 `Tuple` 的 Java null，含明确类型的空参数能往返。原连接仍可继续使用。R04 接入 Jimmer 的空值包装。
- [x] **V03 让连接池负责借还**（45 + 55 = 100 行）\
  把池的获取、释放接到 C02。池大小设为 1，依次执行一次错误 SQL 和一次成功查询，后者应在测试超时前取得连接。
- [x] **V04 识别外部活动事务**（35 + 65 = 100 行）\
  验证 `pool.withTransaction` 内外的 `isTransactionActive()`。在回调内复用传入连接并返回完整 Stage，由调用方回滚，事务外查不到写入的探针行。

## 基础查询

### Q · 只准备 SQL，不访问数据库

可与 V 并行。入口见 [ConfigurableRootQueryImpl](../jimmer-reactive-sql/src/main/java/org/babyfish/jimmer/sql/ast/impl/query/ConfigurableRootQueryImpl.java) 和 [SqlBuilder](../jimmer-reactive-sql/src/main/java/org/babyfish/jimmer/sql/runtime/SqlBuilder.java)。Q01–Q05 只改 SQL，Q06 由 Vert.x 处理参数标记，Q07 在 SQL 模块验证无数据源的构建路径。

- [x] **Q01 固定查询计划的预期输出**（0 + 70 = 70 行）\
  在查询计划测试中给出模型、谓词和 Fetcher，断言 SQL、参数顺序和选择列。[QueryPlanTest](../jimmer-reactive-sql/src/test/java/org/babyfish/jimmer/sql/ast/impl/query/QueryPlanTest.java)
- [x] **Q02 提取查询准备步骤**（60 + 45 = 105 行）\
  将查询准备提取为独立步骤，保留虚拟谓词、全局过滤、JOIN 分析、渲染顺序。Q01 结果不变，单独准备不获取连接。
- [x] **Q03 输出只读查询计划**（60 + 45 = 105 行）\
  SQL 提供窄入口返回 SQL、参数、selections、tupleCreator、purpose 和锁信息。检查空参数值可保留，重复准备不会叠加过滤条件。
- [x] **Q04 记录真正的绑定位置**（45 + 55 = 100 行）\
  在 `SqlBuilder` 中支持按需收集参数位置，独立于格式化开关。字符串、注释和 JSON 运算符中的 `?` 原样保留，并用字符串内的问号验证占位位置。
- [x] **Q05 合并子查询和分页参数**（40 + 60 = 100 行）\
  核对嵌套 builder 拼接后的偏移以及方言追加的 limit、offset。用内外层都有绑定值的例子证明位置数与参数数一致。
- [x] **Q06 生成 PostgreSQL 参数标记**（45 + 60 = 105 行）\
  `SqlBuilder` 和 `BatchSqlBuilder` 记录参数末尾偏移。参照 [jdbcParamIndex](../jimmer-reactive-sql/src/main/java/org/babyfish/jimmer/sql/runtime/PrettySqlAppender.java)，在原 SQL 的 `[prevEnd, end)` 逆向找 `?`，只替换该字符。验证 `?::jsonb` 变为 `$1::jsonb`、两位数编号和字面量。位置缺失、乱序或区间无标记时拒绝执行。
- [x] **Q07 在无数据源环境构建查询**（60 + 60 = 120 行）\
  响应式 Builder 创建实现公开与内部契约的 `ReactiveJSqlClientImpl`，首次实际编解码 JSON 时才解析 Databind。在 Vert.x 消费端复用现有 Book，测试运行类路径排除两代 Databind 和 PG JDBC，不配数据源也能准备查询，真正请求 JSON 编解码时才提示缺依赖。禁止先触发 `JsonCodec.jsonCodec()` 的静态初始化再捕获错误。

### R · 第一条公开的响应式查询

接 C06、V04、Q07。用 [Book](../jimmer-reactive-vertx/src/test/java/io/github/flynndi/jimmer/reactive/vertx/model/Book.java) 的 `long id` 和 `String name` 验证列投影与关联以外的最短查询链。

- [x] **R01 只读内存行**（50 + 45 = 95 行）\
  客户端将通用内存行适配到 Reader，支持 `getInt`、`getLong`、`getString`、列索引和 `wasNull`。验证 0 与 NULL 可区分，R08 的 `select(1)` 经 `IntReader` 读为 Integer。其余读取明确拒绝。
- [x] **R02 复用标量 Reader**（55 + 55 = 110 行）\
  SQL 抽出 `Readers.createReader` 和逐行读取的同步片段供客户端调用。两行连续读取时列号复位，空行集返回空列表，空值与零值可以区分。
- [x] **R03 读取单实体投影**（40 + 65 = 105 行）\
  在 Vert.x 测试中用现有 Book 验证 客户端的 `ObjectReader` 映射。仅选 id 时 name 未加载，加选 name 后可以读取。结果对外可见时已经解析成不可变对象。
- [x] **R04 接通内部查询执行器**（65 + 45 = 110 行）\
  串起计划、借用、执行和映射。执行器在绑定前只将 `DbLiteral.DbNull` 转成 Java null，原计划保留类型，避免提前解包 `DbValue` 跳过转换。验证参数位置、映射失败释放及 `limit(0)` 零借用。
- [x] **R05 拦住隐式二次查询**（30 + 50 = 80 行）\
  对接 `FetcherUtil.hasPostFetchColumns()`。普通字段投影能通过，需要额外加载的关联先明确拒绝，驱动调用次数为 0。F 阶段逐项放开。
- [x] **R06 公开最短查询链**（80 + 50 = 130 行）\
  客户端新增 `ReactiveJSqlClient.createQuery`、`ReactiveMutableRootQuery.where/select` 和 `ReactiveConfigurableRootQuery.execute`。先只支持单个 Selection，返回 `CompletionStage<List<R>>`，查询通过响应式运行时准备，在响应式连接上执行。
- [x] **R07 增加排序与限制**（50 + 50 = 100 行）\
  转发 `orderBy`、`limit`、`offset`，验证从同一已选查询派生两个不同限制时互不改写，`limit(0)` 通过公开 API 短路。
- [x] **R08 独立实现根查询 exists**（35 + 45 = 80 行）\
  复用 `select(1).limit(1)` 构造，返回 `CompletionStage<Boolean>`。空表为 false，有多行时最多读一行，子查询的 `exists()` 仍能作为谓词。
- [x] **R09 编译期检查阻塞入口**（0 + 100 = 100 行）\
  在 Vert.x 消费端用 JDK 编译器分别编译正反例。列表 Stage 和布尔 Stage 编译通过，直接赋给 List、传入 JDBC Connection、调用同步 stream 均因目标 API 不匹配失败。
- [x] **R10 绑定调用者的连接**（40 + 55 = 95 行）\
  客户端为一次回调创建绑定连接的 `ReactiveJSqlClientImpl`，复用根客户端的元数据、过滤器和执行器。原 Client 保持不变，绑定视图连续执行两条查询走同一连接，调用方仍可继续使用和结束事务。
- [x] **R11 在 PostgreSQL 验证 Book 查询**（25 + 95 = 120 行）\
  从 `ReactiveJSqlClient` 在真实 PostgreSQL 上查询 Book，断言 SQL、字符串绑定、空结果、字段加载状态和参数顺序。用转义的百分号、下划线通配符区分字面量与模式匹配。[PostgresBookQueryTest](../jimmer-reactive-vertx/src/test/java/io/github/flynndi/jimmer/reactive/vertx/postgres/PostgresBookQueryTest.java)
- [x] **R12 验证全局过滤和失败路径**（35 + 60 = 95 行）\
  让响应式构建入口使用已有过滤配置。真库验证过滤只生效一次，失败后池可重用。此时再核对应用的运行时依赖只有一份 SQL 实现。

## 关联加载

接 R12。用 [TreeNode](../jimmer-reactive-sql/src/testFixtures/java/org/babyfish/jimmer/sql/model/TreeNode.java) 生成固定的数据树，验证从子到父和从父到子两种方向。[父引用](../jimmer-reactive-vertx/src/test/java/io/github/flynndi/jimmer/reactive/vertx/postgres/PostgresParentFetchTest.java) · [递归子集合](../jimmer-reactive-vertx/src/test/java/io/github/flynndi/jimmer/reactive/vertx/postgres/PostgresTreeFetchTest.java)

**最需要追的状态是根行、待查 ID 和已加载结果。** 全部归一次执行所有。异步间隙保留普通数据和索引，只在同步片段内进入 `Internal.produceList` 等草稿作用域。不能让 `FetcherContext.using` 的同步回调带着未完成的 Future 返回。

- [x] **F01 识别单层多对一**（35 + 50 = 85 行）\
  SQL 提取单个 Fetcher 投影的加载描述，区分已读外键、真正需要子查询的字段和纯转换器。未接通的描述仍由 R05 拦截。
- [x] **F02 收集父节点 ID**（40 + 55 = 95 行）\
  客户端按 `FetcherTask.add` 的语义收集外键并保留根行索引。输入 `[2, null, 2, 9]` 只查 `[2, 9]`，两个引用 2 的位置都保留。
- [x] **F03 准备单批父节点查询**（55 + 50 = 105 行）\
  为待加载的父 ID 生成关联查询计划，用根查询的连接执行。所有外键为空时无第二条 SQL，被过滤的父行使引用成为已加载的 null。
- [x] **F04 回填多对一**（45 + 65 = 110 行）\
  父节点 Stage 完成后同步回填根行，放开此类投影。挂起子查询时根结果仍未完成，完成后两个共享外键的节点都能读到父节点名称。
- [x] **F05 串行分批**（45 + 55 = 100 行）\
  客户端按 batch 大小依次发出查询。5 个 ID、batch 为 2 时分成 2、2、1，同一连接最多一条在途 SQL，第二批失败后第三批不发出。
- [x] **F06 准备一对多查询**（45 + 55 = 100 行）\
  分别处理单父和多父。单父用等值条件，多父保留父 ID 列供分组，子节点按 ID 排序。
- [x] **F07 回填一对多**（45 + 60 = 105 行）\
  按父 ID 分组，恢复原根行顺序，放开单层集合投影。无子节点时得到已加载的空列表，未选择的关联仍未加载。
- [x] **F08 增加递归深度**（50 + 60 = 110 行）\
  参照 `FetcherTask.afterLoad` 在当前批完成后生成下一层任务，携带路径和剩余深度。深度 2 的末层停在已选字段，不能把更深的集合填成空列表。
- [x] **F09 传递字段过滤器**（35 + 60 = 95 行）\
  只接入示例所需的字段排序，复用已有 AST。检查每一层都按子节点 ID 排序，外层排序不泄漏到子查询。
- [x] **F10 在真库复跑两层树**（5 + 90 = 95 行）\
  Vert.x 仅在测试依赖中引入共享模型，运行 `recursiveChildNodes`，配置 `batch(2).depth(2)` 和按 ID 排序。依次查根、父 ID `[1]`、父 ID `[2, 9]`，合计三条 SQL，同一连接。断言两层节点的 ID、兄弟顺序与名称，并检查末层子集合未加载。
- [x] **F11 交错完成两个请求**（0 + 80 = 80 行）\
  同一线程交替推进两个独立查询，后发的先结束，其中一条失败。另一条仍返回自己的树，失败方无残留任务，两个租约各归还一次。
- [x] **F12 在批次之间取消**（25 + 60 = 85 行）\
  接入 C05 的信号。第一批已发出时取消，等待其结束且不再回填或发出下一批。之后的新查询能正常使用池。

## 级联保存

接 F12。通过 [级联保存用例](../jimmer-reactive-vertx/src/test/java/io/github/flynndi/jimmer/reactive/vertx/InsertCascadeTest.java) 验证生成主键、写入顺序与回填。SQL 模块提供纯决策，数据库访问由响应式执行器承担。

[共享 BookStore](../jimmer-reactive-sql/src/testFixtures/java/org/babyfish/jimmer/sql/model/BookStore.java) 用 `UUIDIdGenerator` 在 Java 侧生成主键。这里用独立的 identity 模型，强制第二条 SQL 等待数据库返回第一条的结果。第一条路径限定单行 `INSERT_ONLY`，新书店走显式 `APPEND`。

- [x] **S01 建立两表夹具**（0 + 95 = 95 行）\
  Vert.x 测试包增加 identity 书店、带非空书店外键的图书和隔离 DDL。图书加唯一约束供失败测试使用。原有 APT Book 样例保持不变。
- [x] **S02 解析保存配置**（45 + 45 = 90 行）\
  SQL 从包内保存选项提取只读配置。验证 Client 的 `mutationTransactionRequired` 默认 false，命令 `setTransactionRequired` 显式 true 或 false 都优先。
- [x] **S03 检查当前事务**（45 + 55 = 100 行）\
  客户端在写入前读取绑定连接状态。要求事务但没有活动事务时写入次数为 0，已有事务即使关闭强制检查也沿用原连接。
- [x] **S04 确定插入列**（50 + 50 = 100 行）\
  SQL 从 `Shape`、`PropertyGetter` 提取列和取值顺序。对照未设置的 identity 列、未加载字段和显式 NULL。后者保留绑定位置，沿用 R04 在驱动边界转成 null。
- [x] **S05 渲染单行插入**（60 + 55 = 115 行）\
  SQL 复用 `BatchSqlBuilder` 对单行的渲染决策，对齐 PostgreSQL `INSERT … RETURNING id`。另核对参数位置，避免漏掉与查询不同的 builder 路径。
- [x] **S06 读取数据库生成的 ID**（40 + 55 = 95 行）\
  `INSERT … RETURNING id` 经 `ReactiveExecutor` 调用当前连接的 `select` 行通道。真库插入单条书店，必须恰好返回一个有效主键，零行、多行、空主键用替身验证失败。
- [x] **S07 生成单表保存结果**（45 + 55 = 100 行）\
  同步回填 ID 并组装 `SimpleSaveResult`。原对象未被修改，修改后的对象含 ID，书店影响 1 行，未选字段不触发回查。
- [x] **S08 公开单条保存命令**（65 + 55 = 120 行）\
  客户端公开 `saveCommand(entity)` 和显式 `save(entity, mode, associatedMode)`，共用 S03 检查并返回 Stage。只允许已验证的插入形状，其他模式在首写前拒绝。补同步返回值编译反例。无模式重载见 W17。
- [x] **S09 区分已有和新建的书店**（45 + 55 = 100 行）\
  只提取前置多对一决策。ID-only 书店直接给外键，完整新书店先安排插入。遇到不支持的后置关联时两表均不写。
- [x] **S10 按主键依赖串行写入**（50 + 65 = 115 行）\
  让图书插入等待书店 ID，放开 S09 支持的关联。挂起书店返回值时只有一条 SQL，完成后图书参数含该 ID，两条 SQL 使用同一连接。
- [x] **S11 合并级联结果**（30 + 60 = 90 行）\
  真库保存一本带新书店的书。返回对象含两个新 ID，外键等于书店 ID，两表各影响 1 行，总计 2 行，无额外 SELECT。
- [x] **S12 证明外层事务整体回滚**（0 + 75 = 75 行）\
  在 `pool.withTransaction` 中制造第二条唯一键冲突，让失败传到最外层。事务结束后用独立连接按本次业务键查询，两表新增均为 0。
- [x] **S13 证明无事务时可能部分提交**（0 + 65 = 65 行）\
  使用相同失败数据，关闭强制事务检查。独立连接能读到新增书店，图书新增为 0。另断言严格模式在第一条写入前失败，书店也未新增。
- [x] **S14 证明提交由调用方决定**（0 + 65 = 65 行）\
  在外部事务中依次保存、查询、主动抛错。事务内能读到新图书，外部回滚后查不到。即使命令显式设为 false，也不能逃离该事务。

## 扩展覆盖

S14 通过后再扩大公开 API。下列各组可分开推进，组内按顺序。每项只承诺列出的场景，未覆盖的上游变体继续保留显式限制。先看一条最小成功用例，再看查询或写入边界上的反例。

### A · 查询 API 与类型隔离

- [x] **A01 单结果语义**（45 + 60 = 105 行）\
  对照 `TypedRootQuery` 增加 `fetchOne` 和 `fetchOneOrNull`。未设置 limit 时取至多两行，已有显式上限时沿用。核对空结果、单行和重复行的处理。
- [x] **A02 首行语义**（35 + 45 = 80 行）\
  增加 `fetchFirst` 和 `fetchFirstOrNull`。未设置 limit 时加 `limit(1)`，保留已有的 0 或 5 等显式限制。多行输入也只返回首行。
- [x] **A03 二列投影**（60 + 55 = 115 行）\
  先接 `Tuple2` 的读取与返回类型。交换两列验证读取顺序，含空值时保留位置。所有重载共用 R04 的执行器。
- [x] **A04 三至五列投影**（95 + 45 = 140 行）\
  对照 [RootSelectable](../jimmer-reactive-sql/src/main/java/org/babyfish/jimmer/sql/ast/query/selectable/RootSelectable.java) 转发三个重载。分别编译具体泛型赋值，验证五列结果末列。
- [x] **A05 六至九列投影**（115 + 45 = 160 行）\
  同样扩到 `Tuple9`。核对第六至第九列的顺序和类型，检查新增实现中没有复制查询执行逻辑。
- [x] **A06 自定义 TupleMapper**（50 + 55 = 105 行）\
  传递 `tupleCreator`，用自定义结果类型检查映射次数和异常传播。包含关联时，转换只能看到已完成加载的数据。
- [x] **A07 DTO 投影**（40 + 65 = 105 行）\
  用现有生成的 View 验证 `FetcherUtil.convert`。纯转换不增加 SQL，带关联时等 F07 回填完成再转换，列表顺序不变。
- [x] **A08 分组与去重**（45 + 50 = 95 行）\
  转发 `distinct`、`groupBy`、`having` 和 `selectCount`。用重复书名的数据验证分组列、聚合过滤参数及计数结果。
- [x] **A09 受限 reselect 回调**（55 + 55 = 110 行）\
  只把响应式查询视图交给回调。编译反例证明无法取回同步根查询或调用 JDBC 终结方法。
- [x] **A10 审计 Specification 入口**（35 + 55 = 90 行）\
  检查回调能否取得同步 Client、根查询或 Connection。先用编译测试固定允许的谓词构造范围，有泄漏就保留该入口关闭并记录具体签名。
- [x] **A11 合并查询准备**（55 + 55 = 110 行）\
  SQL 从 `MergedTypedRootQueryImpl` 共享合并计划。先对比两个带绑定值的分支，验证第二个分支的参数编号接续第一个。
- [x] **A12 接通 union 与 unionAll**（55 + 55 = 110 行）\
  客户端只接受响应式分支，校验选择列兼容性。重复记录分别去重和保留，整个合并只执行一次。
- [x] **A13 按 ID 查询单个实体**（45 + 60 = 105 行）\
  提供 `findById(Class, id)` 和 Fetcher 重载，Client 委托给 `getEntities()`。缺失或被过滤的实体返回 null。用已知部门和员工验证根用户过滤、逻辑删除和关联过滤。保存回查另见 W13。[PostgresIdQueryTest](../jimmer-reactive-vertx/src/test/java/io/github/flynndi/jimmer/reactive/vertx/postgres/PostgresIdQueryTest.java)
- [x] **A14 批量按 ID 查询**（40 + 55 = 95 行）\
  `findByIds` 复用 A13 的过滤规则。空集合不发 SQL，重复 ID 去重，缺失实体不补空位。检查单 ID 等值条件、多 ID 集合条件和非法 ID 类型。

### P · 分页和锁定

P01–P06 已完成。JDK 21 下运行 `./gradlew clean build -PrequirePostgres`，SQL 模块 367 项、Vert.x 模块 118 项全部通过，后者含 PostgreSQL 17.12 真库用例 34 项。无失败或跳过。

- **P01** 查看普通查询与分组、去重查询的计数计划，以及关联过滤器在先计数再取数时的结果。[QueryPlan](../jimmer-reactive-sql/src/main/java/org/babyfish/jimmer/sql/ast/impl/query/QueryPlan.java) · [PostgresFilterTest](../jimmer-reactive-vertx/src/test/java/io/github/flynndi/jimmer/reactive/vertx/postgres/PostgresFilterTest.java)
- **P02–P04** 查看同连接分页、取消计数后的归还、尾页反向偏移和 Slice 的多取一行判定。[ReactivePages](../jimmer-reactive-sql/src/main/java/io/github/flynndi/jimmer/reactive/impl/ReactivePages.java) · [PostgresPageTest](../jimmer-reactive-vertx/src/test/java/io/github/flynndi/jimmer/reactive/vertx/postgres/PostgresPageTest.java) · [PostgresBookQueryTest](../jimmer-reactive-vertx/src/test/java/io/github/flynndi/jimmer/reactive/vertx/postgres/PostgresBookQueryTest.java)
- **P05–P06** 查看自定义页工厂的编译边界，以及普通查询和分页查询在外层事务结束前的锁冲突。[ReactiveQueryCompilationTest](../jimmer-reactive-vertx/src/test/java/io/github/flynndi/jimmer/reactive/vertx/ReactiveQueryCompilationTest.java) · [PostgresLockTest](../jimmer-reactive-vertx/src/test/java/io/github/flynndi/jimmer/reactive/vertx/postgres/PostgresLockTest.java)

- [x] **P01 无限制计数**（45 + 55 = 100 行）\
  对照 `fetchUnlimitedCount` 去掉不应参与计数的排序、limit、offset。覆盖已有分页的查询，确保不修改原查询。
- [x] **P02 标准页**（50 + 60 = 110 行）\
  同一连接顺序执行 count 和数据查询。按固定数据集核对空页、越界页和普通页的 SQL 条数与总数。
- [x] **P03 尾页反向排序**（45 + 50 = 95 行）\
  将反向偏移计算与异步执行分离。最后一页不足整页时，断言按指定顺序返回的 ID 和实际条数。
- [x] **P04 Slice**（45 + 50 = 95 行）\
  按上游 `fetchSlice` 判定前后页，覆盖刚好满页和多一条的边界。日志中不出现 count。
- [x] **P05 分页回调隔离**（40 + 50 = 90 行）\
  自定义页工厂只拿行和分页元数据。编译反例禁止经 `PageSource.getSqlClient()` 取回 JDBC Client。
- [x] **P06 锁定查询**（35 + 70 = 105 行）\
  `FOR UPDATE` 绑定写连接。真库用两条独立连接和有界锁等待验证，外层事务结束前竞争写受阻，结束后可以写入。

### T · PostgreSQL 类型

每项走一次真实的参数绑定和结果读取。SQL 保留类型元数据，Vert.x 处理驱动表示。遇到需要 JDBC Connection 的转换器时明确拒绝，避免在事件循环执行 JDBC。

- [x] **T01 有类型的 NULL**（45 + 55 = 100 行）\
  在 R04 已处理普通 NULL 的基础上验证需要显式类型的绑定。区分未绑定、SQL NULL 和空字符串，验证类型后缀、索引及后续参数的位置不变。
- [x] **T02 UUID**（35 + 45 = 80 行）\
  以 UUID 主键查一行，比较驱动返回值和实体属性，覆盖可空关联外键。
- [x] **T03 时间**（40 + 55 = 95 行）\
  比对一个本地时间与一个带时区时间。固定数据库会话时区，断言时刻和小数秒精度。
- [x] **T04 数组**（50 + 55 = 105 行）\
  验证一种 PostgreSQL 数组的 NULL、空数组和多元素往返，全程不调用 `Connection.createArrayOf`。验证根查询及全局过滤器 `id.in(...)` 产生的 `TypedList` 能转换为 Vert.x 接受的数组。关联加载当前使用标量绑定，恢复 `= any(?)` 前须复测属性转换、复合主键和 IN 分段。
- [x] **T05 JSONB**（50 + 60 = 110 行）\
  为 Vert.x PG 提供不依赖 `PGobject` 的方言或 JSON 适配，覆盖驱动的 JSON 值、双向转换和未知类型读取。在无 PG JDBC 的运行时验证对象往返、SQL NULL、JSON null 和问号运算符，不得抛 `NoClassDefFoundError`。
- [x] **T06 标量转换**（40 + 55 = 95 行）\
  接入一组已有 `ScalarProvider` 的双向转换。核对只转换一次，并让转换失败保留属性信息。
- [x] **T07 固定 JDK 21 的 ResultSet 适配基类**（接口方法逐项实现，机械代码单独 review）\
  SQL 模块将包私有的 [AbstractResultSet.java](../jimmer-reactive-sql/src/main/java/io/github/flynndi/jimmer/reactive/impl/AbstractResultSet.java) 作为普通 Java 源码维护。基类为 JDK 21 的 `ResultSet` 方法提供默认拒绝实现，`MemoryResultSet` 覆盖 T01–T06 用到的读取方法。
- [x] **T08 替换内存行的动态代理**（60 + 55 = 115 行）\
  `MemoryResultSet` 继承基类，直接覆盖游标、按索引读取及 `wasNull` 等已支持的方法，移除 `InvocationHandler`。复跑 R01–R03 和 T01–T06，覆盖 NULL、列索引、参数化读取与不支持的重载。用大结果集对比吞吐和分配量，区分代理分发引入的装箱与驱动自身的对象值。

用 JDK 21 和独立的 PostgreSQL 17.12 执行 `./gradlew clean build -PrequirePostgres`，501 项测试通过，其中 47 项使用真库，跳过 0 项。

T06 可分三次 review。先看 Builder 将类型级和属性级注册交给 `ScalarProviderManager`，再看 `ComparisonPredicates` 和 `Literals` 如何避免在判空、绑定范围上下界时重复调用 `toSql`，最后看 `ReaderManager` 如何保留读值失败的属性和原因。真库测试分别断言原始列值、转换次数、返回的实体值与异常链。[注册入口](../jimmer-reactive-sql/src/main/java/io/github/flynndi/jimmer/reactive/impl/ReactiveJSqlClientBuilder.java) · [谓词绑定](../jimmer-reactive-sql/src/main/java/org/babyfish/jimmer/sql/ast/impl/render/ComparisonPredicates.java) · [转换测试](../jimmer-reactive-vertx/src/test/java/io/github/flynndi/jimmer/reactive/vertx/postgres/PostgresScalarProviderTest.java)

时间测试覆盖生成表的时间属性和 `Expression.value(instant)`。上游 0.12.6 的 `Expression.temporal()` 未注册对应工厂，直接调用会在构造 DSL 时抛出 `Unknown factory type`。[工厂入口](../jimmer-reactive-sql/src/main/java/org/babyfish/jimmer/sql/ast/impl/ExpressionFactories.java) · [时间往返用例](../jimmer-reactive-vertx/src/test/java/io/github/flynndi/jimmer/reactive/vertx/postgres/PostgresScalarTypeTest.java)

T08 在 Apple M1 Pro、Zulu JDK 21.0.11、Vert.x 5.2.3 和 PostgreSQL 17.12 上测量了读列成本。每个 JVM 先取回 15 万行 `bigint / integer / text`，对同一批驱动行预热 24 遍、计时 36 遍。下表为 5 个 JVM 的中位数，分配量取当前线程的分配字节数差值。三种路径的校验和相同。数据库执行、网络传输、驱动解码和实体构造在计时范围之外。

| 已物化行的读取路径 | 百万行/秒 | 新分配字节/行 |
| --- | ---: | ---: |
| 直接读取 Vert.x Row | 281.25 | < 0.001 |
| `55b8988` 的动态代理 | 13.53 | 111.98 |
| 静态 `MemoryResultSet` | 272.22 | < 0.001 |

### W · 保存能力

- [x] **W01 按 ID 预查**（45 + 55 = 100 行）\
  提取 `SaveMode` 下单个 ID 的存在性查询，接入同一连接。分别核对命中与未命中的下一步决策。
- [x] **W02 按 Key 预查**（50 + 60 = 110 行）\
  先支持一个非空自然键。命中时回填已有 ID，同一个请求内不能重复插入。未命中继续既有插入路径。
- [x] **W03 执行受影响行数命令**（45 + 55 = 100 行）\
  `ReactiveConnection.update` 返回影响行数，`ReactiveExecutor` 复用原连接调用。验证一行、零行和数据库异常，保持 C03 的释放规则。带 `RETURNING` 的行结果仍走 S06。
- [x] **W04 按 ID 更新单表**（50 + 55 = 105 行）\
  仅更新已加载的标量字段。显式 null 能清空值，未加载字段不出现在 SET 中，未命中时核对影响行数及最终数据。
- [x] **W05 乐观锁**（45 + 60 = 105 行）\
  增加 version 条件和成功后的版本回填。旧版本命中 0 行时保留原版本并返回上游同类异常。
- [x] **W06 准备原生 Upsert**（55 + 55 = 110 行）\
  SQL 只提取 PostgreSQL 单表、单一冲突键的计划。检查冲突列、更新列、绑定顺序和返回列。
- [x] **W07 执行原生 Upsert**（45 + 65 = 110 行）\
  用同一自然键先插入再冲突更新。两个结果指向同一 ID，真库最终只有一行，分别断言插入、更新的影响行数。
- [x] **W08 同形批处理**（50 + 55 = 105 行）\
  显式主键和生成主键均按 `Shape` 拆批。每组复用一个 SQL 模板和参数映射器，每个输入保留独立的绑定值和结果位置。
- [x] **W09 批量生成主键**（50 + 60 = 110 行）\
  仅放开可以可靠匹配返回行与输入项的形状。真库验证不同输入各自取回正确 ID，返回数量异常时立即失败。
- [x] **W10 批量保存入口**（55 + 60 = 115 行）\
  接入响应式批量命令，按已有形状拆批并还原输入顺序。混合两种列集，核对逐项结果、总行数和单连接约束。
- [x] **W11 后置一对多追加**（45 + 55 = 100 行）\
  父行 ID 可用后才写子行。验证两个子项的外键一致，第二项失败时不安排后续操作。
- [x] **W12 解除关联**（45 + 60 = 105 行）\
  只增加一种允许置空的外键解除策略。比较旧集合和新集合，仅移除差异项，未加载集合保持原样。
- [x] **W13 保存后按 Fetcher 回查**（40 + 55 = 95 行）\
  在短生命周期的 Draft 上复用 `SaveShapeMatcher` 的字段匹配和裁剪规则。覆盖目标投影且可确定可见性时直接返回，需要补读则在原连接按 `forSaveCommandFetch` 回查。与普通 A13 对照，只有保存回查忽略根用户过滤器，逻辑删除、关联过滤仍生效。
- [x] **W14 映射数据库异常**（40 + 55 = 95 行）\
  客户端默认启用转换，单条和批量命令继承配置并可独立覆盖。从 PostgreSQL 唯一键冲突保留 SQLState、约束名和原始异常。失效事务内不盲目追加调查 SQL。
- [x] **W15 保存点恢复**（45 + 65 = 110 行）\
  在外部事务内显式建立保存点，失败后先回退再执行下一条探针查询。无保存点支持时不得报告已经恢复，也不得替外层提交。
- [x] **W16 冲突调查**（40 + 55 = 95 行）\
  在 W15 已恢复的连接上使用 Jimmer 查询 AST 读业务表，按主键和已加载的单列自然键最多调查一次。排除更新目标自身。只关联能够唯一确认的重复模型键，调查失败仍保留首次数据库错误。
- [x] **W17 默认保存快捷方法**（35 + 60 = 95 行）\
  依赖 W07。`save(entity)` 委托默认命令执行，沿用上游的 `UPSERT` 和关联 `REPLACE`。同一键连续保存覆盖插入与更新，不支持的关联形状在首写前拒绝，禁止降级为 `INSERT_ONLY` 或 `APPEND`。

对应的实现与回归用例可分四组 review。

| 任务 | 核对点 | Java / PostgreSQL 用例 |
| --- | --- | --- |
| W01–W07、W17 | 主键和普通自然键预查、唯一键原生 Upsert、显式 null、版本冲突及默认保存模式 | [单表保存](../jimmer-reactive-vertx/src/test/java/io/github/flynndi/jimmer/reactive/vertx/postgres/PostgresScalarSaveTest.java)、[必填引用](../jimmer-reactive-vertx/src/test/java/io/github/flynndi/jimmer/reactive/vertx/RequiredReferenceSaveTest.java)、[影响行数](../jimmer-reactive-vertx/src/test/java/io/github/flynndi/jimmer/reactive/vertx/postgres/VertxReactiveConnectionTest.java) |
| W08–W10 | 不同列集、按输入顺序匹配 ID、驱动返回异常、调用方事务回滚 | [批量保存](../jimmer-reactive-vertx/src/test/java/io/github/flynndi/jimmer/reactive/vertx/postgres/PostgresBatchSaveTest.java) |
| W11–W13 | 父子写入顺序、并发替换、内存投影与同连接回查，以及保存和普通查询的过滤差异 | [集合写入](../jimmer-reactive-vertx/src/test/java/io/github/flynndi/jimmer/reactive/vertx/postgres/PostgresChildSaveTest.java)、[结果投影](../jimmer-reactive-vertx/src/test/java/io/github/flynndi/jimmer/reactive/vertx/postgres/PostgresSaveFetcherTest.java)、[逻辑删除可见性](../jimmer-reactive-sql/src/test/java/io/github/flynndi/jimmer/reactive/impl/SaveResultVisibilityTest.java) |
| W14–W16 | 验证开关继承与覆盖、SQLState、事务恢复、逻辑键歧义和调查本身失败 | [数据库冲突](../jimmer-reactive-vertx/src/test/java/io/github/flynndi/jimmer/reactive/vertx/postgres/PostgresConflictTest.java)、[命令配置与事务](../jimmer-reactive-vertx/src/test/java/io/github/flynndi/jimmer/reactive/vertx/postgres/PostgresSaveTransactionTest.java)、[可选驱动](../jimmer-reactive-vertx/src/test/java/io/github/flynndi/jimmer/reactive/vertx/OptionalPostgresDriverTest.java) |

### D · 直接 DML 与事务触发器

依赖 W03。在 PostgreSQL 初始化最小实体表，用独立连接检查直接 UPDATE 的可见性和行数。

- [x] **D01 提取直接 UPDATE 计划**（50 + 55 = 105 行）\
  仅支持无事务触发器的单表更新。对照 SET 和 WHERE 的参数顺序，不支持的模式提前拒绝。
- [x] **D02 接入直接 UPDATE**（50 + 55 = 105 行）\
  公开响应式更新命令，复用事务检查和 W03。验证零行、多行及同步终结方法编译反例。
- [x] **D03 单表物理 DELETE**（50 + 55 = 105 行）\
  覆盖无级联、无删除监听器的形状。后续生成器接入补充了叶子实体的逻辑删除。核对过滤条件、影响行数和事务回滚。
- [x] **D04 事务触发器读取旧值**（45 + 55 = 100 行）\
  先在内部计划中按过滤条件读取旧行并固定 ID 集合。无匹配行时无后续写入，仍不对外开放不完整的触发器路径。
- [x] **D05 更新后读取新值**（50 + 60 = 110 行）\
  在同一事务连接上按 D04 的 ID 更新并重读。比较变更前后对象，任一步骤失败都不发送成功事件。
- [x] **D06 交付事务内变更事件**（45 + 60 = 105 行）\
  只放开已验证的单表 UPDATE。用固定变更验证事件数量、顺序和回调异常传播，区分事务内事件与提交成功通知。

| 任务 | 实现 | Review 时可对照的用例 |
| --- | --- | --- |
| D01–D02 | [UPDATE 赋值和计划](../jimmer-reactive-sql/src/main/java/org/babyfish/jimmer/sql/ast/impl/mutation/UpdatePlan.java)、[共享谓词渲染](../jimmer-reactive-sql/src/main/java/org/babyfish/jimmer/sql/ast/impl/mutation/MutationQuerySupport.java) | [列间赋值、绑定顺序、外键和行数](../jimmer-reactive-vertx/src/test/java/io/github/flynndi/jimmer/reactive/vertx/postgres/PostgresDirectUpdateTest.java)、[APT 和终结方法的编译边界](../jimmer-reactive-vertx/src/test/java/io/github/flynndi/jimmer/reactive/vertx/ReactiveQueryCompilationTest.java) |
| D03 | [DELETE 命令与解关联检查](../jimmer-reactive-sql/src/main/java/io/github/flynndi/jimmer/reactive/impl/ReactiveMutableDeleteImpl.java) | [过滤、借用连接、外键和回滚](../jimmer-reactive-vertx/src/test/java/io/github/flynndi/jimmer/reactive/vertx/postgres/PostgresDeleteTest.java) |
| D04–D06 | [锁定旧行、回读与事件交付](../jimmer-reactive-sql/src/main/java/io/github/flynndi/jimmer/reactive/impl/ReactiveMutationTrigger.java) | [快照后并发插入、事务可见性、事件顺序、监听器异常](../jimmer-reactive-vertx/src/test/java/io/github/flynndi/jimmer/reactive/vertx/postgres/PostgresUpdateTriggerTest.java)、[SQL 失败与取消](../jimmer-reactive-vertx/src/test/java/io/github/flynndi/jimmer/reactive/vertx/postgres/PostgresUpdateTriggerFailureTest.java)、[数组值比较](../jimmer-reactive-vertx/src/test/java/io/github/flynndi/jimmer/reactive/vertx/postgres/PostgresArrayTest.java) |

## Kotlin 兼容

[设计与目标 API](QUARKUS-DESIGN.md#kotlin-兼容计划) 分三步验收。KT01 验证 Kotlin 调用 Java 入口，KT02–KT03 验证独立消费端的依赖和 KSP 模型。KT04 起接入纯 Kotlin 查询和协程。KT 与独立 Quarkus 扩展的 K 编号互不依赖。

- [x] **KT01 用 Kotlin 调用 Java 客户端**（30 + 55 = 85 行）\
  Kotlin 使用 APT 生成的 Java `BookTable.$` 按书名计数，将 `execute()` 赋给 `CompletionStage<List<Long>>`。用可控连接核对 SQL、绑定值、等待状态及最终结果。[互操作测试](../jimmer-reactive-sql/src/test/kotlin/io/github/flynndi/jimmer/reactive/KotlinJavaClientTest.kt)
- [x] **KT02 检查 KSP 消费端依赖**（45 + 45 = 90 行）\
  Kotlin 适配模块使用 Kotlin 2.1.20、KSP 2.1.20-2.0.0 和 Jimmer 0.12.6。构建检查 `main`、`testFixtures` 和 `test` 各自的编译和运行类路径，要求排除官方 `jimmer-sql`，且 `AbstractTypedTable.class` 的唯一提供方为本项目的 SQL 模块。[类路径检查](../jimmer-reactive-sql-kotlin/build.gradle.kts)
- [x] **KT03 编译纯 Kotlin 模型**（20 + 75 = 95 行）\
  KSP 从 Kotlin `Book` 生成 Draft、属性表达式和 Fetcher。测试编译三种属性的表达式类型并检查 Fetcher 字段集，验证读取未加载的 `subtitle` 抛出 `UnloadedException`，显式赋 null 后可读且已加载。[模型](../jimmer-reactive-sql-kotlin/src/testFixtures/kotlin/io/github/flynndi/jimmer/reactive/kt/model/Book.kt) · [模型测试](../jimmer-reactive-sql-kotlin/src/test/kotlin/io/github/flynndi/jimmer/reactive/kt/model/KotlinBookModelTest.kt)
- [x] **KT04 用实体元数据准备查询**（65 + 55 = 120 行）\
  通过 `Book::class` 和 `ImmutableType` 构造根查询，复用官方 Kotlin 表和谓词。可控连接断言单列投影、SQL 和绑定值，PostgreSQL 验证可空字段读回。[协程与查询测试](../jimmer-reactive-sql-kotlin/src/test/kotlin/io/github/flynndi/jimmer/reactive/kt/KotlinCoroutineQueryTest.kt) · [真库测试](../jimmer-reactive-sql-kotlin/src/test/kotlin/io/github/flynndi/jimmer/reactive/kt/postgres/PostgresKotlinQueryTest.kt)
- [x] **KT04a 恢复隐式子查询使用的 JVM 签名**（约 100 行）\
  内部运行时使用 `ReactiveJSqlClientImplementor`。为官方 Kotlin 字节码保留旧名 `JSqlClientImplementor`，用 `javap -s` 核对子查询调用的旧返回类型桥接方法和旧参数构造器。表达式渲染和变量绑定所用的兼容入口见[设计说明](QUARKUS-DESIGN.md#kotlin-dsl-的二进制兼容性)。在排除官方 Java SQL 的 KSP 消费端，`table.books { … }` 生成的相关 EXISTS 查询通过 SQL、参数和 PostgreSQL 结果断言。[子查询测试](../jimmer-reactive-sql-kotlin/src/test/kotlin/io/github/flynndi/jimmer/reactive/kt/KotlinSubQueryTest.kt)
- [x] **KT04b 验证 KSpecification 子查询**（30 + 60 = 90 行）\
  DSL 复用 `KSpecificationArgs.subQueries` 构造关联到父表的子查询。根语句有非空 `StatementContext`，因此上游工厂调用接收父语句的构造器。保留 A10 的谓词边界，编译反例覆盖直接传入任意 `KSpecification`。[二进制兼容设计](QUARKUS-DESIGN.md#kotlin-dsl-的二进制兼容性)
- [x] **KT05 接通协程查询**（65 + 55 = 120 行）\
  可选模块 `jimmer-reactive-sql-kotlin` 通过 `ReactiveKSqlClient.executeQuery` 执行并挂起等待结果。覆盖驱动等待、恢复、异常传播，协程依赖留在适配器。[客户端](../jimmer-reactive-sql-kotlin/src/main/kotlin/io/github/flynndi/jimmer/reactive/kt/ReactiveKSqlClient.kt)
- [x] **KT06 验证 Kotlin 类型边界**（25 + 65 = 90 行）\
  真实 Kotlin 编译器接受 `List<String?>`，并在预期源码行拒绝将可空列赋给 `List<String>`、从普通函数调用挂起查询、调用同步终结方法、传入 JDBC 连接以及传入任意 Specification。[编译用例](../jimmer-reactive-sql-kotlin/src/test/kotlin/io/github/flynndi/jimmer/reactive/kt/KotlinQueryCompilationTest.kt)
- [x] **KT07 对照纯 Kotlin 关联排序**（45 + 75 = 120 行）\
  用 KSP 生成的 TreeNode Fetcher 在 PostgreSQL 上递归加载两层子集合。字段回调将默认的 ID 升序改为降序，断言三条 SQL 的绑定值、同一连接、两层顺序和末层未加载状态。[测试](../jimmer-reactive-sql-kotlin/src/test/kotlin/io/github/flynndi/jimmer/reactive/kt/postgres/PostgresKotlinTreeFetchTest.kt)
- [x] **KT07a 验证 Fetcher 字段过滤中的子查询**（25 + 60 = 85 行）\
  通过官方 Kotlin 字段 DSL 构造相关子查询。带谓词的字段在发出关联 SQL 前报错，递归深度为零时在借连接前报错。[测试](../jimmer-reactive-sql-kotlin/src/test/kotlin/io/github/flynndi/jimmer/reactive/kt/KotlinFieldFilterTest.kt)
- [x] **KT08 验证协程取消**（30 + 70 = 100 行）\
  在首批关联查询等待驱动时取消协程，断言当前批结果不再映射，后续批次停止，驱动完成后自借连接恰好归还一次。[测试](../jimmer-reactive-sql-kotlin/src/test/kotlin/io/github/flynndi/jimmer/reactive/kt/KotlinFetchCancellationTest.kt)
- [x] **KT09 验证外部事务与挂起恢复**（35 + 75 = 110 行）\
  通过 `withConnection` 在调用方开启的 PostgreSQL 事务中读取未提交行。回调内的子协程挂起、恢复后仍可读取，绑定客户端在回调结束后失效。回调成功或失败后均由调用方决定何时回滚和关闭连接。[测试](../jimmer-reactive-sql-kotlin/src/test/kotlin/io/github/flynndi/jimmer/reactive/kt/postgres/KotlinExternalTransactionTest.kt)
- [x] **KT10 按 ID 查询**（35 + 55 = 90 行）\
  为实体 `KClass` 和 `Fetcher` 提供可空的挂起查询。用同一个 Book 用户过滤器分别验证根实体、书店下的关联集合，以及缺失 ID，与 Java 客户端对照。[测试](../jimmer-reactive-sql-kotlin/src/test/kotlin/io/github/flynndi/jimmer/reactive/kt/postgres/PostgresKotlinEntitiesTest.kt)
- [x] **KT11 保存单个实体**（35 + 65 = 100 行）\
  在调用方事务中用 Kotlin 保存 KSP 实体，再通过 Java 按业务键更新同一行。核对 `SimpleSaveResult`、数据库生成的 ID、事务内回读及回滚后的查询结果。[测试](../jimmer-reactive-sql-kotlin/src/test/kotlin/io/github/flynndi/jimmer/reactive/kt/postgres/PostgresKotlinEntitiesTest.kt)

## Provider 与事务缓存评审

| 改动 | 评审入口与断言 |
| --- | --- |
| Provider 和实例解析 | [Builder](../jimmer-reactive-sql/src/main/java/io/github/flynndi/jimmer/reactive/ReactiveJSqlClient.java) 的三个 setter、[公共 SPI](../jimmer-reactive-sql/src/main/java/io/github/flynndi/jimmer/reactive/di/ReactiveStrategyProvider.java) 的 class/ref 查找、[GeneratorManager](../jimmer-reactive-sql/src/main/java/org/babyfish/jimmer/sql/GeneratorManager.java) 的类型检查和按客户端缓存。 |
| 主键与逻辑删除 | [PostgreSQL 生成器用例](../jimmer-reactive-vertx/src/test/java/io/github/flynndi/jimmer/reactive/vertx/postgres/PostgresGeneratorProviderTest.java) 覆盖自然键冲突返回原 ID、单条/批量 UUID、父子插入和软删除值。 |
| 批量临时字段 | [Resolver 测试](../jimmer-reactive-vertx/src/test/java/io/github/flynndi/jimmer/reactive/vertx/postgres/PostgresTransientResolverTest.java) 检查同一事务上的嵌套查询、关联 ID 和回填。[作用域测试](../jimmer-reactive-vertx/src/test/java/io/github/flynndi/jimmer/reactive/vertx/TransientResolverScopeTest.java) 检查异常、循环、取消与连接归还。 |
| 事务缓存核心 | [操作器](../jimmer-reactive-sql/src/main/java/io/github/flynndi/jimmer/reactive/cache/ReactiveTransactionCacheOperator.java) 的记录、加锁、清理、确认流程。[PostgreSQL 测试](../jimmer-reactive-vertx/src/test/java/io/github/flynndi/jimmer/reactive/vertx/postgres/PostgresTransactionCacheOperatorTest.java) 验证回滚、双消费者及失败重放。 |
| Quarkus 装配与消费 | [CDI 选择](../quarkus-jimmer-reactive/runtime/src/main/java/io/github/flynndi/jimmer/reactive/quarkus/runtime/di/JimmerProviderBeans.java) 和[定时消费](../quarkus-jimmer-reactive/runtime/src/main/java/io/github/flynndi/jimmer/reactive/quarkus/runtime/cache/ReactiveCacheFlusherImpl.java) 按数据源装配。[集成测试](../quarkus-jimmer-reactive/integration-tests-java/src/test/java/io/github/flynndi/jimmer/reactive/quarkus/it/postgres/provider/ProviderIntegrationTest.java) 从默认和具名客户端验证实际写入与缓存重试。 |

## 独立 Quarkus 扩展

Quarkus 接入位于同仓的 `quarkus-jimmer-reactive` 扩展，使用 runtime、deployment、integration-tests-java 和 integration-tests-kotlin 四个子项目和[Quarkus 4.0.1 验证基线](QUARKUS-DESIGN.md#quarkus-事务原型)。SQL 和 Vert.x 驱动模块继续独立使用，现有 `quarkus-jimmer` 负责 JDBC。

- [x] **K01 建立扩展骨架**（80 + 40 = 120 行）\
  扩展包含 runtime、deployment 和最小应用启动测试。引入响应式事务，PG 驱动由测试应用选择。检查启动依赖中只有一份 SQL 实现。
  [扩展描述](../quarkus-jimmer-reactive/runtime/src/main/resources/META-INF/quarkus-extension.yaml) · [无驱动启动](../quarkus-jimmer-reactive/deployment/src/test/java/io/github/flynndi/jimmer/reactive/quarkus/deployment/NoDriverTest.java)
- [x] **K02 注入 Client**（50 + 50 = 100 行）\
  为默认及命名 PostgreSQL 池分别注册客户端，并按数据源应用 [ORM 配置](QUARKUS-DESIGN.md#quarkus-接入)。覆盖仅命名池、客户端停用、连接池停用和构建期开关。两个活动库用相同主键读取不同数据，分别断言配置。事务内禁止跨库另见 K13。[双库用例](../quarkus-jimmer-reactive/integration-tests-java/src/test/java/io/github/flynndi/jimmer/reactive/quarkus/it/postgres/config/MultipleDataSourcesTest.java) · [配置覆盖用例](../quarkus-jimmer-reactive/integration-tests-java/src/test/java/io/github/flynndi/jimmer/reactive/quarkus/it/postgres/config/ReactiveConfigTest.java)
  [客户端注册](../quarkus-jimmer-reactive/deployment/src/main/java/io/github/flynndi/jimmer/reactive/quarkus/deployment/JimmerReactiveProcessor.java) · [池的所有权和实体发现](../quarkus-jimmer-reactive/integration-tests-java/src/test/java/io/github/flynndi/jimmer/reactive/quarkus/it/postgres/client/ReactiveClientTest.java) · [严格事务与回滚](../quarkus-jimmer-reactive/integration-tests-java/src/test/java/io/github/flynndi/jimmer/reactive/quarkus/it/postgres/transaction/MutationTransactionTest.java)
  K02 配置改动可按以下顺序独立 review。
  1. **数据源注册与启停。** 从 [Processor](../quarkus-jimmer-reactive/deployment/src/main/java/io/github/flynndi/jimmer/reactive/quarkus/deployment/JimmerReactiveProcessor.java) 跟到 [Creator](../quarkus-jimmer-reactive/runtime/src/main/java/io/github/flynndi/jimmer/reactive/quarkus/runtime/ReactiveSqlClientCreator.java)，核对每个客户端使用同名池和配置。
  2. **元数据与分页。** [元数据策略测试](../jimmer-reactive-sql/src/test/java/org/babyfish/jimmer/sql/ast/impl/query/ClientMetadataStrategiesTest.java) 核对映射和软删除过滤，[PostgreSQL 分页测试](../jimmer-reactive-vertx/src/test/java/io/github/flynndi/jimmer/reactive/vertx/postgres/PostgresPageTest.java) 核对深分页和倒序优化。
  3. **保存关联。** [写入配置测试](../jimmer-reactive-vertx/src/test/java/io/github/flynndi/jimmer/reactive/vertx/postgres/PostgresMutationConfigTest.java) 覆盖目标 ID、默认解关联动作和跨父转移。[叶子删除测试](../jimmer-reactive-vertx/src/test/java/io/github/flynndi/jimmer/reactive/vertx/postgres/PostgresDissociationDeleteTest.java) 对照 FK 策略、命令 JOIN 上限、实际行数和回滚。
  4. **SQL 日志与校验。** [配置覆盖测试](../quarkus-jimmer-reactive/integration-tests-java/src/test/java/io/github/flynndi/jimmer/reactive/quarkus/it/postgres/config/ReactiveConfigTest.java) 从 CDI 注入的客户端写入、查询并捕获日志，[无效配置测试](../quarkus-jimmer-reactive/deployment/src/test/java/io/github/flynndi/jimmer/reactive/quarkus/deployment/InvalidDataSourceConfigTest.java) 检查启动时同时列出的多个数据源错误键。
- [x] **K03 适配惰性查询**（45 + 55 = 100 行）\
  默认及命名数据源均可注入 [MutinyJSqlClient](../quarkus-jimmer-reactive/runtime/src/main/java/io/github/flynndi/jimmer/reactive/quarkus/MutinyJSqlClient.java)。构建 Uni 时不借连接，同一 Uni 的两次并发订阅各自执行查询。[订阅测试](../quarkus-jimmer-reactive/integration-tests-java/src/test/java/io/github/flynndi/jimmer/reactive/quarkus/it/mutiny/MutinySubscriptionTest.java) · [双库路由](../quarkus-jimmer-reactive/integration-tests-java/src/test/java/io/github/flynndi/jimmer/reactive/quarkus/it/postgres/config/MultipleDataSourcesTest.java)
- [x] **K04 适配惰性保存**（40 + 55 = 95 行）\
  `save(entity)` 在订阅时执行。`chain` 只在保存成功后发起 `findById`，保存失败时查询次数为零。[订阅测试](../quarkus-jimmer-reactive/integration-tests-java/src/test/java/io/github/flynndi/jimmer/reactive/quarkus/it/mutiny/MutinySubscriptionTest.java) · [PostgreSQL 保存后回读](../quarkus-jimmer-reactive/integration-tests-java/src/test/java/io/github/flynndi/jimmer/reactive/quarkus/it/postgres/client/MutinyPostgresTest.java)

### Mutiny 业务 API 对齐

接 K04，在 K05 前完成。K03–K04 已验证惰性订阅；这一组让业务代码只用 Mutiny 客户端即可完成相同操作，后续事务用例可以直接使用最终的公开 API。[设计约束](QUARKUS-DESIGN.md#mutinyjsqlclient-的订阅语义) · [核心客户端接口](../jimmer-reactive-sql/src/main/java/io/github/flynndi/jimmer/reactive/ReactiveJSqlClient.java)

- [x] **K04a 根查询与子查询**（85 + 45 = 130 行）\
  开放 `createQuery`、`where`、排序、分组、`having`、`exists` 和单项 `select(...).execute()`，保留构造方法的重载和链式返回类型。`createSubQuery` 复用现有类型。用同一个查询 Uni 交错完成两次订阅，验证结果独立。
- [x] **K04b 投影重载**（105 + 40 = 145 行）\
  补齐 `selectCount`、Tuple2 至 Tuple9 和 `TupleMapper`。用 APT 模型编译类型化投影，并在 PostgreSQL 回读一条多列结果。
- [x] **K04c 单行与组合查询**（70 + 50 = 120 行）\
  对齐 `fetchOne`、`fetchFirst` 及其可空版本，验证空集和多行的行为。接入 `union`、`unionAll`、`reselect`，让组合结果和重新选择投影的回调都能继续使用 Mutiny API。
- [x] **K04d 分页与锁**（75 + 55 = 130 行）\
  补齐 `limit`、`offset`、`distinct`、倒序优化和 `forUpdate` 的重载，以及 `fetchUnlimitedCount`、`fetchPage`、`fetchSlice`。验证自定义分页工厂能取得数据与总数，在显式事务里核对锁模式。
- [x] **K04e 实体入口与单条保存命令**（75 + 50 = 125 行）\
  提供 `getEntities()` 和 `saveCommand`，让客户端已有的按 ID 查询和保存方法复用该实体入口。命令支持核心的全部选项及 `execute(fetcher)`，验证返回实体的已加载字段。
- [x] **K04f 批量保存**（55 + 50 = 105 行）\
  在客户端和实体入口补齐 `saveEntities`、`saveEntitiesCommand`。保留批量保存选项，断言配置命令时零 SQL、订阅后返回的 `BatchSaveResult` 中每个输入都有对应结果。
- [x] **K04g 直接更新、删除与触发器**（75 + 50 = 125 行）\
  对齐 `createUpdate`、`createDelete` 的条件、赋值重载和删除模式，`execute()` 返回 `Uni<Integer>`。通过 `getTriggers()` 注册现有监听器，沿用核心的事件行为，核对写入结果及影响行数。
- [x] **K04h 显式连接作用域**（45 + 65 = 110 行）\
  `withConnection` 接受返回 Uni 的工作回调，向其传入绑定的 Mutiny 客户端。测试覆盖回调成功、失败和取消，核对在途工作、回调外失效及外部连接的归属。
- [x] **K04i 公开 API 对照检查**（0 + 100 = 100 行）\
  从 `ReactiveJSqlClient` 的公开实例方法递归核对实体、查询、组合查询和写命令的方法名、重载与返回类型，新增未对齐的业务方法时测试应指出具体签名。用只注入 `MutinyJSqlClient` 的业务代码编译并运行分页、批量保存和显式连接回调。Builder 沿用核心配置。

验收用例按 review 顺序分为四组。

1. 查询、投影与分页见 [MutinyQueryTest](../quarkus-jimmer-reactive/integration-tests-java/src/test/java/io/github/flynndi/jimmer/reactive/quarkus/it/postgres/client/MutinyQueryTest.java)，同一查询的并发订阅见 [MutinySubscriptionTest](../quarkus-jimmer-reactive/integration-tests-java/src/test/java/io/github/flynndi/jimmer/reactive/quarkus/it/mutiny/MutinySubscriptionTest.java)，交错组合共享查询的并发 SQL 准备见 [MergedQueryPlanTest](../jimmer-reactive-sql/src/test/java/org/babyfish/jimmer/sql/ast/impl/query/MergedQueryPlanTest.java)。
2. 单条及批量保存、直接 DML 和事务事件见 [MutinyMutationTest](../quarkus-jimmer-reactive/integration-tests-java/src/test/java/io/github/flynndi/jimmer/reactive/quarkus/it/postgres/client/MutinyMutationTest.java)。
3. 显式连接的成功、失败、取消与订阅上下文见 [MutinyConnectionScopeTest](../quarkus-jimmer-reactive/integration-tests-java/src/test/java/io/github/flynndi/jimmer/reactive/quarkus/it/mutiny/MutinyConnectionScopeTest.java)。
4. 核心接口及其查询、命令的签名检查见 [MutinyApiParityTest](../quarkus-jimmer-reactive/integration-tests-java/src/test/java/io/github/flynndi/jimmer/reactive/quarkus/it/mutiny/MutinyApiParityTest.java)。扩展保留已有的 Stage 回调桥接入口，业务可全程直接调用 Mutiny DSL。

### 框架事务与 Native Image

- [x] **K05 接入事务包装池**（50 + 55 = 105 行）\
  通过事务池借到连接后在连接上执行 SQL。PostgreSQL 用例核对同一事务 ID，以及外层回滚后 Jimmer 写入和直接用池写入的可见性。[事务池](../quarkus-jimmer-reactive/runtime/src/main/java/io/github/flynndi/jimmer/reactive/quarkus/runtime/JimmerTransactionalPool.java) · [双库回归](../quarkus-jimmer-reactive/integration-tests-java/src/test/java/io/github/flynndi/jimmer/reactive/quarkus/it/postgres/transaction/TransactionalPoolTest.java)
- [x] **K06 注册并清理事务资源**（50 + 60 = 110 行）\
  验证启用时可解析 Jimmer 的后备 `ReactiveResource`，在同一 duplicated context 上检查成功、失败和取消后的上下文清理。[资源实现](../quarkus-jimmer-reactive/runtime/src/main/java/io/github/flynndi/jimmer/reactive/quarkus/runtime/JimmerReactiveResource.java) · [生命周期测试](../quarkus-jimmer-reactive/integration-tests-java/src/test/java/io/github/flynndi/jimmer/reactive/quarkus/it/postgres/transaction/ReactiveResourceTest.java)
- [x] **K07 验证嵌套 REQUIRED**（0 + 115 = 115 行）\
  两个 CDI Bean 各写一行，内层读到外层记录，且 PostgreSQL 后端 PID 和事务 ID 一致。外层提交后，独立连接读到两行。Worker 上调用外层代理、再到安全 EventLoop 订阅时，严格模式拒绝首写，表中仍为零行。[嵌套事务测试](../quarkus-jimmer-reactive/integration-tests-java/src/test/java/io/github/flynndi/jimmer/reactive/quarkus/it/postgres/transaction/NestedTransactionTest.java)
- [x] **K08 验证外层回滚**（0 + 70 = 70 行）\
  内层成功返回后让外层失败，调用方收到原异常，独立连接查不到两行。在同一 duplicated context 随即执行下一笔嵌套事务，观察连接只读到新提交的两行。[回滚与恢复测试](../quarkus-jimmer-reactive/integration-tests-java/src/test/java/io/github/flynndi/jimmer/reactive/quarkus/it/postgres/transaction/NestedTransactionTest.java)
- [x] **K09 验证回滚规则**（0 + 70 = 70 行）\
  对同一个带 `@Rollback(false)` 的受检异常，分别验证默认提交和方法级 `rollbackOn` 回滚。运行时异常匹配 `rollbackOn` 时回滚，同时匹配 `dontRollbackOn` 时提交。四笔事务均核对原异常和独立连接看到的数据。[回滚规则测试](../quarkus-jimmer-reactive/integration-tests-java/src/test/java/io/github/flynndi/jimmer/reactive/quarkus/it/postgres/transaction/TransactionRollbackRulesTest.java)
- [x] **K10 验证语句完成后取消**（0 + 70 = 70 行）\
  在两行写完、下一段 Uni 等待时取消订阅。观察连接查到空表，同一上下文用大小为 1 的池在原 PostgreSQL 会话上提交下一笔事务。[取消测试](../quarkus-jimmer-reactive/integration-tests-java/src/test/java/io/github/flynndi/jimmer/reactive/quarkus/it/postgres/transaction/TransactionCancellationTest.java)
- [x] **K11 验证语句执行中取消**（30 + 80 = 110 行）\
  观察连接持表锁，`pg_blocking_pids` 确认首条 INSERT 已在等待。在原上下文取消后该语句仍在等锁，解锁后序列恰好递增一次，两行均未提交，后续写入回调未执行。单连接池可在相同后端会话提交下一笔事务。[锁等待和取消测试](../quarkus-jimmer-reactive/integration-tests-java/src/test/java/io/github/flynndi/jimmer/reactive/quarkus/it/postgres/transaction/TransactionCancellationTest.java)
- [x] **K12 验证并发事务隔离**（0 + 85 = 85 行）\
  两个独立的 duplicated context 同时写入，各自只读到自己的行。第三条连接在两笔事务都打开时、以及一笔回滚后均读到空表，另一笔提交后只读到已提交行。[并发事务测试](../quarkus-jimmer-reactive/integration-tests-java/src/test/java/io/github/flynndi/jimmer/reactive/quarkus/it/postgres/transaction/ConcurrentTransactionTest.java)
- [x] **K13 拒绝事务内跨库**（45 + 60 = 105 行）\
  随 K05 前置验收：Quarkus 的事务连接按上下文共享，首次借用时需要记录数据源身份。第二个库在发 SQL 前被拒绝；外层写入回滚后，同一上下文可以在命名库开启并提交新事务。[PostgreSQL 双库用例](../quarkus-jimmer-reactive/integration-tests-java/src/test/java/io/github/flynndi/jimmer/reactive/quarkus/it/postgres/transaction/TransactionalPoolTest.java)
- [x] **K14 检查资源冲突**（35 + 60 = 95 行）\
  在 ArC 构建期按拦截器的 `@Default ReactiveResource` 解析规则检查。低优先级备用资源可共存。普通 Bean 覆盖 Jimmer 或同优先级产生歧义时，构建失败并指出冲突资源。[资源选择](../quarkus-jimmer-reactive/deployment/src/main/java/io/github/flynndi/jimmer/reactive/quarkus/deployment/JimmerReactiveProcessor.java) · [优先级](../quarkus-jimmer-reactive/deployment/src/test/java/io/github/flynndi/jimmer/reactive/quarkus/deployment/TransactionResourcePriorityTest.java) · [覆盖](../quarkus-jimmer-reactive/deployment/src/test/java/io/github/flynndi/jimmer/reactive/quarkus/deployment/TransactionResourceOverrideTest.java) · [歧义](../quarkus-jimmer-reactive/deployment/src/test/java/io/github/flynndi/jimmer/reactive/quarkus/deployment/TransactionResourceAmbiguityTest.java)
- [x] **K15 Native Image 冒烟验证**（50 + 65 = 115 行）\
  JDK 21 编译的集成应用已用 GraalVM 25 构建为 macOS arm64 可执行文件。连接 PostgreSQL 17.12 后，在同一事务保存 APT 实体并查询读回，主动失败后由独立连接确认回滚。静态内存读行沿用 T08。[冒烟入口](../quarkus-jimmer-reactive/native-smoke/src/main/java/io/github/flynndi/jimmer/reactive/quarkus/it/smoke/NativeSmoke.java) · [构建和运行命令](#quarkus-native-image-冒烟)

## 下一轮开发任务

对照[旧扩展与响应式实现的差异](QUARKUS-DESIGN.md#与旧-quarkus-扩展的能力对照)，本轮从应用实际使用的入口验收。已有的三个 Provider、事务缓存失效和框架事务都沿用现有实现。已完成的任务以勾选标记。行数用于控制单次 review，遇到新增的依赖行为时，先按[拆分规则](#如何控制每次-review-的大小)追加子项。

**第一轮先看 L01、L02、L02a、L03。** 两个库各有 ID 为 7 的书，默认库书名为 `Catalog`，inventory 库为 `Stock`。从 CDI 注入两个 `MutinyKSqlClient`，调用相同的 `findById(Book::class, 7L)`，应分别读到这两个书名。第二轮 DI01–DI05 再验证同库共享配置、跨库过滤器隔离。L04–L06 覆盖停用、外部事务和原生构建，作为语言接入的最终验收。

| 评审顺序 | 任务 | 这一组结束时可以验证什么 |
| --- | --- | --- |
| 先接通 Quarkus | [L 语言与客户端](#l-语言与客户端注册) → [DI 策略装配](#di-按数据源装配应用策略) | 一个数据源只构建一个底层客户端，Kotlin、Java 和 Mutiny 通过同一套配置访问它 |
| 补齐用户扩展点 | [H 生命周期与保存回调](#h-生命周期与保存回调) · [B 客户端策略](#b-客户端策略) | 观察回调顺序、命中的策略、实际绑定值和失败后的数据库状态 |
| 补齐实体操作 | [E 实体查询](#e-实体查询) → [M 关联表](#m-关联表操作) → [X 实体删除](#x-实体删除) | 实体与关联命令有明确的返回值，级联删除能回滚并按表计数 |
| 验证事件和缓存 | [G 变更事件](#g-变更事件) → [RC 查询缓存](#rc-查询缓存与事务失效) | 观察旧值和新值、过滤器隔离、回滚及并发失效 |
| 按前置条件并行 | [DB 结构校验](#db-postgresql-结构校验) · [QX 查询扩展](#qx-派生表与集合写入) · [KD Kotlin DSL](#kd-kotlin-查询与命令-dsl) → [MK Kotlin Uni](#mk-kotlin-的-uni-入口) → [KC Quarkus 协程](#kc-quarkus-协程接入) | 各自以启动结果、数据库行集、订阅时机验收 |
| 另行定范围 | [可选集成](#可选集成与迁移边界) | 记录旧扩展的外围能力、启用条件与第一项可验证的行为 |

**公开入口的验收。** 新公开的 Java 业务方法同一项补齐 Mutiny 入口和 [MutinyApiParityTest](../quarkus-jimmer-reactive/integration-tests-java/src/test/java/io/github/flynndi/jimmer/reactive/quarkus/it/mutiny/MutinyApiParityTest.java) 映射。新增命令先在内部验证，再公开能执行的部分。涉及上游代码时先查已有 AST、元数据与结果类型，沿用[复用与命名约束](QUARKUS-DESIGN.md#命名与源码边界)。所有多步写入都用同一连接，事务交给调用方或框架，沿用 [K07–K13](#框架事务与-native-image) 验证失败、取消和跨库边界。

**复核配置时从四个入口查起。** 旧扩展的全局构建配置对应 L01，每数据源构建配置对应 G09，全局运行配置对应 DB05 和已有的事务缓存，每数据源运行配置对应 K02、DI12。四处之外，再核对旧 `QuarkusSqlClientFactory` 收集的 Bean 和 `JimmerProcessor` 注册的客户端。以业务查询或写入结果作为装配证据。

### L 语言与客户端注册

接 K02、KT11。`quarkus.jimmer-reactive.language` 是全局构建期配置，默认 `java`。选择 `kotlin` 时为每个活动数据源增加协程和 Mutiny 两个 Kotlin 客户端，保留已有 Java 注入点。L 阶段先提供 KSP 单投影、按 ID 读取、保存和外部连接绑定。后续按 KD、MK 对齐完整 DSL。KC 阶段验证协程注入和声明式事务。

| 构建条件 | 应用应能观察到的结果 |
| --- | --- |
| 缺省或 `language=java` | 每个活动库可注入 `ReactiveJSqlClient` 和 `MutinyJSqlClient`，应用可省去 Kotlin 适配模块 |
| `language=kotlin` 且已引入适配模块 | 同一库增加 `MutinyKSqlClient` 和 `ReactiveKSqlClient`，共用已有连接管理器、Provider 和事务上下文 |
| `language=kotlin` 但缺少适配模块 | 构建时指出配置键和缺失模块，避免到首次调用才出现类加载异常 |
| `enabled=false` | 跳过托管客户端注册和 Kotlin 依赖检查 |

- [x] **L01 构建期识别语言**（35 + 60 = 95 行）\
  在 [JimmerReactiveBuildTimeConfig](../quarkus-jimmer-reactive/runtime/src/main/java/io/github/flynndi/jimmer/reactive/quarkus/runtime/JimmerReactiveBuildTimeConfig.java) 复用旧扩展 `LanguageConverter` 的规则。验证缺省、`JAVA`、`KoTlIn` 和非法值。非法值的诊断包含完整配置键与两个合法值。
- [x] **L02 隔离 Kotlin 可选依赖**（40 + 65 = 105 行）\
  参照旧 `JimmerConfigProcessor` 检查应用运行时能否加载 `ReactiveKSqlClient`。启用 Kotlin 却缺依赖时，构建错误指出 `jimmer-reactive-sql-kotlin`。Java 模式和扩展停用时用不含该模块的应用启动，验证公共注册路径不会链接 Kotlin 适配类。
- [x] **L02a 建立 Kotlin 消费端夹具**（35 + 55 = 90 行）\
  复用 [KSP Book 模型](../jimmer-reactive-sql-kotlin/src/testFixtures/kotlin/io/github/flynndi/jimmer/reactive/kt/model/Book.kt)，用[独立的 Kotlin 应用](../quarkus-jimmer-reactive/integration-tests-kotlin/build.gradle.kts) 验证能读到 `Stock`。与 L02 的纯 Java 应用分开验证类路径，检查只有一份 SQL 实现。
- [x] **L03 按库注入 Mutiny Kotlin 客户端**（50 + 70 = 120 行）\
  复用 [客户端注册](../quarkus-jimmer-reactive/deployment/src/main/java/io/github/flynndi/jimmer/reactive/quarkus/deployment/JimmerReactiveProcessor.java) 的限定符和活动检查，将同库 `MutinyJSqlClient` 传给 [MutinyKSqlClient](../quarkus-jimmer-reactive/runtime/src/main/kotlin/io/github/flynndi/jimmer/reactive/quarkus/MutinyKSqlClient.kt)。直接注入后完成双库查询，以每库独立的 Provider 创建次数确认没有重复装配。
- [x] **L04 验证可选客户端的生命周期**（10 + 90 = 100 行）\
  覆盖仅具名池、池停用、Jimmer 客户端停用和 `enabled=false`。检查 CDI 的可解析性与活动状态，访问停用库不能创建默认池。即使应用带 Kotlin 模块，`language=java` 时也只注册 Java 入口。
- [x] **L05 验证 Kotlin 共享调用方事务**（10 + 95 = 105 行）\
  在 `pool.withTransaction` 提供的连接上交替用 Java 与 Kotlin 的 `withConnection` 写后读。核对 PostgreSQL 会话、事务 ID 与外部回滚，再验证泄漏的 Kotlin 客户端访问失败。声明式 Uni 事务另见 MK04。
- [x] **L06 验证两种语言的原生构建**（30 + 75 = 105 行）\
  沿用 [K15 冒烟](#quarkus-native-image-冒烟)。先跑纯 Java 可执行文件，再在 Kotlin 模式注入具名客户端读取一条 KSP 实体。按实测补最小反射登记，记录构建参数及两次运行结果。

**L 验收结果**　PostgreSQL 17.12 上，两个库的 ID 7 分别读到 `Catalog` 和 `Stock`。每个库的 Provider 仅创建一次。外部事务中 Kotlin 写入、Java 读回，回滚后查询为空。纯 Java 应用未包含 Kotlin SQL 模块，误配 `language=kotlin` 的带驱动应用在构建时报告缺失的模块。Kotlin 应用使用官方 `jimmer-sql-kotlin:0.12.6`，两种应用都只有响应式 SQL 实现。

**同仓构建说明**　Quarkus BOM 管理的 Kotlin 标准库与反射库使用 2.4.20。为匹配 KSP 工程的 2.1.20 编译器，[Gradle 配置](../quarkus-jimmer-reactive/build.gradle.kts) 只调整 Kotlin 子项目编译和测试编译的版本，运行时仍跟随 BOM。Quarkus 将同仓可选适配模块当作可热加载项目，测试时扩展和适配模块可能分别加载 `ReactiveJSqlClient`。仅 Kotlin 测试应用使用 `%test.quarkus.test.flat-class-path=true`。独立 JVM 包和原生程序均在 prod 配置下执行，不使用该测试设置。

**L 验收入口**　[语言转换](../quarkus-jimmer-reactive/deployment/src/test/java/io/github/flynndi/jimmer/reactive/quarkus/deployment/LanguageConfigTest.java) · [缺少适配模块](../quarkus-jimmer-reactive/deployment/src/test/java/io/github/flynndi/jimmer/reactive/quarkus/deployment/MissingKotlinModuleTest.java) · [注册和停用](../quarkus-jimmer-reactive/integration-tests-kotlin/src/test/kotlin/io/github/flynndi/jimmer/reactive/quarkus/it/KotlinClientRegistrationTest.kt) · [类路径、双库和回滚](../quarkus-jimmer-reactive/integration-tests-kotlin/src/test/kotlin/io/github/flynndi/jimmer/reactive/quarkus/it/postgres/KotlinClientTest.kt) · [原生验证](#quarkus-native-image-冒烟)

### DI 按数据源装配应用策略

接 K02 和[三个 Provider](#provider-与事务缓存评审)，只有 DI05 依赖 L03。参照旧 `SqlClientBeans` 的单值和集合规则，扩展内的查找逻辑放在 `runtime.di`。池、事务连接、缓存消费者始终绑定本库。用默认库、inventory 和第三个无关库检查串用。

- [x] **DI01 复用单值 Bean 选择**（40 + 60 = 100 行）\
  [JimmerProviderBeans](../quarkus-jimmer-reactive/runtime/src/main/java/io/github/flynndi/jimmer/reactive/quarkus/runtime/di/JimmerProviderBeans.java) 和其他应用策略共用 [SqlClientBeans](../quarkus-jimmer-reactive/runtime/src/main/java/io/github/flynndi/jimmer/reactive/quarkus/runtime/di/SqlClientBeans.java)。优先本库，缺失才选 `@Default`。本库有两个同优先级候选时报告类型和数据源，保留三个 Provider 按类与按名称查找的回归。
- [x] **DI02 合并集合型 Bean**（55 + 60 = 115 行）\
  按 Bean 身份合并全局和本库的候选，先筛限定符再取实例。用原始类型生产者和带泛型的 Bean 验证重复命中只执行一次，其他库构造计数为零。覆盖 ArC 未使用 Bean 移除开启的构建。
- [x] **DI03 解析应用代理的真实类型**（40 + 55 = 95 行）\
  沿用 `AopProxyProvider` 的类型解析语义，泛型检查取实现类型，实际调用走 CDI 引用。用带拦截器的代理验证可以解析业务泛型，调用时拦截器恰好执行一次。
- [x] **DI03a 释放客户端持有的依赖实例**（35 + 55 = 90 行）\
  跟踪 `@Dependent` 的实际创建与销毁。在构建中途抛错、应用正常关闭两条路径上分别验证每个实例只销毁一次，共享的应用级 Bean 由容器管理。
- [x] **DI04 让 Java Filter 真正参与查询**（35 + 75 = 110 行）\
  通过 `addFilters` 注册全局和本库 `Filter<?>`。沿用 A13 与 KT10，普通 `findById` 的根和 Fetcher 子关联都应用用户过滤器。用同一用户过滤器另测 W13，保存后回查只忽略根用户过滤器，保留关联过滤。
- [x] **DI05 接入 Kotlin Filter**（45 + 65 = 110 行）\
  在 Kotlin 模式验证官方 `KFilter` 到 Java Filter 的转换，沿用 KT04 的字节码兼容检查。KSP 实体上使用带子查询的 Filter。Java 与 Kotlin 两套同义 Filter 同时存在时，按配置语言只装配一套。
- [x] **DI06 自动收集 ScalarProvider**（35 + 65 = 100 行）\
  让 `addScalarProvider` 处理泛型与属性绑定。对同一模型在两个库使用不同编码，分别核对写入列值、查询参数和读回值，重复绑定同一属性时给出冲突位置。
- [x] **DI07 装配实体与表名策略**（45 + 65 = 110 行）\
  接入 `EntityManager`、`DatabaseSchemaStrategy` 和 `DatabaseNamingStrategy`。同一实体映射到两个 schema，核对实际 SQL。显式 schema 策略优先，缺失时沿用 `default-schema`。
- [x] **DI08 解析模型配置占位符**（35 + 55 = 90 行）\
  参照旧 `QuarkusMetaStringResolver` 接入 `MetaStringResolver`。以注解中的配置引用生成实际表名，测试内置解析、应用覆盖及缺失键的诊断。
- [x] **DI09 决定方言来源**（40 + 65 = 105 行）\
  在 [JimmerMetadataBeans](../quarkus-jimmer-reactive/runtime/src/main/java/io/github/flynndi/jimmer/reactive/quarkus/runtime/di/JimmerMetadataBeans.java) 验证显式方言类、应用 Bean、`VertxPostgresDialect` 默认值的顺序。用实际分页 SQL 区分命中的分支，纯 PG 驱动下再跑 JSONB 往返。
- [x] **DI10 接入执行器和格式化器**（40 + 65 = 105 行）\
  将 `ReactiveExecutor` 和 `SqlFormatter` 交给 Builder。启用 `show-sql` 后核对一次查询只执行一次、只记一次日志，定制格式优先于 pretty 预设，执行器收到事务原连接。
- [x] **DI11 复用应用 JSON 配置**（45 + 65 = 110 行）\
  优先应用 `JsonCodec`，其后分别尝试 Jackson 3 的 `JsonMapper` 和 Jackson 2 的 `ObjectMapper`。用一个自定义序列化规则验证 `@Serialized` 读写。无 Databind 的纯标量应用仍可启动和查询。
- [x] **DI12 在启动期校验所有活动库**（35 + 60 = 95 行）\
  复用 `JimmerConfigValidator`，同时给两个活动库设置错误值，启动诊断列出各自的完整配置键。停用库不触发策略实例化或借连接。数据库表结构验证另见 DB。

**DI 验收结果**　JDK 21、Quarkus 4.0.1 和 PostgreSQL 17.12 上，`./gradlew -PrequirePostgres check` 的 680 个测试全部通过，无跳过。Java 原生应用的模型清单含 `@Serialized` 属性，未引入 Kotlin SQL 或 Jackson Databind，普通查询与事务回滚均已验证。Kotlin 原生应用在 `inventory` 注册 `KFilter<Book>`，ID 7 可见，按 ID 查询 8 返回空，投影只返回 `Stock`。

**DI 评审入口**　[装配规则](QUARKUS-DESIGN.md#按数据源装配应用策略) · [启动校验](../quarkus-jimmer-reactive/deployment/src/test/java/io/github/flynndi/jimmer/reactive/quarkus/deployment/InvalidDataSourceConfigTest.java) · [实例销毁](../quarkus-jimmer-reactive/deployment/src/test/java/io/github/flynndi/jimmer/reactive/quarkus/deployment/ClientLifecycleTest.java)

| 范围 | 可复查的行为 |
| --- | --- |
| DI01–DI03a、DI06 | [作用域和标量转换](../quarkus-jimmer-reactive/integration-tests-java/src/test/java/io/github/flynndi/jimmer/reactive/quarkus/it/postgres/provider/StrategyBeansTest.java) 用两个前缀检查写入值、查询参数与读回值，还验证同库歧义、重复属性和单次拦截。构建失败、显式销毁及应用关闭各释放一次依赖。 |
| DI04、DI05 | [Java](../quarkus-jimmer-reactive/integration-tests-java/src/test/java/io/github/flynndi/jimmer/reactive/quarkus/it/postgres/filter/JavaFilterTest.java) 检查根与子级过滤、保存回查及无关数据源高优先级 Bean。[Kotlin](../quarkus-jimmer-reactive/integration-tests-kotlin/src/test/kotlin/io/github/flynndi/jimmer/reactive/quarkus/it/postgres/KotlinFilterTest.kt) 检查代理生产者、KSP 相关子查询和按语言装配。 |
| DI07–DI09 | [映射策略](../quarkus-jimmer-reactive/integration-tests-java/src/test/java/io/github/flynndi/jimmer/reactive/quarkus/it/postgres/config/MetadataStrategyTest.java) 从 PostgreSQL 的 `current_query()` 核对实际表名、列名和分页，[默认方言](../quarkus-jimmer-reactive/integration-tests-java/src/test/java/io/github/flynndi/jimmer/reactive/quarkus/it/postgres/config/DefaultDialectTest.java) 排除 JDBC 驱动。 |
| DI10、DI11 | [执行与 JSON](../quarkus-jimmer-reactive/integration-tests-java/src/test/java/io/github/flynndi/jimmer/reactive/quarkus/it/postgres/provider/ExecutionBeansTest.java) 检查执行次数、原事务连接、日志条数以及三套 JSONB 字段命名。[无 Databind 测试](../jimmer-reactive-vertx/src/test/java/io/github/flynndi/jimmer/reactive/impl/DataSourceFreeQueryTest.java) 区分映射检查和实际 JSON 读写。 |
| DI12 | 在池和策略实例化前汇总默认库与 inventory 的五个配置错误。Jimmer 已停用的库和池已停用的库都跳过。 |

### H 生命周期与保存回调

接 DI01–DI03a。只操作模型的回调沿用上游类型。依赖同步客户端的接口按 `Reactive` 命名。`build()` 内的回调只做内存工作，依赖数据库的启动校验和初始化由外层异步等待。

- [x] **H01 定制 Builder**（45 + 55 = 100 行）\
  接入 `ReactiveCustomizer`。在冻结选项和创建元数据前依次执行，后一个能读到前一个的设置。用最终查询的批大小证明定制生效，抛错时不构造客户端。
- [x] **H02 初始化客户端**（40 + 55 = 95 行）\
  在元数据就绪后调用 `ReactiveInitializer` 注册监听器。构造一次客户端再多次调用 `withConnection`，初始化计数仍为 1。初始化失败时创建方收到原始原因。
- [x] **H03 接通 Quarkus 定制顺序**（50 + 65 = 115 行）\
  按「配置与默认值 → 本库 CDI 策略 → `Consumer<ReactiveJSqlClient.Builder>` → Customizer → 构建 → Initializer」记录调用轨迹。验证单库覆盖只影响本库，托管客户端使用同名事务池与缓存操作器。
- [x] **H04 接入 Kotlin 定制与初始化**（50 + 60 = 110 行）\
  接 L03。在 Kotlin 模式让定制回调使用响应式 Builder、初始化回调使用同库 `MutinyKSqlClient`。检查回调次序、同一配置只应用一次，Java 模式无 Kotlin 链接依赖。
- [x] **H05 保存前补默认值**（45 + 65 = 110 行）\
  复用上游 `DraftPreProcessor` 的业务签名，在确定 `Shape` 前运行。保存一条未加载审计字段的实体，核对新增列、绑定值和返回对象，显式 null 与未加载分开处理，额外 SELECT 次数为 0。
- [x] **H06 批量与关联预处理**（50 + 65 = 115 行）\
  在批量分组和级联计划生成前处理草稿。按上游 `ignoreIdOnly`、`ignoreKeyOnly` 规则验证短引用，断言同一节点只处理一次，输入的不可变对象未被改写。
- [x] **H07 读取拦截器依赖的旧值**（60 + 55 = 115 行）\
  参照 `PreHandler` 和 `QueryReason.INTERCEPTOR`，先在本次连接上按 ID 批读原对象和 `dependencies()`。用两行更新、一行新增核对投影、原对象对应关系与查询次数。
- [x] **H08 在保存前调用 DraftInterceptor**（55 + 60 = 115 行）\
  同一段同步草稿作用域内执行 `beforeSaveAll` 并解析结果。新增的 original 为空，更新能读取指定旧值。篡改 ID 或匹配键时在写入前失败。用挂起的驱动结果验证 Draft 不跨 Stage 存活。
- [x] **H09 按业务键拦截 UPSERT**（55 + 65 = 120 行）\
  用已有键匹配逻辑查找旧行并选择插入或更新。命中时沿用原主键，未命中时执行生成器。模拟并发唯一键冲突，保留现有冲突翻译，禁止因重试重复执行审计回调。
- [x] **H10 接入批量和级联拦截**（50 + 70 = 120 行）\
  复用 H07–H09 的依赖投影和草稿处理。两批输入核对每批的回调次序与结果顺序，子节点拦截失败时由调用方回滚已完成的父写入。
- [x] **H11 组合业务异常翻译器**（55 + 55 = 110 行）\
  对照上游 `RuntimeExceptionTranslator` 的类型匹配和防循环规则，参数提供响应式客户端与执行上下文。用 A → B → A 验证单次翻译链内同一翻译器只执行一次，返回空值保留原异常。
- [x] **H12 接到实际失败路径**（50 + 65 = 115 行）\
  让保存先完成约束调查，再把 `SaveException.NotUnique` 交给业务翻译器。另测普通查询的驱动错误、同步抛错和取消，确认原始异常可追踪、取消不被转成业务错误。
- [x] **H13 允许命令覆盖全局翻译器**（45 + 65 = 110 行）\
  单条和批量命令按异常类型优先选择命令配置。对同一命令派生两个版本，核对各自的错误类型，默认客户端下一次调用仍使用全局配置。
- [x] **H14 由 CDI 注册保存扩展点**（40 + 70 = 110 行）\
  将预处理器、拦截器和翻译器接到 DI02 的集合选择。用两个库写相同业务键，一个库抛定制异常，另一个库得到 Jimmer 异常，核对审计字段也按库隔离。

**复用范围**　`DraftPreProcessor.kt` 和 `DraftInterceptor.kt` 与上游源码一致。两个 Manager 保留上游的回调类型检查、继承和依赖合并，改动集中在构造可见性和 CDI 代理类型检查。可以先看两份 Manager 相对上游的差异，再看草稿作用域和旧值查询。

**H 验收结果**　JDK 21、Quarkus 4.0.1、PostgreSQL 17.12 上运行 `./gradlew -PrequirePostgres check`，706 项通过，零失败、零跳过，较 DI 新增 26 项。Java 和 Kotlin 原生程序都已重新构建并连接 PostgreSQL，分别通过生成模型查询及事务回滚、具名库 KSP 查询及过滤。生命周期、保存回调和自定义异常翻译的专项断言在 JVM 测试中执行。

**H 评审入口**　[生命周期](QUARKUS-DESIGN.md#客户端生命周期) · [保存回调和异常翻译](QUARKUS-DESIGN.md#保存回调和异常翻译)

| 范围 | 建议对照的测试和实现 |
| --- | --- |
| H01–H04 | [批大小和监听器](../jimmer-reactive-vertx/src/test/java/io/github/flynndi/jimmer/reactive/vertx/postgres/PostgresClientLifecycleTest.java) · [Java 定制次序](../quarkus-jimmer-reactive/integration-tests-java/src/test/java/io/github/flynndi/jimmer/reactive/quarkus/it/postgres/provider/ClientCallbacksTest.java) · [Kotlin 实例身份](../quarkus-jimmer-reactive/integration-tests-kotlin/src/test/kotlin/io/github/flynndi/jimmer/reactive/quarkus/it/KotlinClientCallbacksTest.kt) |
| H05–H06 | [预处理](../jimmer-reactive-sql/src/main/java/io/github/flynndi/jimmer/reactive/impl/SavePreProcessors.java) · [未加载、显式 null、重复输入与短引用](../jimmer-reactive-vertx/src/test/java/io/github/flynndi/jimmer/reactive/vertx/postgres/PostgresDraftPreProcessorTest.java) |
| H07–H08 | [旧值投影](../jimmer-reactive-sql/src/main/java/io/github/flynndi/jimmer/reactive/impl/InterceptorOriginals.java) · [批读与挂起的驱动结果](../jimmer-reactive-vertx/src/test/java/io/github/flynndi/jimmer/reactive/vertx/postgres/PostgresDraftInterceptorTest.java) |
| H09–H10 | [业务键、生成器与并发冲突](../jimmer-reactive-vertx/src/test/java/io/github/flynndi/jimmer/reactive/vertx/postgres/PostgresKeyInterceptorTest.java) · [关联、外键校验与事务回滚](../jimmer-reactive-vertx/src/test/java/io/github/flynndi/jimmer/reactive/vertx/postgres/PostgresCascadeInterceptorTest.java) |
| H11–H13 | [类型匹配、循环与取消](../jimmer-reactive-sql/src/test/java/io/github/flynndi/jimmer/reactive/ReactiveExceptionTranslatorTest.java) · [冲突调查、原 SQL 和派生命令](../jimmer-reactive-vertx/src/test/java/io/github/flynndi/jimmer/reactive/vertx/postgres/PostgresExceptionTranslatorTest.java) |
| H14 | [按库装配](../quarkus-jimmer-reactive/runtime/src/main/java/io/github/flynndi/jimmer/reactive/quarkus/runtime/di/JimmerProviderBeans.java) · [默认库与 inventory 的审计值及异常类型](../quarkus-jimmer-reactive/integration-tests-java/src/test/java/io/github/flynndi/jimmer/reactive/quarkus/it/postgres/provider/SaveCallbacksTest.java) |

### B 客户端策略

从 [Builder](../jimmer-reactive-sql/src/main/java/io/github/flynndi/jimmer/reactive/impl/ReactiveJSqlClientBuilder.java) 的实际消费者验收。B01–B06 可独立于 Quarkus 开发。B07 起涉及写入策略，沿用 W 阶段的 PostgreSQL 用例。

- [x] **B01 覆盖默认和实体级 ID 生成器**（45 + 60 = 105 行）\
  在 [GeneratorManager](../jimmer-reactive-sql/src/main/java/org/babyfish/jimmer/sql/GeneratorManager.java) 加入两个 `setIdGenerator` 重载的配置。按实体配置、全局配置、模型声明的顺序选取。分别验证显式 ID、生成 ID 和两个独立客户端的缓存。
- [x] **B02 按属性创建标量转换器**（55 + 55 = 110 行）\
  沿用 `PropScalarProviderFactory.combine`，在 [ScalarProviderManager](../jimmer-reactive-sql/src/main/java/org/babyfish/jimmer/sql/ScalarProviderManager.java) 先检查显式属性绑定。两个工厂给同一属性返回不同转换器时指出冲突，正常路径核对查询参数和读回值。
- [x] **B03 为序列化类型和属性指定 codec**（50 + 65 = 115 行）\
  沿用上游 `setDefaultSerializedTypeJsonCodec`、`setSerializedTypeJsonCodec`、`setSerializedPropJsonCodec`，让已有 `setJsonCodec` 共用默认值。用类型注解与属性注解分别验证两条选择路径，含泛型集合。
- [x] **B04 定制默认 JSON Provider**（35 + 55 = 90 行）\
  按上游 `setDefaultJsonProviderCreator` 的适用范围创建属性转换器。用 PostgreSQL JSONB 验证显式属性 Provider 优先，另一个字段经过自定义创建器读写，普通标量不触发它。
- [x] **B05 注册初始禁用的 Filter**（35 + 60 = 95 行）\
  复用 [FilterManager](../jimmer-reactive-sql/src/main/java/org/babyfish/jimmer/sql/filter/impl/FilterManager.java) 接入 `addDisabledFilters`。验收默认查询只出现启用的条件，禁用用户过滤器时逻辑删除策略仍生效。
- [x] **B06 派生带独立过滤规则的客户端**（55 + 65 = 120 行）\
  实现 `filters(block)`，用 `FilterConfig` 按类型启停并切换软删除行为。交错执行原客户端与派生客户端，核对 SQL 与参数。绑定客户端派生的实例在回调结束后同样失效。两种 Kotlin 入口共用官方 `KFilterDsl`。[Kotlin 过滤器](../quarkus-jimmer-reactive/integration-tests-kotlin/src/test/kotlin/io/github/flynndi/jimmer/reactive/quarkus/it/postgres/KotlinFilterTest.kt)
- [x] **B07 保存后读取所有属性**（55 + 60 = 115 行）\
  对齐 `setDefaultSaveResultReadsAllProperties` 和命令覆盖规则。插入带数据库默认列的实体，核对已加载字段与值，显式 `execute(fetcher)` 按指定投影返回。
- [x] **B07a 对齐批量和 Mutiny 保存命令**（70 + 30 = 100 行）\
  单条和批量保存都可覆盖读取策略。无参 `execute()` 不隐式扩大投影。显式 Fetcher 只返回请求的属性，启用全部读取后会重新读取其中已知的值。Mutiny 命令在订阅时执行。
- [x] **B08 选择保存结果的获取方式**（55 + 60 = 115 行）\
  对齐 `setDefaultSaveReturningEnabled`，用已有主键的更新比较 RETURNING 和同连接回查的 SQL 次数及结果。单列 INSERT 取生成主键的必要步骤单独核对，避免关掉优化后丢失 ID。
- [x] **B08a 渲染并读取返回列**（80 + 35 = 115 行）\
  复用 `SaveFetcherAnalysis` 和方言的 INSERT、UPDATE 和 UPSERT 上下文。按实际返回列顺序用 Jimmer Reader 补齐草稿。数据库触发器改变输入时，读取全部属性的命令能观察到新值。
- [x] **B08b 按批补齐缺失投影**（65 + 55 = 120 行）\
  混合已加载字段不同的输入，交换顺序后每条 UPDATE 和 UPSERT 仍只回读该条未赋值的投影列。回查按 ID 去重并按输入位置回填，重复 ID 不能覆盖已经完成的投影。
- [x] **B09 验证多态保存的类型变更**（45 + 65 = 110 行）\
  以 `Organization`、`Person` 共用一张表和同一 ID 为例。对照 `setDefaultTypeChangeAllowed` 和单条、批量命令的 `setTypeChangeAllowed` 验证默认拒绝、命令双向覆盖和 `INSERT_IF_ABSENT` 保留原类型。
- [x] **B09a 补齐单表继承的判别列**（45 + 55 = 100 行）\
  单条和同类型批量插入从具体类型推导判别值。拒绝判别值与具体类型冲突的输入。按 ID 查询只命中对应的子类型。
- [x] **B09b 区分同类型补丁与跨类型更新**（65 + 45 = 110 行）\
  用方言生成 UPDATE 和 ON CONFLICT 的判别条件。启用类型切换时保留公共列并清空旧类型专属列，缺少新类型必填专属列的补丁只能更新同类行。
- [x] **B09c 用分支 Fetcher 预读拦截器旧值**（55 + 40 = 95 行）\
  从继承根类型按 ID 查询。不同类型的已有行不会被当作新行插入。默认拒绝时跳过回调，允许切换时目标类型的拦截器收到空旧值，同类型更新仍能读取声明的依赖字段。
- [x] **B10 限定只读副库的路由**（55 + 60 = 115 行）\
  对照 `setSlaveConnectionManager`，独立客户端用两个可计数的响应式连接管理器。仅明确可走副库的普通查询使用副库。显式绑定、加锁、写入和保存回读均使用原连接，关联批次跟随根查询。
- [x] **B11 验证框架事务中的路由**（35 + 70 = 105 行）\
  接 K13、B10。事务首条语句就是读操作时验证仍取事务所属库。用两库不同数据验证写后读和跨库保护，无法从框架确定事务归属时保留托管单池路径。

**B 验收结果**　JDK 21、PostgreSQL 17.12 的全量检查共 730 项通过，零失败、零跳过。Java 原生程序验证生成模型查询及事务回滚，Kotlin 原生程序验证具名库上的 KSP 实体与投影。触发器、按条选择返回列、类型变更策略和 Kotlin 保存配置由 JVM 用例覆盖。

**B 评审入口**　[策略优先级](QUARKUS-DESIGN.md#客户端策略与派生查询) · [保存结果与单表继承](QUARKUS-DESIGN.md#postgresql-实体保存) · [副库与事务归属](QUARKUS-DESIGN.md#只读副库与事务归属)

| 范围 | 建议对照的测试和实现 |
| --- | --- |
| B01–B04 | [ID 生成器](../jimmer-reactive-vertx/src/test/java/io/github/flynndi/jimmer/reactive/vertx/postgres/PostgresGeneratorProviderTest.java) · [工厂冲突和泛型 codec](../jimmer-reactive-sql/src/test/java/org/babyfish/jimmer/sql/ast/impl/query/ClientMetadataStrategiesTest.java) · [标量读写](../jimmer-reactive-vertx/src/test/java/io/github/flynndi/jimmer/reactive/vertx/postgres/PostgresScalarProviderTest.java) · [JSONB](../jimmer-reactive-vertx/src/test/java/io/github/flynndi/jimmer/reactive/vertx/postgres/PostgresJsonbTest.java) |
| B05–B06 | [派生客户端与连接作用域](../jimmer-reactive-vertx/src/test/java/io/github/flynndi/jimmer/reactive/vertx/postgres/PostgresFilterTest.java) · [Mutiny 过滤器](../quarkus-jimmer-reactive/integration-tests-java/src/test/java/io/github/flynndi/jimmer/reactive/quarkus/it/postgres/filter/JavaFilterTest.java) |
| B07–B08b | [投影计划与批量回填](../jimmer-reactive-sql/src/main/java/io/github/flynndi/jimmer/reactive/impl/SaveResultFetch.java) · [触发器、返回列与连接复用](../jimmer-reactive-vertx/src/test/java/io/github/flynndi/jimmer/reactive/vertx/postgres/PostgresSaveProjectionTest.java) |
| B09–B09c | [单表保存计划](../jimmer-reactive-sql/src/main/java/io/github/flynndi/jimmer/reactive/impl/ScalarSaveSql.java) · [类型变更与拦截器](../jimmer-reactive-vertx/src/test/java/io/github/flynndi/jimmer/reactive/vertx/postgres/PostgresInheritanceSaveTest.java) |
| B10–B11 | [两条独立连接](../jimmer-reactive-vertx/src/test/java/io/github/flynndi/jimmer/reactive/vertx/postgres/PostgresConnectionRoutingTest.java) · [两个独立数据库](../quarkus-jimmer-reactive/integration-tests-java/src/test/java/io/github/flynndi/jimmer/reactive/quarkus/it/postgres/transaction/TransactionalPoolTest.java) |

### E 实体查询

沿用 [ReactiveEntitiesImpl](../jimmer-reactive-sql/src/main/java/io/github/flynndi/jimmer/reactive/impl/ReactiveEntitiesImpl.java) 的 `load`、`idQuery` 和已有 DTO 投影，客户端快捷入口委托 `getEntities()`。

- [x] **E01 必须命中的单条查询**（35 + 50 = 85 行）\
  用 `SingleResultMode.FIRST` 实现 `findOneById` 的 Class 和 Fetcher 重载。缺行抛 `EmptyResultException`，同一 ID 调 `findById` 仍返回空值。
- [x] **E02 按实际主键返回 Map**（50 + 60 = 110 行）\
  实现 `findMapByIds`。输入重复 ID、缺失 ID 和空集合，用实体 ID 或 `View.toEntity()` 得到的 ID 建 `LinkedHashMap`，按查询结果迭代并跳过缺行。空集合不借连接。
- [x] **E03 全表查询与类型化排序**（50 + 60 = 110 行）\
  在 `findAll` 中复用 `TypedProp.Scalar` 和 `Order`。验证降序、空值排末尾、Fetcher 投影和全局过滤，其他实体的排序属性在借连接前被拒绝。
- [x] **E04 按示例查询**（45 + 60 = 105 行）\
  复用 `ExampleImpl.toPredicate(table)` 构造条件，补齐 `findByExample` 和 View 入口 `findExample`。同一个示例分别查询实体和 DTO，断言过滤条件、参数及投影，类型不匹配时报告模型名。
- [x] **E05 按 ID 加锁**（40 + 70 = 110 行）\
  提供 `getEntities().forUpdate()`，沿用 P 阶段锁定实现。两个事务争用同一行，确认被锁的是目标行，释放后第二笔写入完成，原实体入口不带锁。

**E 验收结果**　JDK 21、PostgreSQL 17.12 上全量检查共 739 项通过，零失败、零跳过。两个独立事务通过 `pg_blocking_pids` 验证目标行实际阻塞，解锁后同一笔更新成功。Java [原生事务用例](../quarkus-jimmer-reactive/native-smoke/src/main/java/io/github/flynndi/jimmer/reactive/quarkus/it/smoke/NativeSmoke.java) 在回滚前通过加锁查询、示例查询和 ID Map 读取同一行。Kotlin 原生程序验证具名库上的已有 KSP 查询，Kotlin 实体接口扩展仍归 KD08 和 MK03。

**E 评审入口**　[接口与示例](QUARKUS-DESIGN.md#实体查询) · [ID、过滤器与 View](../jimmer-reactive-vertx/src/test/java/io/github/flynndi/jimmer/reactive/vertx/postgres/PostgresIdQueryTest.java) · [空输入与返回顺序](../jimmer-reactive-vertx/src/test/java/io/github/flynndi/jimmer/reactive/vertx/IdQueryTest.java) · [排序与示例查询](../jimmer-reactive-vertx/src/test/java/io/github/flynndi/jimmer/reactive/vertx/postgres/PostgresEntityExampleTest.java) · [并发行锁](../jimmer-reactive-vertx/src/test/java/io/github/flynndi/jimmer/reactive/vertx/postgres/PostgresEntityLockTest.java) · [主库与副库](../jimmer-reactive-vertx/src/test/java/io/github/flynndi/jimmer/reactive/vertx/postgres/PostgresConnectionRoutingTest.java) · [Uni 订阅](../quarkus-jimmer-reactive/integration-tests-java/src/test/java/io/github/flynndi/jimmer/reactive/quarkus/it/mutiny/MutinySubscriptionTest.java)

### M 关联表操作

接 W 的保存与冲突处理。先用一张普通多对多中间表。沿用 `AssociationType`、`MiddleTable`、`Tuple2` 和上游 `Associations` 的参数语义，所有写入走 [QueryExecution](../jimmer-reactive-sql/src/main/java/io/github/flynndi/jimmer/reactive/impl/QueryExecution.java) 的变更连接入口。

- [x] **M01 定位中间表的两端**（45 + 60 = 105 行）\
  从 `TypedProp`、`ImmutableProp` 和 `AssociationType` 定位同一映射，处理 `mappedBy` 和 `reverse()`。核对反向操作交换源列与目标列，普通外键属性在发 SQL 前报错。
- [x] **M02 展开输入和去重**（40 + 60 = 100 行）\
  两个 ID 集合分别为 [1,2] 与 [7,8] 时得到 4 对，传入 [(1,7),(2,8)] 时只有 2 对。覆盖重复项、空集合与错误类型，先完成校验再执行首条 SQL。
- [x] **M02a 生成单对关联的写入计划**（50 + 55 = 105 行）\
  用映射的表名、列名及标量转换器绑定两个 ID。检查正向及反向的 SQL、参数顺序和占位符位置，渲染期间不获取连接。
- [x] **M03 写入一对关联**（60 + 60 = 120 行）\
  开放 `getAssociations` 的首个可执行入口和 `insert`。验证新关联影响 1 行，重复插入报告约束冲突，外部回滚后表为空。
- [x] **M04 忽略指定关联冲突**（55 + 60 = 115 行）\
  接入 `saveCommand`、`ignoreConflict` 与 `insertIfAbsent`。同一对重复写入分别返回 1、0。另一条外键违规仍失败，检查命令派生前后的选项互不影响。
- [x] **M05 批量保存关联**（55 + 60 = 115 行）\
  接 M02、M04。分批执行 `saveAllCommand` 和对应快捷方法。核对按对输入与两个集合输入各自的行集和总计数。第二批失败后调用方回滚，观察连接读不到首批写入。
- [x] **M06 删除指定关系**（55 + 60 = 115 行）\
  实现单对和批量删除命令，核对未匹配时返回 0、反向删除和重复 ID。只删除指定配对，两端实体及交叉配对仍存在。
- [x] **M07 替换一组关系**（55 + 65 = 120 行）\
  按 `deleteUnnecessary` 计算本次涉及的源 ID。把 1 的目标从 [7,8] 改为 [8,9]，只删 7、补 9，2 的关系完整保留。挂起删除后取消，确认没有继续写入。
- [x] **M08 处理复合键和带转换器的键**（50 + 65 = 115 行）\
  按元数据展开两端的物理列，复用已有属性 getter 及元组比较。用复合主键及自定义标量键完成写入、反查和删除，检查绑定顺序和参数类型。
- [x] **M09 处理有附加列的中间表**（55 + 60 = 115 行）\
  按 `MiddleTable` 的过滤值和逻辑删除定义限定读写。让两种关联共用表和相同两端 ID，断言替换、删除或恢复其中一种关系时另一种仍可见。

**M 复用检查**　[ReactiveMiddleTableOperator](../jimmer-reactive-sql/src/main/java/io/github/flynndi/jimmer/reactive/impl/ReactiveMiddleTableOperator.java) 复用 Jimmer 的关联元数据、取值器、比较谓词和方言。上游 `MiddleTableOperator.UpsertContextImpl` 是依附同步执行器的私有内部类。这里在对应位置实现 `Dialect.UpsertContext`，用 `SqlBuilder` 生成带参数位置的多行 `VALUES`，沿用 `Dialect.upsert` 的冲突处理。显式解关联只删除有效行，差异和约束见[关联表操作](QUARKUS-DESIGN.md#关联表操作)。

**M 验收结果**　JDK 21 和 PostgreSQL 17.12 全量检查共 758 项通过，零失败、零跳过。其中 19 项是新增的关联表用例。第二批写入失败后，调用方回滚首批写入。替换时，任一批 ID 转换失败都会在首条 DELETE 前终止。Java [原生事务用例](../quarkus-jimmer-reactive/native-smoke/src/main/java/io/github/flynndi/jimmer/reactive/quarkus/it/smoke/NativeSmoke.java) 验证实体与中间表写入随 Quarkus 事务一起回滚。Kotlin 原生程序回归了具名库的 KSP 查询与过滤。本阶段只新增 Java 与 Mutiny Java 关联表入口。

**M 评审入口**　[接口与示例](QUARKUS-DESIGN.md#关联表操作) · [输入、选项和连接](../jimmer-reactive-sql/src/main/java/io/github/flynndi/jimmer/reactive/impl/ReactiveAssociationsImpl.java) · [中间表与冲突键](../jimmer-reactive-sql/src/main/java/io/github/flynndi/jimmer/reactive/impl/ReactiveMiddleTableOperator.java) · [校验与取消](../jimmer-reactive-vertx/src/test/java/io/github/flynndi/jimmer/reactive/vertx/ReactiveAssociationsTest.java) · [分批与回滚](../jimmer-reactive-vertx/src/test/java/io/github/flynndi/jimmer/reactive/vertx/postgres/PostgresAssociationsTest.java) · [复合键、转换与历史行](../jimmer-reactive-vertx/src/test/java/io/github/flynndi/jimmer/reactive/vertx/postgres/PostgresAssociationMappingTest.java) · [Uni 订阅与事务](../quarkus-jimmer-reactive/integration-tests-java/src/test/java/io/github/flynndi/jimmer/reactive/quarkus/it/postgres/client/MutinyAssociationTest.java)

### X 实体删除

从[直接 DELETE](../jimmer-reactive-sql/src/main/java/io/github/flynndi/jimmer/reactive/impl/ReactiveMutableDeleteImpl.java) 扩展到按 ID 和按条件删除。无依赖时保留单条写入。有关联时，按 `EntityManager` 的正向和入向元数据处理依赖。

- [x] **X01 复用实体删除结果**（45 + 50 = 95 行）\
  移入 `DeleteResult`，沿用 `AffectedTable` 和 `AbstractMutationResult`。构造两张表的计数，验证总数、按实体读数、按关联属性读数和未涉及表返回 0。
- [x] **X01a 复用单表删除路径**（50 + 55 = 105 行）\
  从直接 DELETE 中提取单表校验和渲染，先在内部执行按 ID 删除。对照 D03 检查物理与逻辑删除的 SQL、绑定值和拒绝条件。
- [x] **X02 按主键删除叶子实体**（55 + 65 = 120 行）\
  开放 `deleteCommand`、`getEntities().delete` 与 `deleteById`。核对命中、缺失、重复删除的结果。存在待解关联记录的模型仍在首写前被拦截。
- [x] **X03 批量删除与模式选择**（45 + 60 = 105 行）\
  加入 `deleteAllCommand`、`deleteAll`、`deleteByIds` 以及 `DeleteMode` 覆盖。空集合不借连接，重复 ID 只计一次。另用逻辑删除模型核对生成值、物理行及查询可见性。
- [x] **X04 在删除前检查引用**（50 + 65 = 115 行）\
  参照上游 `Deleter`，用 [子表操作](../jimmer-reactive-sql/src/main/java/io/github/flynndi/jimmer/reactive/impl/ReactiveChildTableOperator.java) 的元数据确定入向外键。`CHECK` 命中时带关联路径失败，核对父子行与首条写入计数。
- [x] **X05 解关联后删除父行**（50 + 65 = 115 行）\
  支持可空外键的 `SET_NULL` 和命令级 `setDissociateAction`。两个子项、一个父项分别计 2 和 1。不可空外键在执行前拒绝，父删除失败时外层能回滚子更新。
- [x] **X06 递归删除子行**（60 + 60 = 120 行）\
  先验证一条父、子、孙链的 `DELETE`，按依赖顺序逐层执行。核对三张表的计数和 SQL 顺序。构造循环引用，验证能终止或在写前明确拒绝。
- [x] **X07 清理中间表**（55 + 65 = 120 行）\
  接 M06、M09。删除关联任一端时，先清理关系再删实体。通过入向元数据找到没有声明反向属性的中间表。断言中间表计数只记一次，另一端实体保留。
- [x] **X08 从条件删除复用实体删除计划**（50 + 65 = 115 行）\
  对需要解关联的 `createDelete` 先按条件取 ID，再在同一连接调用实体删除计划。验证空集、关联过滤、外层回滚，以及级联路径返回 `DeleteResult.getTotalAffectedRowCount()` 的约定。

**X 复用检查**　沿用上游 [DeleteResult](../jimmer-reactive-sql/src/main/java/org/babyfish/jimmer/sql/ast/mutation/DeleteResult.java)、`AffectedTable`、`DeleteMode`、`DissociateAction` 和 `MutationPath`。上游 `DeleteCommand` 同步返回结果，`Deleter` 在 JDBC 连接上同步读取依赖并写入。响应式命令共享 D 阶段的 `MutationQuerySupport`、子表和中间表操作，使用 `QueryPlan` 读取 ID。`ReactiveDeleter` 在同一连接上完成引用检查、顺序写入和计数。Mutiny 只包装订阅和命令选项。

**X 验收结果**　JDK 21 与 PostgreSQL 17.12 全量检查 782 项通过，零失败、零跳过。覆盖复合主键、属性级转换、逻辑删除历史行、单向中间表、引用检查、树和真实循环、条件过滤及外部事务回滚。校验失败时尚未写入缓存失效记录，取消时等在途子表语句结束后归还连接。Java 原生程序验证删除、保存与关联写入一起回滚。Kotlin 原生程序回归具名库的 KSP 查询与过滤。本阶段新增 Java 和 Mutiny Java 删除入口，事务删除事件留给 G 阶段。

**X 评审入口**　先看[用法和过滤边界](QUARKUS-DESIGN.md#实体删除)。`ReactiveDeleter` 可按下面的顺序分段看。

| 任务 | 实现 | 对应测试 |
| --- | --- | --- |
| X01、X01a | [单表渲染](../jimmer-reactive-sql/src/main/java/io/github/flynndi/jimmer/reactive/impl/ReactiveDeleter.java) 的 `deleteFromSingleTable`，以及 `executeMutations` 按表合并行数 | [按表计数、校验和取消](../jimmer-reactive-vertx/src/test/java/io/github/flynndi/jimmer/reactive/vertx/ReactiveDeleteCommandTest.java) |
| X02、X03 | [ID 去重](../jimmer-reactive-sql/src/main/java/io/github/flynndi/jimmer/reactive/impl/ReactiveEntitiesImpl.java)、[不可变命令](../jimmer-reactive-sql/src/main/java/io/github/flynndi/jimmer/reactive/impl/ReactiveDeleteCommandImpl.java) 和 `byIds` | [单表、复合主键和历史行](../jimmer-reactive-vertx/src/test/java/io/github/flynndi/jimmer/reactive/vertx/postgres/PostgresEntityDeleteTest.java) |
| X04、X05 | `disconnectChildren` 调用[子表操作](../jimmer-reactive-sql/src/main/java/io/github/flynndi/jimmer/reactive/impl/ReactiveChildTableOperator.java) 做引用检查或清空外键 | [外键校验与回滚](../jimmer-reactive-vertx/src/test/java/io/github/flynndi/jimmer/reactive/vertx/postgres/PostgresCascadeDeleteTest.java)、[缓存记录时机](../jimmer-reactive-vertx/src/test/java/io/github/flynndi/jimmer/reactive/vertx/postgres/PostgresTransactionCacheOperatorTest.java) |
| X06 | `prepare` 递归收集操作，`flush` 在全部检查通过后写入 | `PostgresCascadeDeleteTest` 的三级级联、自引用树与循环引用 |
| X07 | [中间表操作](../jimmer-reactive-sql/src/main/java/io/github/flynndi/jimmer/reactive/impl/ReactiveMiddleTableOperator.java) 的 `disconnect` | `PostgresEntityDeleteTest` 的单向、双端和历史关系，[Quarkus 事务回滚](../quarkus-jimmer-reactive/integration-tests-java/src/test/java/io/github/flynndi/jimmer/reactive/quarkus/it/postgres/client/MutinyAssociationTest.java) |
| X08 | [条件删除](../jimmer-reactive-sql/src/main/java/io/github/flynndi/jimmer/reactive/impl/ReactiveMutableDeleteImpl.java) 进入 `ReactiveDeleter.execute` | [过滤器](../quarkus-jimmer-reactive/integration-tests-java/src/test/java/io/github/flynndi/jimmer/reactive/quarkus/it/postgres/filter/JavaFilterTest.java)、[Uni 重复订阅](../quarkus-jimmer-reactive/integration-tests-java/src/test/java/io/github/flynndi/jimmer/reactive/quarkus/it/postgres/client/MutinyMutationTest.java) |

### G 变更事件

接 D04–D06。Jimmer 0.12.6 的 `TriggerType.TRANSACTION_ONLY` 与 `BOTH` 已标为弃用，旧扩展默认 `BINLOG_ONLY`。未配置时保留原有事务监听行为，显式选择来源后按上游分流。BinLog 入口消费应用传入的变更，数据库日志采集由外部系统负责。

- [x] **G01 固定现有监听契约**（10 + 75 = 85 行）\
  沿用 [ReactiveMutationTrigger](../jimmer-reactive-sql/src/main/java/io/github/flynndi/jimmer/reactive/impl/ReactiveMutationTrigger.java)。无配置时核对直接 UPDATE 的旧值、新值、无变化零事件，以及监听失败后的回滚。下列每个新分支通过后再移除对应拒绝条件。
- [x] **G02 区分事件来源**（50 + 60 = 110 行）\
  用现有 `ReactiveTriggers` 拆分事务与外部变更两组监听。验证只启用外部来源时请求事务监听器会失败，双来源分别收到对应事件，注册外部监听器不会触发写前快照。
- [x] **G03 解析外部实体变更**（55 + 60 = 115 行）\
  按 `EntityManager` 和映射策略将传入表名、旧行和新行还原为 `EntityEvent`。用插入、修改、删除三种输入验证空值与缺列的区别，未知表不能投递给其他实体。
- [x] **G04 扩展外部值解析**（50 + 60 = 110 行）\
  参照 `setDefaultBinLogJsonCodec` 与 `setBinLogPropReader`，用数据库列名、JSON 和自定义主键回放同一行。解码失败时本条变更不派发半成品。
- [x] **G05 保存时发出实体事件**（55 + 60 = 115 行）\
  接 H07 的旧值读取。INSERT 使用返回的生成 ID，更新复用已读取的旧行。按实际变更构造快照，验证未注册监听器时保留原有单语句路径。
- [x] **G06 验证批量与级联的事件顺序**（50 + 65 = 115 行）\
  对同一对象图的父、子写入追踪事件及主键，确认没有因保存回读再次通知。监听器失败时停止后续 SQL，事务回滚后独立连接看不到写入。
- [x] **G07 删除时发出实体事件**（55 + 60 = 115 行）\
  接 X03、X06。分别固定直接删除、逻辑删除和级联删除的旧值与新值，对照上游事件类型。未命中的 ID 不产生事件。
- [x] **G08 让关联两端收到变化**（55 + 60 = 115 行）\
  外键从父 A 移到父 B，使用已有 `AssociationEvent` 核对旧父移除、新父增加及源端替换。
- [x] **G08a 交付中间表变更事件**（50 + 60 = 110 行）\
  接 M07。对事务写入和外部变更分别验证中间表正反向事件，未发生变化的配对不通知，同一对关系只处理一次。
- [x] **G09 按库配置事件来源**（50 + 60 = 110 行）\
  将 `trigger-type` 接到每个数据源的构建配置。测试默认库只消费外部输入、具名库消费事务事件，另测省略配置时 G01 通过。显式配置不能悄悄改变事务缓存开关。
- [x] **G10 向 CDI 发布带限定符的事件**（45 + 65 = 110 行）\
  参照旧 `JimmerEventProcessor` 绑定实体和关联观察者。两个库修改同一 ID，各观察者只收到本库事件。验证提交前通知与实际提交的时序，监听器收到事件后外层仍可回滚。

**G 复用检查**　沿用上游 `TriggerType`、`EntityListener`、`AssociationListener`、`EntityEvent`、`AssociationEvent`、`ChangedRef`、`BinLog` 和 `BinLogPropReader`。`Triggers` 的派发方法带 JDBC 连接，`ReactiveTriggers` 保留监听器注册方式，交由响应式写入路径在调用方事务中取快照和派发。保存与 `DraftInterceptor` 共用旧行查询。中间表监听通过 PostgreSQL `RETURNING` 与 Jimmer `Reader.tuple` 读取实际改变的配对。Quarkus 沿用原扩展的 `QuarkusEventDispatcher.initializer`，按实体类型和数据源限定符向 ArC 查询同步观察者，只注册匹配的监听器。

**G 验收结果**　JDK 21、PostgreSQL 17.12 全量检查 806 项通过，零失败、零跳过。新增 24 项，覆盖外部变更、事务快照、保存与删除顺序、关联两端和按库分发。Java 原生程序核对提交前的 `DELETE 300`、`INSERT 301`、`ATTACH 7` 及事务回滚后的实际数据。Kotlin 原生程序回归具名库的 KSP 查询与过滤。

**G 评审入口**　[来源、事务要求和 CDI 示例](QUARKUS-DESIGN.md#变更事件)

| 任务 | 主要改动 | 行为验证 |
| --- | --- | --- |
| G01、G02 | [来源选择](../jimmer-reactive-sql/src/main/java/io/github/flynndi/jimmer/reactive/impl/ReactiveJSqlClientImpl.java) 和 [监听器注册](../jimmer-reactive-sql/src/main/java/io/github/flynndi/jimmer/reactive/impl/ReactiveTriggersImpl.java) | [原有 UPDATE 契约](../jimmer-reactive-vertx/src/test/java/io/github/flynndi/jimmer/reactive/vertx/postgres/PostgresUpdateTriggerTest.java)、[来源隔离](../jimmer-reactive-vertx/src/test/java/io/github/flynndi/jimmer/reactive/vertx/postgres/PostgresTriggerSourceTest.java) |
| G03、G04 | [表映射与派发](../jimmer-reactive-sql/src/main/java/org/babyfish/jimmer/sql/event/binlog/impl/BinLogImpl.java)、[行解析](../jimmer-reactive-sql/src/main/java/org/babyfish/jimmer/sql/event/binlog/impl/BinLogParser.java)、[值转换](../jimmer-reactive-sql/src/main/java/org/babyfish/jimmer/sql/event/binlog/impl/ValueParser.java) | [缺列、空值、读取器、复合主键](../jimmer-reactive-sql/src/test/java/org/babyfish/jimmer/sql/binlog/BinLogTest.java) |
| G05、G06 | [共用旧行](../jimmer-reactive-sql/src/main/java/io/github/flynndi/jimmer/reactive/impl/InterceptorOriginals.java)、[单条](../jimmer-reactive-sql/src/main/java/io/github/flynndi/jimmer/reactive/impl/ReactiveSimpleEntitySaveCommandImpl.java)、[批量](../jimmer-reactive-sql/src/main/java/io/github/flynndi/jimmer/reactive/impl/ReactiveBatchEntitySaveCommandImpl.java) | [主键、投影、重复输入、父子写入和失败回滚](../jimmer-reactive-vertx/src/test/java/io/github/flynndi/jimmer/reactive/vertx/postgres/PostgresSaveTriggerTest.java) |
| G07、G08 | [删除计划](../jimmer-reactive-sql/src/main/java/io/github/flynndi/jimmer/reactive/impl/ReactiveDeleter.java) 和 [快照及通知](../jimmer-reactive-sql/src/main/java/io/github/flynndi/jimmer/reactive/impl/ReactiveMutationTrigger.java) | [级联、逻辑删除与清空外键](../jimmer-reactive-vertx/src/test/java/io/github/flynndi/jimmer/reactive/vertx/postgres/PostgresDeleteTriggerTest.java)、`PostgresTriggerSourceTest` 的双向外键转移 |
| G08a | [中间表写入](../jimmer-reactive-sql/src/main/java/io/github/flynndi/jimmer/reactive/impl/ReactiveMiddleTableOperator.java) 和 `BinLogImpl.middleChanges` | [冲突、反向、替换与历史关系](../jimmer-reactive-vertx/src/test/java/io/github/flynndi/jimmer/reactive/vertx/postgres/PostgresMiddleTableTriggerTest.java)、`BinLogTest` 的外部变更 |
| G09、G10 | [按库配置](../quarkus-jimmer-reactive/runtime/src/main/java/io/github/flynndi/jimmer/reactive/quarkus/runtime/JimmerDataSourceBuildTimeConfig.java) 和 [CDI 分发](../quarkus-jimmer-reactive/runtime/src/main/java/io/github/flynndi/jimmer/reactive/quarkus/runtime/event/QuarkusEventDispatcher.java) | [默认库、具名库、双来源与回滚](../quarkus-jimmer-reactive/integration-tests-java/src/test/java/io/github/flynndi/jimmer/reactive/quarkus/it/postgres/event/MutationEventTest.java) |

### RC 查询缓存与事务失效

接 B06 和[事务缓存失效](QUARKUS-DESIGN.md#事务缓存失效)。RC01–RC07 用可控后端验证读路径，RC08–RC09 验证写后清理和并发安全后再开放应用配置。RC10 单独优化精确键。读取共享缓存前必须能判断事务归属，框架事务内的首次读取也要覆盖。以缓存读取次数、实际 SQL 和失效后的值共同验收。

- [x] **RC01 定义异步批量读写**（55 + 60 = 115 行）\
  参照 `CacheFactory` 的对象、单关联 ID、关联 ID 列表和 Resolver 四种用途，先实现对象缓存的最小异步契约。以可控 Future 区分未命中、命中空值、加载失败，取消后不继续回填。
- [x] **RC02 判断哪些请求可共享**（45 + 65 = 110 行）\
  读取 `FilterManager.getParameterMapRef` 和 `getTargetParameterMapRef`。不可缓存时跳过，空参数可共享，带参数按值隔离。用同一 ID、两个租户和两个数据源验证缓存键及 `CacheAbandonedCallback` 的原因。
- [x] **RC03 保护事务内读取**（50 + 65 = 115 行）\
  显式绑定、活动事务、`forUpdate` 与保存回读绕过共享缓存。先放入旧值，再在事务中写后读，断言看到新值，回滚后共享缓存仍是原值。事务状态未知时按绕过处理。
- [x] **RC04 部分命中时只查缺失 ID**（55 + 65 = 120 行）\
  在 `ReactiveEntitiesImpl.load` 合并批量结果。输入 [1,2,2,3]，仅 1 命中，3 不存在，核对查询参数只含 2、3，结果没有重复行。再次查询已命中项时实体 SELECT 次数为零。
- [x] **RC05 按投影还原缓存对象**（50 + 65 = 115 行）\
  复用现有 Fetcher 与 View 映射。用宽投影填充后读窄投影，额外字段保持未加载。反向读取缺列时补查，关联过滤与无缓存路径一致。
- [x] **RC06 缓存单关联和集合的 ID**（55 + 60 = 115 行）\
  接 [AssociationLoader](../jimmer-reactive-sql/src/main/java/io/github/flynndi/jimmer/reactive/impl/AssociationLoader.java)。按父键命中关联 ID，再按目标实体批量取值。核对空集合、缺失引用与子项顺序，带局部谓词或分页的字段先绕过。
- [x] **RC07 缓存临时属性结果**（45 + 60 = 105 行）\
  接 [TransientValues](../jimmer-reactive-sql/src/main/java/io/github/flynndi/jimmer/reactive/impl/TransientValues.java)。一批三个父键只把未命中的键交给 Resolver。失效一个键后仅重算该键，Resolver 失败时不写回。
- [x] **RC08 接通缓存工厂与现有消费者**（50 + 65 = 115 行）\
  复用 DI 的单值和集合选择，按库注册工厂、放弃回调并连接 `ReactiveCacheInvalidator`。写入提交后主动 `flush()`，下一次读到新值。回滚无清理，消费失败保留记录并可重试。
- [x] **RC09 消除迟到的旧值回填**（55 + 65 = 120 行）\
  用两个 Future 重现「第一次读取旧行 → 第二笔写入提交并清理 → 第一次才写缓存」。用版本校验或等效的条件写保护回填。断言旧请求完成后下一次读到新行，跨实例共享后端也遵守相同条件。
- [x] **RC10 在完整知道影响范围时按键失效**（55 + 65 = 120 行）\
  接 G08–G08a。写前保留本次操作的整库失效记录，确认影响范围后在同一事务内仅将本条记录替换为对象与旧、新父键的失效记录。无法确定范围或中途取消时保留整库记录。验证同一事务里的另一条写入不会丢失清理。

**RC 复用检查**　沿用上游 `CacheAbandonedCallback`、`FilterStateAware`、`FilterState`、`ParameterMaps`、`FilterManager` 和 `Ref` 语义。沿用 `Shapes` 的字段选择与显隐处理，针对部分列命中增加缺列检查。继承、局部内嵌、SQL `@Formula` 和 JOIN 投影直接走已有对象读取路径。关联查询继续用 `AssociationQueries`、`inverseGetAssociatedId`、`Fetcher` 和原有的 View 转换。上游 `CacheEnvironment` 持有 JDBC 连接，`Cache.getAll` 同步返回结果，响应式接口保留工厂的四种方法，用 `CompletionStage` 承载批量操作并在后端按版本条件写入。精确失效复用 G 阶段事务事件，应用不需要注册第二套监听器。

**RC 验收结果**　JDK 21、PostgreSQL 17.12 全量检查 830 项通过，零失败、零跳过，较 G 新增 24 项。覆盖部分命中、投影可见性、异步租户切换、关联 ID、Resolver、事务首读与回滚、清理重试和精确键。两个客户端共用一个可控内存后端，验证失效先完成时，迟到的旧结果无法回填。尚未验证跨进程 Redis 存储。Java 原生程序回归生成模型查询与实体、关联写入回滚，Kotlin 原生程序回归 `inventory` 上的 KSP 实体查询和投影。缓存行为由 JVM 测试验证。

**RC 评审入口**　本轮实际改动超过最初估算。按新增和删除合计，生产源码 1,342 行，测试与夹具 1,113 行，含迁回的上游源码。建议按下表分次核对，每次只看指定方法及相关测试。标有「上游」的文件可直接和 `jimmer-sql` 同包同名文件比对。

[工厂与后端契约](QUARKUS-DESIGN.md#查询缓存) · [写入、消费与重试](QUARKUS-DESIGN.md#事务缓存失效)

| 任务 | 主要改动 | 行为验证 |
| --- | --- | --- |
| RC01 · 契约 | [异步存储](../jimmer-reactive-sql/src/main/java/io/github/flynndi/jimmer/reactive/cache/ReactiveCache.java) 和 [工厂](../jimmer-reactive-sql/src/main/java/io/github/flynndi/jimmer/reactive/cache/ReactiveCacheFactory.java) | [带版本的内存后端](../jimmer-reactive-sql/src/testFixtures/java/io/github/flynndi/jimmer/reactive/testing/TestCache.java) |
| RC01 · 批量读取 | [ReactiveCacheLoader.load](../jimmer-reactive-sql/src/main/java/io/github/flynndi/jimmer/reactive/impl/ReactiveCacheLoader.java) 只补未命中键 | [取消和失败](../jimmer-reactive-vertx/src/test/java/io/github/flynndi/jimmer/reactive/vertx/ReactiveCacheTest.java) 中的 `cancellationWhileReadingCache` 与 `failedAndCancelledMisses` |
| RC02 · 上游回调 | [CacheAbandonedCallback](../jimmer-reactive-sql/src/main/java/org/babyfish/jimmer/sql/cache/CacheAbandonedCallback.java)、[日志](../jimmer-reactive-sql/src/main/java/org/babyfish/jimmer/sql/cache/CacheAbandonedCallbackForLog.java) 和[回调合并](../jimmer-reactive-sql/src/main/java/org/babyfish/jimmer/sql/cache/CompositeCacheAbandonedCallback.java) | 比对上游，`combine` 需跨包调用 |
| RC02 · 工厂注册 | [缓存注册与失效](../jimmer-reactive-sql/src/main/java/io/github/flynndi/jimmer/reactive/cache/ReactiveCaches.java) 和上游 [FilterStateAware](../jimmer-reactive-sql/src/main/java/org/babyfish/jimmer/sql/cache/FilterStateAware.java) | [按受影响类型启用](../jimmer-reactive-vertx/src/test/java/io/github/flynndi/jimmer/reactive/vertx/postgres/PostgresObjectCacheTest.java) 中的 `FilteredFactory` |
| RC02 · 参数 | [过滤器类型](../jimmer-reactive-sql/src/main/java/org/babyfish/jimmer/sql/filter/impl/FilterManager.java)、上游 [ParameterMaps](../jimmer-reactive-sql/src/main/java/org/babyfish/jimmer/sql/cache/ParameterMaps.java) | [租户与数据源](../jimmer-reactive-vertx/src/test/java/io/github/flynndi/jimmer/reactive/vertx/postgres/PostgresObjectCacheTest.java) 中的 `partitionsByFilterValues` |
| RC02 · 异步上下文 | [ReactiveCacheLoader](../jimmer-reactive-sql/src/main/java/io/github/flynndi/jimmer/reactive/impl/ReactiveCacheLoader.java) 的 `objectScope`、`fieldScope` 与 `checkScope` | [借连接与等待缓存时切换租户](../jimmer-reactive-vertx/src/test/java/io/github/flynndi/jimmer/reactive/vertx/ReactiveCacheTest.java) |
| RC03 · 连接归属 | [取得连接后检查事务](../jimmer-reactive-sql/src/main/java/io/github/flynndi/jimmer/reactive/impl/QueryExecution.java) 和 [分页入口](../jimmer-reactive-sql/src/main/java/io/github/flynndi/jimmer/reactive/impl/ReactivePages.java) | [显式连接与锁](../jimmer-reactive-vertx/src/test/java/io/github/flynndi/jimmer/reactive/vertx/postgres/PostgresObjectCacheTest.java) · [未知状态](../jimmer-reactive-vertx/src/test/java/io/github/flynndi/jimmer/reactive/vertx/ReactiveCacheTest.java) |
| RC03 · 框架事务 | [QueryRows.forRead](../jimmer-reactive-sql/src/main/java/io/github/flynndi/jimmer/reactive/impl/QueryRows.java) 与派生客户端 | [Quarkus 首读、写后读与回滚](../quarkus-jimmer-reactive/integration-tests-java/src/test/java/io/github/flynndi/jimmer/reactive/quarkus/it/postgres/cache/QueryCacheTest.java) |
| RC04 | [按 ID 入口](../jimmer-reactive-sql/src/main/java/io/github/flynndi/jimmer/reactive/impl/ReactiveEntitiesImpl.java) 和 [QueryRows.byIds](../jimmer-reactive-sql/src/main/java/io/github/flynndi/jimmer/reactive/impl/QueryRows.java) | [重复 ID、空行与 CHAR 补空格](../jimmer-reactive-vertx/src/test/java/io/github/flynndi/jimmer/reactive/vertx/postgres/PostgresObjectCacheTest.java) |
| RC05 · 投影 | [Shapes](../jimmer-reactive-sql/src/main/java/org/babyfish/jimmer/sql/fetcher/impl/Shapes.java) 裁剪原始实体 | [集合 ID 视图与 SQL 公式](../jimmer-reactive-vertx/src/test/java/io/github/flynndi/jimmer/reactive/vertx/postgres/PostgresIdQueryTest.java) · [View 转换](../jimmer-reactive-vertx/src/test/java/io/github/flynndi/jimmer/reactive/vertx/ReactiveCacheTest.java) |
| RC05 · 关联 | [QueryRows.resolve](../jimmer-reactive-sql/src/main/java/io/github/flynndi/jimmer/reactive/impl/QueryRows.java) 与 [JOIN 选择](../jimmer-reactive-sql/src/main/java/org/babyfish/jimmer/sql/fetcher/impl/JoinFetchFieldVisitor.java) | [关联过滤与 JOIN_IF_NO_CACHE](../jimmer-reactive-vertx/src/test/java/io/github/flynndi/jimmer/reactive/vertx/postgres/PostgresObjectCacheTest.java) |
| RC06 · 取键 | [关联批次](../jimmer-reactive-sql/src/main/java/org/babyfish/jimmer/sql/fetcher/impl/AssociationQueries.java) 与 [索引](../jimmer-reactive-sql/src/main/java/io/github/flynndi/jimmer/reactive/impl/AssociationIndex.java) | [缺失引用和 JOIN 深度](../jimmer-reactive-vertx/src/test/java/io/github/flynndi/jimmer/reactive/vertx/postgres/PostgresPropertyCacheTest.java) |
| RC06 · 合并 | [AssociationLoader.loadCached](../jimmer-reactive-sql/src/main/java/io/github/flynndi/jimmer/reactive/impl/AssociationLoader.java) | [空集合、顺序和局部排序](../jimmer-reactive-vertx/src/test/java/io/github/flynndi/jimmer/reactive/vertx/postgres/PostgresPropertyCacheTest.java) |
| RC07 | [Resolver 参数](../jimmer-reactive-sql/src/main/java/io/github/flynndi/jimmer/reactive/ReactiveTransientResolver.java)、[调用](../jimmer-reactive-sql/src/main/java/io/github/flynndi/jimmer/reactive/impl/ReactiveJSqlClientImpl.java) 和 [结果转换](../jimmer-reactive-sql/src/main/java/io/github/flynndi/jimmer/reactive/impl/TransientValues.java) | [临时属性分区、失败与单键重算](../jimmer-reactive-vertx/src/test/java/io/github/flynndi/jimmer/reactive/vertx/postgres/PostgresPropertyCacheTest.java) |
| RC08 · 客户端 | [Builder 配置](../jimmer-reactive-sql/src/main/java/io/github/flynndi/jimmer/reactive/impl/ReactiveJSqlClientBuilder.java) 与 [Mutiny 入口](../quarkus-jimmer-reactive/runtime/src/main/java/io/github/flynndi/jimmer/reactive/quarkus/MutinyJSqlClient.java) | [多库测试配置](../quarkus-jimmer-reactive/integration-tests-java/src/test/java/io/github/flynndi/jimmer/reactive/quarkus/it/postgres/cache/QueryCacheTest.java) |
| RC08 · 装配 | [按库选择工厂](../quarkus-jimmer-reactive/runtime/src/main/java/io/github/flynndi/jimmer/reactive/quarkus/runtime/ReactiveSqlClientCreator.java) 与 [延迟解析处理器](../quarkus-jimmer-reactive/runtime/src/main/java/io/github/flynndi/jimmer/reactive/quarkus/runtime/cache/ReactiveCacheFlusherCreator.java) | [工厂覆盖和回调合并](../quarkus-jimmer-reactive/integration-tests-java/src/test/java/io/github/flynndi/jimmer/reactive/quarkus/it/postgres/cache/QueryCacheTest.java) |
| RC08 · 消费 | [合并清理目标](../jimmer-reactive-sql/src/main/java/io/github/flynndi/jimmer/reactive/cache/TransactionCacheTargets.java)、[消费调度](../quarkus-jimmer-reactive/runtime/src/main/java/io/github/flynndi/jimmer/reactive/quarkus/runtime/cache/ReactiveCacheFlusherImpl.java) 和 [故障注入](../quarkus-jimmer-reactive/integration-tests-java/src/test/java/io/github/flynndi/jimmer/reactive/quarkus/it/support/TestCache.java) | [提交、失败重试与回滚](../quarkus-jimmer-reactive/integration-tests-java/src/test/java/io/github/flynndi/jimmer/reactive/quarkus/it/postgres/cache/QueryCacheTest.java) |
| RC09 | `getAll` 与 `putAllIfUnchanged` 共用[后端版本](../jimmer-reactive-sql/src/testFixtures/java/io/github/flynndi/jimmer/reactive/testing/TestCache.java) | [两个客户端与一次迟到的旧结果](../jimmer-reactive-vertx/src/test/java/io/github/flynndi/jimmer/reactive/vertx/postgres/PostgresObjectCacheTest.java) 中的 `anotherConsumersFlush` |
| RC10 · 精确范围 | [操作范围](../jimmer-reactive-sql/src/main/java/io/github/flynndi/jimmer/reactive/impl/StatementExecution.java)、[事件键](../jimmer-reactive-sql/src/main/java/io/github/flynndi/jimmer/reactive/impl/ReactiveTriggersImpl.java) 与 [外键前后值](../jimmer-reactive-sql/src/main/java/io/github/flynndi/jimmer/reactive/impl/ReactiveMutationTrigger.java) | [外键迁移与反向关联](../quarkus-jimmer-reactive/integration-tests-java/src/test/java/io/github/flynndi/jimmer/reactive/quarkus/it/postgres/cache/PreciseCacheInvalidationTest.java) |
| RC10 · 日志替换 | [本次标记和日志 ID](../jimmer-reactive-sql/src/main/java/io/github/flynndi/jimmer/reactive/cache/ReactiveTransactionCacheOperator.java) | [无 Databind 时保留全库记录](../jimmer-reactive-vertx/src/test/java/io/github/flynndi/jimmer/reactive/vertx/postgres/PostgresCacheMarkerTest.java) |
| RC10 · 同事务多次写入 | [关联命令](../jimmer-reactive-sql/src/main/java/io/github/flynndi/jimmer/reactive/impl/ReactiveAssociationsImpl.java) 与 [中间表](../jimmer-reactive-sql/src/main/java/io/github/flynndi/jimmer/reactive/impl/ReactiveMiddleTableOperator.java) | [取消、监听器异常与零行操作](../quarkus-jimmer-reactive/integration-tests-java/src/test/java/io/github/flynndi/jimmer/reactive/quarkus/it/postgres/cache/PreciseCacheInvalidationTest.java) |

### DB PostgreSQL 结构校验

接 DI07–DI08、DI12。对照上游 `DatabaseValidators`，映射规则沿用 `EntityManager` 和 `MetadataStrategy`，PostgreSQL 元数据读取放在 Vert.x 适配层。只读检查数据库，建表与迁移由应用负责。

- [x] **DB01 定位当前连接可见的表**（55 + 65 = 120 行）\
  用同一连接解析显式 schema、`search_path` 与带引号的标识符。创建两个同名表和一个大小写敏感表，核对最终选中的表及缺表诊断。
- [x] **DB02 校验物理列**（55 + 60 = 115 行）\
  批量读取列元数据，按上游规则比较缺列、可空性与嵌入列。用 `DatabaseValidationException.Item` 汇总多处差异，跳过计算字段与 `@DatabaseValidationIgnore` 标记的类型或属性。
- [x] **DB03 校验主外键**（55 + 60 = 115 行）\
  按约束和列位置匹配复合主键、外键及目标列。验证同名列指向错误目标时能报告具体属性，虚拟外键按映射规则处理。
- [x] **DB04 校验中间表**（45 + 65 = 110 行）\
  用 `AssociationType` 核对两端列及约束。双向属性指向同一张表时同一错误只报一次，带 schema 的目标能正确匹配。
- [x] **DB05 接入启动选项**（50 + 65 = 115 行）\
  沿用全局 `database-validation-mode`，缺省 `NONE` 不发校验 SQL，`WARNING` 汇总问题后继续启动，`ERROR` 等待异步校验并使启动失败。报告包含数据源、实体属性和数据库对象。
- [x] **DB06 多库启动及失败清理**（10 + 95 = 105 行）\
  让默认库正确、inventory 缺列，再交换两者。检查启动结果、停用库零借用、校验失败后连接归还。用大小为 1 的池验证与事务缓存建表流程之间不会相互等待。

DB01–DB06 保留本阶段 PostgreSQL 范围。DA08 和 DA09 将[结构校验](QUARKUS-DESIGN.md#数据库结构校验)与[事务缓存](QUARKUS-DESIGN.md#事务缓存失效)扩展到五种 Vert.x 数据库。启用事务缓存时，`db-kind`、客户端方言与实际连接产品必须匹配。[TC08](DATABASE-TASKS.md#收敛缓存日志与启动检查) 保留 MySQL 和 MariaDB 的锁语法检查，已移除事务采集要求。验证范围见[逐库验收](DATABASE-TASKS.md#逐库验收)。

**事务缓存**　[TC02、TC04、TC05b](DATABASE-TASKS.md#先验证框架的事务边界) 已通过 PostgreSQL 验收，覆盖事务归属、取消后复用连接和并发消费。五种数据库启用缓存的框架验收及同表双向隔离结果见 [TC09b](DATABASE-TASKS.md#框架与数据库验收)。

**DB 复用与验收**　[校验器](../jimmer-reactive-vertx/src/main/java/io/github/flynndi/jimmer/reactive/vertx/ReactiveDatabaseValidators.java)沿用 `EntityManager`、`MetadataStrategy`、`AssociationType` 和 `DatabaseValidationException.Item`。通过当前 Vert.x 连接读取 PostgreSQL 目录，按关系 OID 和复合外键列对匹配。[映射检查](../jimmer-reactive-vertx/src/test/java/io/github/flynndi/jimmer/reactive/vertx/postgres/PostgresDatabaseValidationTest.java)覆盖同名表、带引号的名称、嵌入列、DOMAIN 与列的非空约束和中间表。启动时默认跳过结构校验。`WARNING` 在双库启动后验证单连接池可继续初始化缓存，随后交替制造两库缺列并复用同一入口执行严格校验。独立 `ERROR` 用例验证阻断启动。[双库测试](../quarkus-jimmer-reactive/integration-tests-java/src/test/java/io/github/flynndi/jimmer/reactive/quarkus/it/postgres/config/DatabaseValidationTest.java) · [启动失败测试](../quarkus-jimmer-reactive/deployment/src/test/java/io/github/flynndi/jimmer/reactive/quarkus/deployment/DatabaseValidationStartupTest.java)

### QX 派生表与集合写入

接 A、D，QX08 另接 M01。仓库已包含 [MutableBaseQueryImpl](../jimmer-reactive-sql/src/main/java/org/babyfish/jimmer/sql/ast/impl/query/MutableBaseQueryImpl.java)、递归查询、CTE 依赖分析和方言渲染器。优先接通现有查询构造路径。

- [x] **QX01 放宽根查询的类型约束**（65 + 45 = 110 行）\
  按上游让根查询容纳 `TableLike<?>`，保留原生实体表入口及对非法顶层 `TableEx` 的限制。Java 与 Mutiny 的原有泛型调用继续编译，更新和删除入口仍校验目标表。
- [x] **QX02 关联表作为根查询**（40 + 60 = 100 行）\
  为 `AssociationTable` 增加专用重载，沿用上游代理检查。按源 ID 查询目标 ID 与名称，对照中间表实际配对，覆盖空集与反向关联。
- [x] **QX03 从派生表查询**（55 + 60 = 115 行）\
  接入 `createBaseQuery` 与 `createQuery(BaseTable)`。内层分组聚合，外层过滤排序，用最终 SQL 验证列别名、参数顺序和投影读回，构建阶段零 I/O。
- [x] **QX04 CTE 依赖顺序**（35 + 65 = 100 行）\
  用前一个 CTE 的聚合值过滤后一层数据，检查多个 CTE 的声明顺序与最终结果，非法引用在借连接前失败。
- [x] **QX04a 递归 CTE**（55 + 65 = 120 行）\
  沿用 `MutableRecursiveBaseQueryImpl` 和 `RecursiveRef`，验证 WeakJoin 的类和 lambda 入口。对三层树核对父子关系、递归终止条件及一次执行。
- [x] **QX05 校验集合写入的目标列**（55 + 55 = 110 行）\
  参考上游 `AbstractInsertFromSelectImpl` 的纯准备部分。目标列重复、引用错误表、冲突键不完整均在渲染前报错，未赋值列可交给数据库默认值。
- [x] **QX06 执行 INSERT … SELECT**（60 + 60 = 120 行）\
  沿用 `InsertFromSelectRenderer` 和 `StatementExecution.update`。从带参数的来源表写入目标表，核对影响行数、默认字段、一次 SQL 及回滚。方言不支持的执行形式在写前明确报告。
- [x] **QX07 指定冲突键**（45 + 60 = 105 行）\
  用已存在和新增的两行验证 `onConflictDoNothing` 只忽略指定键。另一唯一键冲突仍能到达调用方。
- [x] **QX07a 从查询结果执行 UPSERT**（60 + 60 = 120 行）\
  通过 `createUpsert` 同时更新已存在行并插入新行，核对冲突列、赋值来源和最终数据库字段。用显式事务验证两种写入可以一起回滚。
- [x] **QX08 集合写入中间表**（50 + 60 = 110 行）\
  以 `AssociationTable` 为目标，从筛选后的两端 ID 生成关联。验证列方向、复合冲突键、重复执行的计数及外部回滚。
- [x] **QX09 读取 RETURNING 投影**（55 + 65 = 120 行）\
  改用返回行通道和已有 Reader 读取实际写入行。断言生成列、默认值和被跳过的冲突行，按键比对结果，覆盖触发器或方言不支持的组合在首写前报错。

**QX 复用与验收**　[派生表、CTE 与递归](../jimmer-reactive-vertx/src/test/java/io/github/flynndi/jimmer/reactive/vertx/postgres/PostgresBaseQueryTest.java)直接使用 Jimmer 的 `MutableBaseQuery`、`MutableRecursiveBaseQuery`、`RecursiveRef` 和 WeakJoin。[中间表测试](../jimmer-reactive-vertx/src/test/java/io/github/flynndi/jimmer/reactive/vertx/postgres/PostgresAssociationsTest.java)同时验证关联查询与写入方向。嵌套查询绑定父语句和合并分支时检查客户端身份。跨库或跨绑定连接的子查询、派生表、递归分支与集合写入在借连接前失败。集合写入只接通方言可执行的原生单条语句，仍走 `StatementExecution` 和 Reader。逐行生成主键、目标事务监听器、逻辑删除或受过滤限制的中间表等组合在借连接前拒绝。[写前校验](../jimmer-reactive-vertx/src/test/java/io/github/flynndi/jimmer/reactive/vertx/InsertFromSelectValidationTest.java) · [写入及回滚](../jimmer-reactive-vertx/src/test/java/io/github/flynndi/jimmer/reactive/vertx/postgres/PostgresInsertFromSelectTest.java)

**QX05–QX09 分段 Review**　[ReactiveAbstractInsertFromSelectImpl](../jimmer-reactive-sql/src/main/java/io/github/flynndi/jimmer/reactive/impl/ReactiveAbstractInsertFromSelectImpl.java)沿用上游 `AbstractInsertFromSelectImpl` 的赋值、冲突分析、方言上下文和重载。迁入的代码超过初始估算。可先看 220–264 行的异步执行边界和 336–352 行的能力检查，再按下表核对其余部分。

| 检查项 | 行段 | 核对内容 |
| --- | --- | --- |
| 构造与赋值 | 1–128、129–219 | 来源绑定、目标类型、重复列与跨表赋值 |
| 写入前的准备 | 265–335、353–487 | 隐式列、方言能力与冲突目标 |
| 冲突条件 | 488–589、590–687 | 更新表达式、唯一键、返回列 |
| 方言渲染 | 688–793、794–909、910–1014、1015–1149 | 来源投影、目标别名、更新谓词与能力探测 |
| 结果和 AST | 1150–1286、1287–1383、1384–1457 | 返回行通道、Tuple 重载和表达式访问 |

### KD Kotlin 查询与命令 DSL

接 KT04–KT11。以[上游 Kotlin 调用体验](QUARKUS-DESIGN.md#kotlin-调用体验的设计约束)为标准，执行仍走现有响应式核心。KD 负责两种 Kotlin 客户端共用的构造逻辑与协程终结方法，MK 负责 Quarkus 的 Uni 入口。第一组按 KD01–KD05、MK01–MK02a 验收同一段分页查询。

- [x] **KD01 复用上游查询接收者**（55 + 60 = 115 行）\
  在 [ReactiveKMutableRootQuery](../jimmer-reactive-sql-kotlin/src/main/kotlin/io/github/flynndi/jimmer/reactive/kt/ReactiveKMutableRootQuery.kt) 实现纯构造接口 `KMutableQuery<KNonNullTable<E>>`。复用官方表、子查询工厂和表达式转换。用已有 `where`、`where +=`、`subQuery`、`wildSubQuery` 检查条件与绑定值。
- [x] **KD02 保留业务扩展函数**（45 + 60 = 105 行）\
  在 `KMutableQuery<KNonNullTable<Book>>` 上声明 `byName`，用官方可空谓词、`orderBy` 和 `id.asc()`。验证空关键字省略条件，非空关键字与稳定排序进入同一条 SQL。另用分组查询检查 `groupBy` 和 `having`。
- [x] **KD03 从投影得到可配置查询**（60 + 60 = 120 行）\
  让 `select` 保留投影及后续查询选项，拆开 [当前立即执行的入口](../jimmer-reactive-sql/src/main/java/io/github/flynndi/jimmer/reactive/impl/ReactiveJSqlClientImpl.java) 的构造与执行。沿用既有 `executeQuery { select(…) }` 用例，避免依靠 lambda 返回类型区分同名重载。验证无 JDBC 入口、无同步终结方法。
- [x] **KD04 支持两种查询写法**（55 + 65 = 120 行）\
  接入 `createQuery(Book::class) { … }.execute()` 与 `executeQuery(Book::class, limit = 5) { … }`。核对两个调用的 SQL 和参数一致，构造查询不借连接。由同一查询派生 `distinct`、`limit`、`offset` 的不同版本，互不改变。
- [x] **KD05 按上游写法分页**（50 + 65 = 115 行）\
  沿用 P 阶段分页执行。用设计文档的 `fetchBy` 查询验证 `fetchPage(pageIndex, pageSize)`、`fetchSlice` 和 `fetchUnlimitedCount`。检查总数、页内顺序和未加载字段，不把完整列表取回后再切页。
- [x] **KD06 单行与可空结果**（45 + 65 = 110 行）\
  用 `SingleResultMode` 对齐 `fetchOne`、`fetchOneOrNull`、`fetchFirst`、`fetchFirstOrNull`。核对无行、多行和一行可空列。`exists()` 复用当前存在性查询，保留协程取消行为。
- [x] **KD07 多列投影**（70 + 50 = 120 行）\
  复用 A 阶段的 Tuple2–Tuple9 和 TupleMapper。编译 `select(table.id, table.subtitle)` 并保留第二列可空性。
- [x] **KD07a DTO 投影**（40 + 55 = 95 行）\
  复用 A07 的 DTO 映射，用 KSP 生成的 View 验证根投影和嵌套字段只映射一次。缺行和可空属性分别核对返回类型。
- [x] **KD08 对齐 Kotlin 实体入口**（55 + 65 = 120 行）\
  保留 `sql.entities`、`Book::class` 和 Fetcher 的调用方式。补齐 `findByIds`，接 E01–E02 后加入 `findOneById`、`findMapByIds`。复用 A13 与 KT10 的根过滤和关联过滤用例。
- [x] **KD09 支持尾随 lambda 保存**（55 + 65 = 120 行）\
  对现有保存命令接入 `save(book) { setMode(…) }` 和 `saveCommand(book) { … }.execute(fetcher)`。保留 `save(book)` 现有调用与结果访问。验证 `modifiedEntity`、`isAccepted`、生成主键以及显式投影。随 B 阶段接入命令的三个策略开关。[协程与事务](../jimmer-reactive-sql-kotlin/src/test/kotlin/io/github/flynndi/jimmer/reactive/kt/postgres/PostgresKotlinEntitiesTest.kt)
- [x] **KD10 补齐集合 MERGE 的核心行为**（55 + 65 = 120 行）\
  从已有子项按 ID 关联的形状开始。父项原有子项 1、2，本次只提交 1，MERGE 保留 2，REPLACE 按解关联策略处理 2。先用响应式核心和 PostgreSQL 固定这一区别。
- [x] **KD10a 合并新增和已有子项**（55 + 65 = 120 行）\
  在已有关联中同时传入可更新的子项及新子项。验证既有行更新、新行主键回填、未传子项保留。第二次写入失败时用同一外部事务回滚，按表核对结果。
- [x] **KD11 保留 Kotlin 重载的默认值**（45 + 65 = 110 行）\
  显式传 `mode` 时，`save` 默认 MERGE，`saveCommand` 默认 REPLACE。另测无模式调用及显式覆盖 `associatedMode`。用 KD10 的同一组数据分别检查最终关联，未支持的保存形状在首写前拒绝。
- [x] **KD12 批量保存与属性引用**（55 + 65 = 120 行）\
  使用 `saveEntities` 和 `saveEntitiesCommand`，按上游重载分别验证默认关联策略。检查每项结果、总影响行数以及通过实体类型和属性引用读取的计数。覆盖 KSP Input 的转换边界。
- [x] **KD13 直接更新和删除**（55 + 65 = 120 行）\
  将 `createUpdate`、`createDelete` 的接收者 DSL 及 `executeUpdate`、`executeDelete` 快捷入口接到 D 阶段。验证 `set(table.name, …)` 和可选谓词的 SQL、影响行数与回滚。
- [x] **KD14 组合查询与行锁**（55 + 65 = 120 行）\
  复用 A11–A12 的 `union`、`unionAll` 以及 P 阶段的 `forUpdate`。用同一事务读取被锁的目标行。组合查询的参数编号连续，终结方法保持异步。
- [x] **KD15 让现有 Kotlin 业务代码成为验收用例**（10 + 95 = 105 行）\
  扩展 [Kotlin 编译用例](../jimmer-reactive-sql-kotlin/src/test/kotlin/io/github/flynndi/jimmer/reactive/kt/KotlinQueryCompilationTest.kt)。固定查询辅助函数、分页、可空列和保存命令的消费端代码。保留对 JDBC 连接、同步执行和泄漏根查询的 Specification 的编译反例。用真实 KSP 模型执行正例。

**KD 复用与验收**　[接收者](../jimmer-reactive-sql-kotlin/src/main/kotlin/io/github/flynndi/jimmer/reactive/kt/ReactiveKMutableRootQuery.kt)委托官方 `KMutableQuery`，投影不暴露 JDBC 执行入口。[真实查询](../jimmer-reactive-sql-kotlin/src/test/kotlin/io/github/flynndi/jimmer/reactive/kt/postgres/PostgresKotlinConfigurableQueryTest.kt)覆盖分页、分组、可空列、组合、行锁和 KSP DTO。[编译测试](../jimmer-reactive-sql-kotlin/src/test/kotlin/io/github/flynndi/jimmer/reactive/kt/KotlinQueryCompilationTest.kt)验证业务扩展和类型边界。

- [保存和解关联](../jimmer-reactive-vertx/src/test/java/io/github/flynndi/jimmer/reactive/vertx/postgres/PostgresChildSaveTest.java)沿用 `AssociatedSaveMode`、`InsertPlan` 和已有保存命令。新子项返回生成 ID。带标量修改的子项必须有已存在的 ID，通过归属检查后才更新。重复 ID、嵌套关联等不支持的形状在写前拒绝。[子项拦截测试](../jimmer-reactive-vertx/src/test/java/io/github/flynndi/jimmer/reactive/vertx/postgres/PostgresCascadeInterceptorTest.java)核对新增和更新时父引用的传入与保护。多条写入由调用方的事务保证原子性。
- [Kotlin 写入](../jimmer-reactive-sql-kotlin/src/test/kotlin/io/github/flynndi/jimmer/reactive/kt/postgres/PostgresKotlinMutationsTest.kt)用同一组数据验证直接保存与命令重载的默认关联策略。沿用官方 `KSimpleSaveResult`、`KBatchSaveResult`。[属性计数](../jimmer-reactive-sql-kotlin/src/test/kotlin/io/github/flynndi/jimmer/reactive/kt/KotlinSaveResultTest.kt)按原生 `AffectedTable` 区分实体表和中间表。
- [直接更新和删除](../jimmer-reactive-sql-kotlin/src/main/kotlin/io/github/flynndi/jimmer/reactive/kt/ReactiveKMutations.kt)复用 `KFilterable` 与 D 阶段执行逻辑。KSP 的赋值表达式绑定本次语句的表，事务监听器锁行后保留该绑定，只按已锁 ID 写入。

### MK Kotlin 的 Uni 入口

接 L03、K04i、KT08。`MutinyKSqlClient` 是 Quarkus 的可选 Kotlin 入口。与 KD 共享接收者、查询构造和命令配置，执行 SQL 的方法返回惰性 Uni。新增 Kotlin 业务能力时，同步补齐对应的 Uni 方法和消费端用例。

- [x] **MK01 共享查询构造与执行**（45 + 60 = 105 行）\
  接 KD03–KD04。让 Kotlin 模块提供共同的查询构造与异步执行路径。协程端在终结处 `await`，Uni 端延迟启动 Stage。用 KT04a 的隐式子查询对比 SQL、参数和返回类型。
- [x] **MK02 注入并订阅 Kotlin 查询**（55 + 65 = 120 行）\
  L03 已验证按库注册、可空列 `Uni<List<String?>>` 和每次订阅重建查询。继续用可计数的连接管理器验证组装零借用，两次订阅各执行一次，覆盖组装后才进入事务的场景。
- [x] **MK02a 用相同的 Kotlin 查询体分页**（50 + 65 = 115 行）\
  接 KD05。复用 KD02 的 `byName` 和设计文档的 `createQuery { … }.fetchPage(…)`。从同一 Uni 在两个租户上下文中订阅，断言参数和结果分别取自本次订阅，分页结果为 `Uni<Page<Book>>`。
- [x] **MK02b 查询终结方法对齐**（60 + 60 = 120 行）\
  随 KD06、KD07–KD07a、KD14 逐项核对单行、Tuple、DTO、组合查询与行锁。编译器应拒绝把可空列投影当作 `Uni<List<String>>`，同步辅助函数在两个 DSL 中共用。
- [x] **MK02c Kotlin 保存配置与派生过滤器**（50 + 55 = 105 行）\
  随 B 阶段接入 KD09 的保存写法和 `filters { … }`。验证显式投影、重复订阅和派生客户端的过滤器隔离。[Uni 订阅与投影](../quarkus-jimmer-reactive/integration-tests-kotlin/src/test/kotlin/io/github/flynndi/jimmer/reactive/quarkus/it/postgres/KotlinClientTest.kt) · [Kotlin 过滤器](../quarkus-jimmer-reactive/integration-tests-kotlin/src/test/kotlin/io/github/flynndi/jimmer/reactive/quarkus/it/postgres/KotlinFilterTest.kt)
- [x] **MK03 对齐实体与保存入口**（55 + 65 = 120 行）\
  接 KD08–KD09。验证 `sql.entities`、`findById(Book::class, id)`、`save(book) { … }.map { it.modifiedEntity }`。缺行作为空值交付，保存失败时后续 `chain` 不运行。
- [x] **MK03a 批量与写命令对齐**（55 + 65 = 120 行）\
  接 KD11–KD13。用相同的命令配置验证关联默认值、批量写入和直接 DML。构造和配置命令时零 SQL，每次订阅独立执行。失败或取消后不重放后续写入。
- [x] **MK04 共享连接与声明式事务**（50 + 65 = 115 行）\
  复用 Mutiny 的 `withConnection`。在安全 duplicated context 调用返回 Uni 的 `@Transactional` CDI 方法，交替使用同一数据源的 Java 与 Kotlin Mutiny 客户端。核对相同后端 PID 和事务 ID，外层抛错后两次写入均回滚。
- [x] **MK05 验证取消与 API 覆盖**（15 + 85 = 100 行）\
  把 KT08 的关联批次挂起后取消 Uni，验证在途 SQL 结束后只释放一次连接。让 KD15 的 Kotlin 业务样例共用查询体，分别编译协程和 Uni 终结调用。对照源码签名检查默认参数、可空性和扩展函数，避免将 JVM 的 `Continuation` 计作业务参数。

**MK 复用与验收**　两种 Kotlin 客户端复用同一查询体、保存配置与 DML 接收者。Quarkus 适配器借用 `MutinyJSqlClient.execute` 的订阅和取消路径。[编译对照](../quarkus-jimmer-reactive/integration-tests-kotlin/src/test/kotlin/io/github/flynndi/jimmer/reactive/quarkus/it/MutinyKQueryCompilationTest.kt)验证空安全、可空 ID、具名参数及业务扩展。显式模式沿用上游部分配置块的边界。上游的完整保存接口还要求当前执行层不支持的选项，两端共用 `ReactiveKSaveCommandPartialDsl` 与 `ReactiveKSaveCommandDsl`，分别覆盖已接通的策略。[订阅](../quarkus-jimmer-reactive/integration-tests-kotlin/src/test/kotlin/io/github/flynndi/jimmer/reactive/quarkus/it/MutinyKQueryTest.kt)、[投影](../quarkus-jimmer-reactive/integration-tests-kotlin/src/test/kotlin/io/github/flynndi/jimmer/reactive/quarkus/it/postgres/PostgresMutinyKQueryTest.kt)和[实体与写命令](../quarkus-jimmer-reactive/integration-tests-kotlin/src/test/kotlin/io/github/flynndi/jimmer/reactive/quarkus/it/postgres/KotlinClientTest.kt)验证重复订阅。[混合事务](../quarkus-jimmer-reactive/integration-tests-kotlin/src/test/kotlin/io/github/flynndi/jimmer/reactive/quarkus/it/postgres/MutinyKTransactionTest.kt)用数据库记录的 PID 和事务 ID 核对共享与回滚。[取消测试](../quarkus-jimmer-reactive/integration-tests-kotlin/src/test/kotlin/io/github/flynndi/jimmer/reactive/quarkus/it/MutinyKCancellationTest.kt)挂起第一批关联查询，取消后等待在途结果到达，确认后续查询及写入没有启动，连接只归还一次。

**DB、QX、KD、MK 全量验收**　使用下方 PostgreSQL 17.12 真库环境，清理 KSP 消费模块后执行 `check --rerun-tasks`。共 882 项通过，失败、错误、跳过均为 0。SQL 模块 393 项，Vert.x 355 项，Kotlin 消费端 35 项，Quarkus deployment 11 项，Java 集成 70 项，Kotlin 集成 18 项。两个 GraalVM 原生应用也已重新构建并连接 PostgreSQL 通过冒烟测试，Java 覆盖生成模型、实体及关联回滚，Kotlin 覆盖 inventory 库 KSP 实体和投影查询。其余新增用例在 JVM 验证。

### KC Quarkus 协程接入

接 KT08、L03、MK04。对照上游 `JSqlClient.toKSqlClient()` 和旧扩展的 `JimmerProcessor.generateKSqlClientBeans`。直接复用 `ReactiveKSqlClient`、同库 Java 客户端和已有的 KSP DSL。上游 `KSqlClient.transaction` 要求同步返回值，这里沿用 Quarkus 的 Uni 事务边界。[注入和调用示例](QUARKUS-DESIGN.md#在-quarkus-注入-kotlin-客户端)

- [x] **KC01 按数据源注入协程客户端**（30 + 50 = 80 行）\
  复用 `clientBean` 的限定符、激活条件和已有 Java Bean。Kotlin 模块在扩展中只作 `compileOnly` 依赖。[注册测试](../quarkus-jimmer-reactive/integration-tests-kotlin/src/test/kotlin/io/github/flynndi/jimmer/reactive/quarkus/it/KotlinClientRegistrationTest.kt)覆盖仅具名库、禁用库、Java 模式和关闭扩展。[双库查询](../quarkus-jimmer-reactive/integration-tests-kotlin/src/test/kotlin/io/github/flynndi/jimmer/reactive/quarkus/it/postgres/KotlinClientTest.kt)核对缓存共享和 Provider 创建次数。
- [x] **KC02 在订阅时启动挂起逻辑**（30 + 60 = 90 行）\
  [`ReactiveKSqlClient.uni`](../quarkus-jimmer-reactive/runtime/src/main/kotlin/io/github/flynndi/jimmer/reactive/quarkus/ReactiveKSqlClientExtensions.kt) 在 Mutiny `withContext` 中检查订阅上下文。直接传 `completionStage` 工厂可能先恢复组装时的 CDI 状态，改变安全标志。同一个 Uni 应拒绝普通线程和显式不安全的上下文，在两个安全上下文中分别恢复。用 `runOnContext` 调度协程，沿用 `future` 传递结果与取消。
- [x] **KC03 验证挂起后的事务归属**（0 + 65 = 65 行）\
  [混合事务测试](../quarkus-jimmer-reactive/integration-tests-kotlin/src/test/kotlin/io/github/flynndi/jimmer/reactive/quarkus/it/postgres/MutinyKTransactionTest.kt)让协程与 Mutiny 各写一行，比较 PostgreSQL 记录的后端 PID 与事务 ID。异常和挂起后访问另一数据源都应回滚。
- [x] **KC04 验证双向取消和连接复用**（0 + 50 = 50 行）\
  分别在写入后取消协程 Job、在协程等待时取消订阅。检查数据库无残留、协程退出，随后在同一上下文用单连接池提交下一笔事务。执行中的驱动取消边界见 KT08 和 K11。
- [x] **KC05 对照具名库过滤结果**（0 + 25 = 25 行）\
  [过滤器测试](../quarkus-jimmer-reactive/integration-tests-kotlin/src/test/kotlin/io/github/flynndi/jimmer/reactive/quarkus/it/postgres/KotlinFilterTest.kt)核对关联子查询和过滤器创建次数。[原生应用](#quarkus-native-image-冒烟)在 `inventory` 上分别通过协程和 Mutiny 查询 `Book(7)`，确认两端投影都只读到 `Stock`。

**KC 全量验收**　清理 KSP 消费模块后在 PostgreSQL 17.12 上执行 `check --rerun-tasks`，887 项通过，失败、错误、跳过均为 0。Kotlin 集成测试共 23 项，包含协程与 Mutiny 共用事务、跨库保护、取消和上下文切换。Java 集成 70 项，Quarkus deployment 11 项，Kotlin 消费端 35 项，SQL 模块 393 项，Vert.x 355 项。

### 可选集成与迁移边界

以下保留为范围评审项。旧扩展已有对应功能，是否纳入本项目由使用场景决定。选中某项后先验证表中第一条行为，再按上面的粒度拆余下实现。

| 旧扩展能力 | 建议的第一项验证 |
| --- | --- |
| `SqlClients` 手动工厂 | 复用 DI 和 H 的装配顺序构造独立客户端。关闭托管注册仍可使用显式连接管理器，销毁独立实例只释放自己的依赖。 |
| 两套 Repository | 先对照 `JavaRepository` / `KotlinRepository` 完成一次按 ID 查询，再独立评估 `JRepository` / `KRepository` 的派生查询解析与代理生成。 |
| Redis 绑定 | 接 RC09，用两个应用实例验证共享失效及旧读回填保护，再决定对象、哈希和本地缓存的组合。 |
| Jackson 模型模块与 HTTP 异常 | DI11 只负责数据库 JSON 列。另用一个未加载关联的实体验证 HTTP 输出，再对照 `error-translator.*` 验证状态码与调试信息开关。 |
| TS、OpenAPI、Swagger UI 与 Dev UI | 先确认是否需要 `client.*` 配置和开发期页面。首例从返回 Uni 的端点生成实体响应模型，验证类型解包和 URI 前缀。 |
| 微服务 | 将 `micro-service-name` 与 `MicroServiceExchange` 一起评估。先验证一次跨服务批量取关联，检查失败传播与请求取消。 |

旧扩展的 JDBC 批处理开关、JDBC 连接探测、JTA 执行器及已失效的 `database-validation.catalog/schema` 不列迁移任务。事务缓存继续按数据源配置 `transaction-cache.flush-interval`。Quarkus 4.0.1 的 [afterCommit 回调](QUARKUS-DESIGN.md#资源策略和限制) 在回滚与取消后也会执行，消费资格始终以独立事务可见的失效记录为准。

## 验收方法

从项目根目录运行 `./gradlew test` 可完成离线测试。真库测试按库运行，`./gradlew integrationTest` 汇总所有数据库和跨库用例。各库准备步骤见[逐库验收](DATABASE-TASKS.md#逐库验收)。以下命令可单独验证核心模块。

```sh
./gradlew :jimmer-reactive-sql:test
./gradlew :jimmer-reactive-sql-kotlin:check
./gradlew :jimmer-reactive-vertx:test --tests '*ReactiveQueryCompilationTest' --tests '*GeneratedModelTest'
./gradlew :jimmer-reactive-vertx:postgresTest
```

1. **API 与作用域。** Client 便捷方法和 `getEntities()` 使用相同的连接作用域，过期的绑定连接会使查询和命令失败。编译测试覆盖同步终结方法及 JDBC 连接不能传入公开 API。[编译测试](../jimmer-reactive-vertx/src/test/java/io/github/flynndi/jimmer/reactive/vertx/ReactiveQueryCompilationTest.java) · [连接作用域](../jimmer-reactive-vertx/src/test/java/io/github/flynndi/jimmer/reactive/vertx/postgres/BoundClientTest.java)
2. **模型生成。** 同版本官方 APT 生成的 Draft、Table、Fetcher 能编译使用，生成表基类来源唯一。Kotlin 适配模块和独立消费端验证 KSP 模型的生成、类路径和加载状态。[GeneratedModelTest](../jimmer-reactive-vertx/src/test/java/io/github/flynndi/jimmer/reactive/vertx/GeneratedModelTest.java)
3. **真库行为。** 查询用固定数据和预期 SQL、参数、字段加载状态与对象图验收。保存以写入顺序、受影响行以及另一条连接能否观察到提交或回滚为准。命令级 `setTransactionRequired(false)` 覆盖 Client 的严格模式，调用方已开启的事务仍能回滚。[Book 查询](../jimmer-reactive-vertx/src/test/java/io/github/flynndi/jimmer/reactive/vertx/postgres/PostgresBookQueryTest.java) · [事务覆盖和回滚](../jimmer-reactive-vertx/src/test/java/io/github/flynndi/jimmer/reactive/vertx/postgres/PostgresSaveTransactionTest.java)

### PostgreSQL 真库测试

`./gradlew postgresTest` 覆盖两个驱动、Kotlin、[Spring Boot](SPRING-BOOT-TASKS.md#运行本轮测试) 和 Quarkus。默认连接 [NativeDatabases.POSTGRES](../jimmer-reactive-sql/src/testFixtures/java/io/github/flynndi/jimmer/reactive/testing/NativeDatabases.java) 的 `localhost:5432/test`，测试账号为 `root`，密码为 `123456`。Quarkus 的双库用例还需要同一实例上的 `inventory` 库。[缓存分区测试](../quarkus-jimmer-reactive/integration-tests-java/src/test/java/io/github/flynndi/jimmer/reactive/quarkus/it/postgres/cache/QueryCacheTest.java) 通过 `@TestProfile` 将两个池指向同一个库，检查共享日志表中的数据源隔离。

Quarkus 集成测试已关闭 Dev Services。Java 和 Kotlin 各自复用一份[包含驱动扩展的测试应用模型](../quarkus-jimmer-reactive/build.gradle.kts)，按套件和 `@TestProfile` 选择数据源。使用上述本机约定即可运行，无需导出环境变量。真库任务每次重新执行，数据库不可用时直接失败。S 阶段用例需要创建 schema，测试结束后清理。

| Quarkus 模块 | 可用任务 |
| --- | --- |
| `integration-tests-java` | `postgresTest`、[`sqlserverTest`](DATABASE-TASKS.md#sql-server-验收记录)、[`oracleTest`](DATABASE-TASKS.md#oracle-验收记录) |
| `integration-tests-java` 跨库 | [`postgresMysqlTest`](DATABASE-TASKS.md#dq-验收记录) 需要 PostgreSQL 和 MySQL，[`mysqlMariadbTest`](DATABASE-TASKS.md#mariadb-验收记录) 需要 MySQL 和 MariaDB |
| `integration-tests-kotlin` | `postgresTest`、`mysqlTest`、`mariadbTest`、`sqlserverTest`、`oracleTest` |

单独运行时用模块路径限定任务。Kotlin 的[单库用例](../quarkus-jimmer-reactive/integration-tests-kotlin/src/test/kotlin/io/github/flynndi/jimmer/reactive/quarkus/it/KotlinDatabaseTest.kt) 和 [PostgreSQL 混合事务](../quarkus-jimmer-reactive/integration-tests-kotlin/src/test/kotlin/io/github/flynndi/jimmer/reactive/quarkus/it/postgres/MutinyKTransactionTest.kt) 验证两个 Mutiny 客户端交叉读写 KSP 模型、同一事务回滚。

```sh
./gradlew :quarkus-jimmer-reactive:integration-tests-java:postgresTest
./gradlew :quarkus-jimmer-reactive:integration-tests-kotlin:mariadbTest
```

本机没有测试库且 5432 端口空闲时，可以用 Docker 临时启动 PostgreSQL。端口仅绑定本机，退出子 Shell 时删除容器。

```sh
(
  set -e
  pg=$(docker run -d --rm -p 127.0.0.1:5432:5432 --tmpfs /var/lib/postgresql/data \
      -e POSTGRES_DB=test -e POSTGRES_USER=root -e POSTGRES_PASSWORD=123456 postgres:17-alpine)
  trap 'docker rm -f "$pg" >/dev/null' EXIT
  for i in $(seq 1 30); do
    docker exec "$pg" pg_isready -q -h 127.0.0.1 -U root -d test && break
    sleep 1
  done
  docker exec "$pg" createdb -U root inventory
  ./gradlew postgresTest
)
```

### Quarkus Native Image 冒烟

在项目根目录运行。将 `JAVA_HOME` 指向 JDK 21，`GRAALVM_HOME` 指向安装了 `native-image` 的 GraalVM。本次使用 Oracle GraalVM 25.0.4.1.1 构建 macOS arm64 可执行文件。

**H2 示例**直接运行 [JimmerHttpIT](../quarkus-jimmer-reactive/integration-tests-java/src/integrationTest/java/io/github/flynndi/jimmer/reactive/quarkus/it/resource/JimmerHttpIT.java)，无需外部数据库。JVM 包和 Native 可执行文件共用同一组 HTTP 断言。

```sh
./gradlew :quarkus-jimmer-reactive:integration-tests-java:quarkusIntTest
./gradlew :quarkus-jimmer-reactive:integration-tests-java:testNative \
  -Dquarkus.native.enabled=true -Dquarkus.package.jar.enabled=false
```

**单驱动真库验收**使用独立的命令行入口，验证无 Jackson Databind 时的查询和事务回滚。

```sh
./gradlew :quarkus-jimmer-reactive:native-smoke:quarkusBuild \
  -Dquarkus.native.enabled=true -Dquarkus.package.jar.enabled=false \
  -PsmokeDbKind=postgresql \
  -Dquarkus.native.additional-build-args=-Ob,-J-XX:ActiveProcessorCount=4 \
  -Dquarkus.native.native-image-xmx=6g
```

[命令行模块](../quarkus-jimmer-reactive/native-smoke/build.gradle.kts) 不发布，直接运行 [NativeSmoke](../quarkus-jimmer-reactive/native-smoke/src/main/java/io/github/flynndi/jimmer/reactive/quarkus/it/smoke/NativeSmoke.java)。通过 `-PsmokeDbKind` 同时选择客户端依赖和该模块的 `quarkus.datasource.db-kind`，可选 `postgresql`（默认）、`mysql`、`mariadb`、`mssql` 或 `oracle`，每次只打包目标客户端。它与 H2 示例分别构建，不引入 REST、Jackson Databind 或 Vert.x JDBC Client。MySQL 与 MariaDB 共用 `quarkus-reactive-mysql-client`。去掉 `-Dquarkus.native.*` 和 `-Dquarkus.package.jar.enabled=false` 可先构建 JVM 包。各库的 JVM、Native 构建和原生运行结果见[逐库验收](DATABASE-TASKS.md#逐库验收)。

将 `QUARKUS_DATASOURCE_REACTIVE_URL`、`QUARKUS_DATASOURCE_USERNAME`、`QUARKUS_DATASOURCE_PASSWORD` 指向目标测试库。下例为允许创建 schema 的 PostgreSQL。[默认配置](../quarkus-jimmer-reactive/native-smoke/src/main/resources/application.properties) 要求写操作使用事务，池大小为 2。一条连接观察提交结果，另一条连接执行 Jimmer 事务。

```sh
QUARKUS_DATASOURCE_REACTIVE_URL=postgresql://root:123456@localhost:5432/test \
QUARKUS_JIMMER_REACTIVE_DEFAULT_SCHEMA="jr_native_$(date +%s)_$$" \
  ./quarkus-jimmer-reactive/native-smoke/build/native-smoke-*-runner
```

其余四种数据库运行时不设置 `QUARKUS_JIMMER_REACTIVE_DEFAULT_SCHEMA`，使用默认 schema 中尚无 `jr_tx_entry` 表的独立测试库。程序创建并清理本次用表，验证实体删除、保存、APT 查询、提交前事件和回滚。关联写入和锁定查询沿用 PostgreSQL 用例。

PostgreSQL 17.12 上，原生进程在同一事务中先按 ID 删除预置记录 300，再调用模型指定的主键生成器，使用生成的 Table 读回 ID 301，由临时字段 Resolver 计算 `entry-301`，再用 `insertIfAbsent` 写入一条关注关系。CDI 观察者依次收到 `DELETE 300`、`INSERT 301` 和 `ATTACH 7`。触发预期异常后，独立观察连接确认记录 300 已恢复，记录 301 和新增的中间表关系均不存在。程序清理本次创建的 schema，输出 `Native generated-model query and PostgreSQL entity and association rollback passed` 并以 0 退出。用例覆盖 Java APT 模型、按类创建的 Provider 策略和响应式临时字段。扩展登记实体清单及模型反射信息，将 Jimmer 的可选 JSON 探测延后到运行时，内存行适配器无需注册 `ResultSet` 动态代理。[原生元数据](../quarkus-jimmer-reactive/deployment/src/main/java/io/github/flynndi/jimmer/reactive/quarkus/deployment/JimmerReactiveNativeProcessor.java)

**L06、KC · Kotlin 具名客户端**　使用上面的 GraalVM，运行时指定 `inventory` 连接地址。测试应用配置 inventory 池大小为 1，在临时表中插入两行，验证协程和 Mutiny 两种客户端的 KSP 实体查询及属性投影使用同一库，且都应用了该库的 Kotlin 过滤器。[原生入口](../quarkus-jimmer-reactive/integration-tests-kotlin/src/main/kotlin/io/github/flynndi/jimmer/reactive/quarkus/it/KotlinNativeSmoke.kt)

```sh
./gradlew :quarkus-jimmer-reactive:integration-tests-kotlin:quarkusBuild \
  -Dquarkus.native.enabled=true -Dquarkus.package.jar.enabled=false \
  -Dquarkus.package.main-class=kotlin-smoke \
  -Dquarkus.native.additional-build-args=-Ob,-J-XX:ActiveProcessorCount=4 \
  -Dquarkus.native.native-image-xmx=6g
QUARKUS_DATASOURCE__INVENTORY__REACTIVE_URL=postgresql://root:123456@localhost:5432/inventory \
  ./quarkus-jimmer-reactive/integration-tests-kotlin/build/integration-tests-kotlin-0.1.0-preview-runner
```

两个原生程序均已在 macOS arm64 上连接 PostgreSQL 17.12 并以 0 退出。Kotlin 程序读取 `Book(7)` 并投影书名，输出 `Native Kotlin Mutiny and coroutine KSP queries passed on inventory`。同一入口通过 `-Dquarkus.package.main-class=kotlin-smoke` 构建 JVM 包后也已运行通过。扩展为 KSP 登记 `Draft$$.INSTANCE`、`getType()` 和存在时的 `$DefaultImpls`，由测试应用的 `quarkus-kotlin` 扩展提供通用反射资源。

### Review 记录

**S10 · 图书写入等待书店主键**　前置 S09。执行链见 [ReactiveSimpleEntitySaveCommandImpl](../jimmer-reactive-sql/src/main/java/io/github/flynndi/jimmer/reactive/impl/ReactiveSimpleEntitySaveCommandImpl.java)，时序见 [InsertCascadeTest](../jimmer-reactive-vertx/src/test/java/io/github/flynndi/jimmer/reactive/vertx/InsertCascadeTest.java)。

- 可控连接挂起书店插入时只有一条 SQL。返回 ID 91 后图书参数为 `["child", 91]`，第二次返回 ID 23。全程借还各一次。父 ID 缺失或取消时不再插入图书。
- PostgreSQL 17 使用上面的 `postgresTest` 命令验证。[PostgresSaveTest](../jimmer-reactive-vertx/src/test/java/io/github/flynndi/jimmer/reactive/vertx/postgres/PostgresSaveTest.java) 的 3 个用例和 [PostgresSaveTransactionTest](../jimmer-reactive-vertx/src/test/java/io/github/flynndi/jimmer/reactive/vertx/postgres/PostgresSaveTransactionTest.java) 的 4 个用例全部通过，无跳过。真库夹具从 101 和 501 分别分配书店与图书 ID，另持独立连接检查提交结果。

**评审边界**　仅有编译通过、H2 兼容模式通过或 PostgreSQL 用例被跳过，都不能勾选对应的真库验收项。若实际工作需要新的独立行为，先补一条有测试的小任务。R2DBC 按 [Spring WebFlux 清单](SPRING-BOOT-TASKS.md) 推进。各数据库支持范围见[逐库验收](DATABASE-TASKS.md#逐库验收)。流式背压（包括 Kotlin `Flow`）仍留待单独定范围。
