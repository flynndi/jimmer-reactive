# Jimmer Reactive 开发任务与 Review 清单

[架构与事务设计](README.md) · [连接与驱动](#连接与驱动) · [基础查询](#基础查询) · [关联加载](#关联加载) · [级联保存](#级联保存) · [扩展覆盖](#扩展覆盖) · [Kotlin 兼容](#kotlin-兼容) · [独立 Quarkus 扩展](#独立-quarkus-扩展) · [验收方法](#验收方法)

本清单保留各阶段的实现顺序和 review 记录。新增能力沿用[纯响应式运行时与命名约束](README.md#命名与源码边界)。每个复选框对应一份能独立编译、能跑针对性测试的改动。勾选表示代码和验收证据都已 review。

| 里程碑 | 最后核对的行为 |
| --- | --- |
| C → V | 向真实 PostgreSQL 发出带参数的查询。调用方传入的连接仍可继续使用 |
| Q → R | 从 `ReactiveJSqlClient` 查到 APT 生成的 Book，断言实际 SQL、参数及对象的已加载字段 |
| F | 用原生 Fetcher 读两层树，三条 SQL 用同一连接，结果互不串扰 |
| S | 先取到书店主键再保存图书。第二条失败时，能分别证明回滚、严格拒绝和部分提交 |
| A / P / T / W / D | 逐项扩展已有路径，用固定输入验证查询结果、影响行数和失败后的数据库状态 |
| KT | 分开验证 Kotlin 调用 Java API、KSP 模型与 `ReactiveKSqlClient` 的挂起执行 |
| K | 在独立扩展验证 Mutiny 业务 API 与核心客户端对齐、惰性订阅、声明式事务、资源释放和 Native Image |

## 如何控制每次 Review 的大小

- 括号内是**实现与构建配置 + 测试与夹具 = 预计总变更行数**。新增和删除都计入，含手写 SQL、测试模型、快照及新文件。生成源码、构建产物不计入。这里只给预算，实际以本次 diff 为准。
- 你熟悉上游 Jimmer 和 Quarkus，所以按一次要推演的行为划分。普通实现尽量控制在 80–140 行，机械重载最多 180 行。涉及连接归还、草稿解析、写入顺序或回滚时，每次只追一条状态变化，尽量在 120 行内。
- 一项超过 180 行，或需要同时判断两种独立行为，就在动手前拆成 `a/b`。例如 Q02 可先提取原方法并跑查询计划测试，再暴露只读计划并测试。移动大段代码也计入，避免夹带格式化。前三次 review 后按实际反馈调整预算。
- 同节默认从上往下做，节首注明跨节前置条件。中间步骤先用内部类型和可控的 Future 测试，接通后再公开能力。未支持的路径在发 SQL 前明确拒绝，禁止退回 JDBC、`join()`、`get()` 或用线程池包同步调用。

**已完成的基线**包括迁入 `jimmer-reactive-sql`、保留上游包名、统一 JDK 21、版本目录和测试模型分层。`jimmer-reactive-sql-test` 继续放共享模型，实际测试跟随被测模块。本轮覆盖 Java APT、响应式 API 与真实 PostgreSQL。Kotlin 调用 Java 客户端及 KSP 模型生成见 [KT01–KT03](#kotlin-兼容)。

下文的 **SQL 模块** 即 [jimmer-reactive-sql](../jimmer-reactive-sql)，包含 Java 响应式客户端、连接契约、ORM 规则和 SQL 准备代码。它依赖官方 `jimmer-core`。**Vert.x 模块** 即 [jimmer-reactive-vertx](../jimmer-reactive-vertx)，依赖 SQL 模块并对接 Vert.x SQL Client。Java 包与生成模型所需签名保持稳定。

## 连接与驱动

### C · 一次操作的连接归属

从 [连接契约](README.md#谁负责获取和释放连接) 开始。连接契约使用 JDK 异步类型及项目的连接与行接口。用测试替身记录获取、工作完成、释放三个事件，测试自己决定 Future 的完成顺序。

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
  真库测试通过 `testImplementation` 引入版本目录中的 `libs.vertx.pg.client`。W14 另以 `compileOnly` 使用驱动的错误类型。从测试环境读取连接信息，独立测试库运行 `select 1` 并关闭池。未配置时显示跳过，显式要求真库验证时缺配置应失败。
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
  从 `ReactiveJSqlClient` 在真实 PostgreSQL 上查询 Book，断言 SQL、字符串绑定、空结果、字段加载状态和参数顺序。用转义的百分号、下划线通配符区分字面量与模式匹配。[PostgresBookQueryTest](../jimmer-reactive-vertx/src/test/java/io/github/flynndi/jimmer/reactive/vertx/PostgresBookQueryTest.java)
- [x] **R12 验证全局过滤和失败路径**（35 + 60 = 95 行）\
  让响应式构建入口使用已有过滤配置。真库验证过滤只生效一次，失败后池可重用。此时再核对应用的运行时依赖只有一份 SQL 实现。

## 关联加载

接 R12。用 [TreeNode](../jimmer-reactive-sql-test/jimmer-reactive-sql-test-model/src/main/java/org/babyfish/jimmer/sql/model/TreeNode.java) 生成固定的数据树，验证从子到父和从父到子两种方向。[父引用](../jimmer-reactive-vertx/src/test/java/io/github/flynndi/jimmer/reactive/vertx/PostgresParentFetchTest.java) · [递归子集合](../jimmer-reactive-vertx/src/test/java/io/github/flynndi/jimmer/reactive/vertx/PostgresTreeFetchTest.java)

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

[共享 BookStore](../jimmer-reactive-sql-test/jimmer-reactive-sql-test-model/src/main/java/org/babyfish/jimmer/sql/model/BookStore.java) 用 `UUIDIdGenerator` 在 Java 侧生成主键。这里用独立的 identity 模型，强制第二条 SQL 等待数据库返回第一条的结果。第一条路径限定单行 `INSERT_ONLY`，新书店走显式 `APPEND`。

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
  提供 `findById(Class, id)` 和 Fetcher 重载，Client 委托给 `getEntities()`。缺失或被过滤的实体返回 null。用已知部门和员工验证根用户过滤、逻辑删除和关联过滤。保存回查另见 W13。[PostgresIdQueryTest](../jimmer-reactive-vertx/src/test/java/io/github/flynndi/jimmer/reactive/vertx/PostgresIdQueryTest.java)
- [x] **A14 批量按 ID 查询**（40 + 55 = 95 行）\
  `findByIds` 复用 A13 的过滤规则。空集合不发 SQL，重复 ID 去重，缺失实体不补空位。检查单 ID 等值条件、多 ID 集合条件和非法 ID 类型。

### P · 分页和锁定

P01–P06 已完成。JDK 21 下运行 `./gradlew clean build -PrequirePostgres`，SQL 模块 367 项、Vert.x 模块 118 项全部通过，后者含 PostgreSQL 17.12 真库用例 34 项。无失败或跳过。

- **P01** 查看普通查询与分组、去重查询的计数计划，以及关联过滤器在先计数再取数时的结果。[QueryPlan](../jimmer-reactive-sql/src/main/java/org/babyfish/jimmer/sql/ast/impl/query/QueryPlan.java) · [PostgresFilterTest](../jimmer-reactive-vertx/src/test/java/io/github/flynndi/jimmer/reactive/vertx/PostgresFilterTest.java)
- **P02–P04** 查看同连接分页、取消计数后的归还、尾页反向偏移和 Slice 的多取一行判定。[ReactivePages](../jimmer-reactive-sql/src/main/java/io/github/flynndi/jimmer/reactive/impl/ReactivePages.java) · [PostgresPageTest](../jimmer-reactive-vertx/src/test/java/io/github/flynndi/jimmer/reactive/vertx/PostgresPageTest.java) · [PostgresBookQueryTest](../jimmer-reactive-vertx/src/test/java/io/github/flynndi/jimmer/reactive/vertx/PostgresBookQueryTest.java)
- **P05–P06** 查看自定义页工厂的编译边界，以及普通查询和分页查询在外层事务结束前的锁冲突。[ReactiveQueryCompilationTest](../jimmer-reactive-vertx/src/test/java/io/github/flynndi/jimmer/reactive/vertx/ReactiveQueryCompilationTest.java) · [PostgresLockTest](../jimmer-reactive-vertx/src/test/java/io/github/flynndi/jimmer/reactive/vertx/PostgresLockTest.java)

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

T06 可分三次 review。先看 Builder 将类型级和属性级注册交给 `ScalarProviderManager`，再看 `ComparisonPredicates` 和 `Literals` 如何避免在判空、绑定范围上下界时重复调用 `toSql`，最后看 `ReaderManager` 如何保留读值失败的属性和原因。真库测试分别断言原始列值、转换次数、返回的实体值与异常链。[注册入口](../jimmer-reactive-sql/src/main/java/io/github/flynndi/jimmer/reactive/impl/ReactiveJSqlClientBuilder.java) · [谓词绑定](../jimmer-reactive-sql/src/main/java/org/babyfish/jimmer/sql/ast/impl/render/ComparisonPredicates.java) · [转换测试](../jimmer-reactive-vertx/src/test/java/io/github/flynndi/jimmer/reactive/vertx/PostgresScalarProviderTest.java)

时间测试覆盖生成表的时间属性和 `Expression.value(instant)`。上游 0.12.6 的 `Expression.temporal()` 未注册对应工厂，直接调用会在构造 DSL 时抛出 `Unknown factory type`。[工厂入口](../jimmer-reactive-sql/src/main/java/org/babyfish/jimmer/sql/ast/impl/ExpressionFactories.java) · [时间往返用例](../jimmer-reactive-vertx/src/test/java/io/github/flynndi/jimmer/reactive/vertx/PostgresScalarTypeTest.java)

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
| W01–W07、W17 | 主键和普通自然键预查、唯一键原生 Upsert、显式 null、版本冲突及默认保存模式 | [单表保存](../jimmer-reactive-vertx/src/test/java/io/github/flynndi/jimmer/reactive/vertx/PostgresScalarSaveTest.java)、[必填引用](../jimmer-reactive-vertx/src/test/java/io/github/flynndi/jimmer/reactive/vertx/RequiredReferenceSaveTest.java)、[影响行数](../jimmer-reactive-vertx/src/test/java/io/github/flynndi/jimmer/reactive/vertx/VertxReactiveConnectionTest.java) |
| W08–W10 | 不同列集、按输入顺序匹配 ID、驱动返回异常、调用方事务回滚 | [批量保存](../jimmer-reactive-vertx/src/test/java/io/github/flynndi/jimmer/reactive/vertx/PostgresBatchSaveTest.java) |
| W11–W13 | 父子写入顺序、并发替换、内存投影与同连接回查，以及保存和普通查询的过滤差异 | [集合写入](../jimmer-reactive-vertx/src/test/java/io/github/flynndi/jimmer/reactive/vertx/PostgresChildSaveTest.java)、[结果投影](../jimmer-reactive-vertx/src/test/java/io/github/flynndi/jimmer/reactive/vertx/PostgresSaveFetcherTest.java)、[逻辑删除可见性](../jimmer-reactive-sql/src/test/java/io/github/flynndi/jimmer/reactive/impl/SaveResultVisibilityTest.java) |
| W14–W16 | 验证开关继承与覆盖、SQLState、事务恢复、逻辑键歧义和调查本身失败 | [数据库冲突](../jimmer-reactive-vertx/src/test/java/io/github/flynndi/jimmer/reactive/vertx/PostgresConflictTest.java)、[命令配置与事务](../jimmer-reactive-vertx/src/test/java/io/github/flynndi/jimmer/reactive/vertx/PostgresSaveTransactionTest.java)、[可选驱动](../jimmer-reactive-vertx/src/test/java/io/github/flynndi/jimmer/reactive/vertx/OptionalPostgresDriverTest.java) |

### D · 直接 DML 与事务触发器

依赖 W03。在 PostgreSQL 初始化最小实体表，用独立连接检查直接 UPDATE 的可见性和行数。

- [x] **D01 提取直接 UPDATE 计划**（50 + 55 = 105 行）\
  仅支持无事务触发器的单表更新。对照 SET 和 WHERE 的参数顺序，不支持的模式提前拒绝。
- [x] **D02 接入直接 UPDATE**（50 + 55 = 105 行）\
  公开响应式更新命令，复用事务检查和 W03。验证零行、多行及同步终结方法编译反例。
- [x] **D03 单表物理 DELETE**（50 + 55 = 105 行）\
  只放开没有级联、逻辑删除和触发器的形状。核对过滤条件、影响行数和事务回滚。
- [x] **D04 事务触发器读取旧值**（45 + 55 = 100 行）\
  先在内部计划中按过滤条件读取旧行并固定 ID 集合。无匹配行时无后续写入，仍不对外开放不完整的触发器路径。
- [x] **D05 更新后读取新值**（50 + 60 = 110 行）\
  在同一事务连接上按 D04 的 ID 更新并重读。比较变更前后对象，任一步骤失败都不发送成功事件。
- [x] **D06 交付事务内变更事件**（45 + 60 = 105 行）\
  只放开已验证的单表 UPDATE。用固定变更验证事件数量、顺序和回调异常传播，区分事务内事件与提交成功通知。

| 任务 | 实现 | Review 时可对照的用例 |
| --- | --- | --- |
| D01–D02 | [UPDATE 赋值和计划](../jimmer-reactive-sql/src/main/java/org/babyfish/jimmer/sql/ast/impl/mutation/UpdatePlan.java)、[共享谓词渲染](../jimmer-reactive-sql/src/main/java/org/babyfish/jimmer/sql/ast/impl/mutation/MutationQuerySupport.java) | [列间赋值、绑定顺序、外键和行数](../jimmer-reactive-vertx/src/test/java/io/github/flynndi/jimmer/reactive/vertx/PostgresDirectUpdateTest.java)、[APT 和终结方法的编译边界](../jimmer-reactive-vertx/src/test/java/io/github/flynndi/jimmer/reactive/vertx/ReactiveQueryCompilationTest.java) |
| D03 | [DELETE 命令与解关联检查](../jimmer-reactive-sql/src/main/java/io/github/flynndi/jimmer/reactive/impl/ReactiveMutableDeleteImpl.java) | [过滤、借用连接、外键和回滚](../jimmer-reactive-vertx/src/test/java/io/github/flynndi/jimmer/reactive/vertx/PostgresDeleteTest.java) |
| D04–D06 | [锁定旧行、回读与事件交付](../jimmer-reactive-sql/src/main/java/io/github/flynndi/jimmer/reactive/impl/ReactiveMutationTrigger.java) | [快照后并发插入、事务可见性、事件顺序、监听器异常](../jimmer-reactive-vertx/src/test/java/io/github/flynndi/jimmer/reactive/vertx/PostgresUpdateTriggerTest.java)、[SQL 失败与取消](../jimmer-reactive-vertx/src/test/java/io/github/flynndi/jimmer/reactive/vertx/PostgresUpdateTriggerFailureTest.java)、[数组值比较](../jimmer-reactive-vertx/src/test/java/io/github/flynndi/jimmer/reactive/vertx/PostgresArrayTest.java) |

## Kotlin 兼容

[设计与目标 API](README.md#kotlin-兼容计划) 分三步验收。KT01 验证 Kotlin 调用 Java 入口，KT02–KT03 验证独立消费端的依赖和 KSP 模型。KT04 起接入纯 Kotlin 查询和协程。KT 与独立 Quarkus 扩展的 K 编号互不依赖。

- [x] **KT01 用 Kotlin 调用 Java 客户端**（30 + 55 = 85 行）\
  Kotlin 使用 APT 生成的 Java `BookTable.$` 按书名计数，将 `execute()` 赋给 `CompletionStage<List<Long>>`。用可控连接核对 SQL、绑定值、等待状态及最终结果。[互操作测试](../jimmer-reactive-sql/src/test/kotlin/io/github/flynndi/jimmer/reactive/KotlinJavaClientTest.kt)
- [x] **KT02 检查 KSP 消费端依赖**（45 + 45 = 90 行）\
  独立模块使用 Kotlin 2.1.20、KSP 2.1.20-2.0.0 和 Jimmer 0.12.6。构建检查 main/test 各自的编译和运行类路径，要求排除官方 `jimmer-sql`，且 `AbstractTypedTable.class` 的唯一提供方为本项目的 SQL 模块。[消费端构建](../jimmer-reactive-sql-test/jimmer-reactive-sql-test-kotlin/build.gradle.kts)
- [x] **KT03 编译纯 Kotlin 模型**（20 + 75 = 95 行）\
  KSP 从 Kotlin `Book` 生成 Draft、属性表达式和 Fetcher。测试编译三种属性的表达式类型并检查 Fetcher 字段集，验证读取未加载的 `subtitle` 抛出 `UnloadedException`，显式赋 null 后可读且已加载。[模型](../jimmer-reactive-sql-test/jimmer-reactive-sql-test-kotlin/src/main/kotlin/io/github/flynndi/jimmer/reactive/kt/model/Book.kt) · [模型测试](../jimmer-reactive-sql-test/jimmer-reactive-sql-test-kotlin/src/test/kotlin/io/github/flynndi/jimmer/reactive/kt/model/KotlinBookModelTest.kt)
- [x] **KT04 用实体元数据准备查询**（65 + 55 = 120 行）\
  通过 `Book::class` 和 `ImmutableType` 构造根查询，复用官方 Kotlin 表和谓词。可控连接断言单列投影、SQL 和绑定值，PostgreSQL 验证可空字段读回。[协程与查询测试](../jimmer-reactive-sql-test/jimmer-reactive-sql-test-kotlin/src/test/kotlin/io/github/flynndi/jimmer/reactive/kt/KotlinCoroutineQueryTest.kt) · [真库测试](../jimmer-reactive-sql-test/jimmer-reactive-sql-test-kotlin/src/test/kotlin/io/github/flynndi/jimmer/reactive/kt/PostgresKotlinQueryTest.kt)
- [x] **KT04a 恢复隐式子查询使用的 JVM 签名**（约 100 行）\
  内部运行时使用 `ReactiveJSqlClientImplementor`。为官方 Kotlin 字节码保留旧名 `JSqlClientImplementor`，用 `javap -s` 核对子查询调用的旧返回类型桥接方法和旧参数构造器。表达式渲染和变量绑定所用的兼容入口见[设计说明](README.md#kotlin-dsl-的二进制兼容性)。在排除官方 Java SQL 的 KSP 消费端，`table.books { … }` 生成的相关 EXISTS 查询通过 SQL、参数和 PostgreSQL 结果断言。[子查询测试](../jimmer-reactive-sql-test/jimmer-reactive-sql-test-kotlin/src/test/kotlin/io/github/flynndi/jimmer/reactive/kt/KotlinSubQueryTest.kt)
- [x] **KT04b 验证 KSpecification 子查询**（30 + 60 = 90 行）\
  DSL 复用 `KSpecificationArgs.subQueries` 构造关联到父表的子查询。根语句有非空 `StatementContext`，因此上游工厂调用接收父语句的构造器。保留 A10 的谓词边界，编译反例覆盖直接传入任意 `KSpecification`。[二进制兼容设计](README.md#kotlin-dsl-的二进制兼容性)
- [x] **KT05 接通协程查询**（65 + 55 = 120 行）\
  可选模块 `jimmer-reactive-sql-kotlin` 通过 `ReactiveKSqlClient.executeQuery` 执行并挂起等待结果。覆盖驱动等待、恢复、异常传播，协程依赖留在适配器。[客户端](../jimmer-reactive-sql-kotlin/src/main/kotlin/io/github/flynndi/jimmer/reactive/kt/ReactiveKSqlClient.kt)
- [x] **KT06 验证 Kotlin 类型边界**（25 + 65 = 90 行）\
  真实 Kotlin 编译器接受 `List<String?>`，并在预期源码行拒绝将可空列赋给 `List<String>`、从普通函数调用挂起查询、调用同步终结方法、传入 JDBC 连接以及传入任意 Specification。[编译用例](../jimmer-reactive-sql-test/jimmer-reactive-sql-test-kotlin/src/test/kotlin/io/github/flynndi/jimmer/reactive/kt/KotlinQueryCompilationTest.kt)
- [x] **KT07 对照纯 Kotlin 关联排序**（45 + 75 = 120 行）\
  用 KSP 生成的 TreeNode Fetcher 在 PostgreSQL 上递归加载两层子集合。字段回调将默认的 ID 升序改为降序，断言三条 SQL 的绑定值、同一连接、两层顺序和末层未加载状态。[测试](../jimmer-reactive-sql-test/jimmer-reactive-sql-test-kotlin/src/test/kotlin/io/github/flynndi/jimmer/reactive/kt/PostgresKotlinTreeFetchTest.kt)
- [x] **KT07a 验证 Fetcher 字段过滤中的子查询**（25 + 60 = 85 行）\
  通过官方 Kotlin 字段 DSL 构造相关子查询。带谓词的字段在发出关联 SQL 前报错，递归深度为零时在借连接前报错。[测试](../jimmer-reactive-sql-test/jimmer-reactive-sql-test-kotlin/src/test/kotlin/io/github/flynndi/jimmer/reactive/kt/KotlinFieldFilterTest.kt)
- [x] **KT08 验证协程取消**（30 + 70 = 100 行）\
  在首批关联查询等待驱动时取消协程，断言当前批结果不再映射，后续批次停止，驱动完成后自借连接恰好归还一次。[测试](../jimmer-reactive-sql-test/jimmer-reactive-sql-test-kotlin/src/test/kotlin/io/github/flynndi/jimmer/reactive/kt/KotlinFetchCancellationTest.kt)
- [x] **KT09 验证外部事务与挂起恢复**（35 + 75 = 110 行）\
  通过 `withConnection` 在调用方开启的 PostgreSQL 事务中读取未提交行。回调内的子协程挂起、恢复后仍可读取，绑定客户端在回调结束后失效。回调成功或失败后均由调用方决定何时回滚和关闭连接。[测试](../jimmer-reactive-sql-test/jimmer-reactive-sql-test-kotlin/src/test/kotlin/io/github/flynndi/jimmer/reactive/kt/KotlinExternalTransactionTest.kt)
- [x] **KT10 按 ID 查询**（35 + 55 = 90 行）\
  为实体 `KClass` 和 `Fetcher` 提供可空的挂起查询。用同一个 Book 用户过滤器分别验证根实体、书店下的关联集合，以及缺失 ID，与 Java 客户端对照。[测试](../jimmer-reactive-sql-test/jimmer-reactive-sql-test-kotlin/src/test/kotlin/io/github/flynndi/jimmer/reactive/kt/PostgresKotlinEntitiesTest.kt)
- [x] **KT11 保存单个实体**（35 + 65 = 100 行）\
  在调用方事务中用 Kotlin 保存 KSP 实体，再通过 Java 按业务键更新同一行。核对 `SimpleSaveResult`、数据库生成的 ID、事务内回读及回滚后的查询结果。[测试](../jimmer-reactive-sql-test/jimmer-reactive-sql-test-kotlin/src/test/kotlin/io/github/flynndi/jimmer/reactive/kt/PostgresKotlinEntitiesTest.kt)

## 独立 Quarkus 扩展

Quarkus 接入位于同仓的 `quarkus-jimmer-reactive` 扩展，使用 runtime、deployment、integration-tests 三个子项目和[Quarkus 4.0.1 验证基线](README.md#quarkus-事务原型)。SQL 和 Vert.x 驱动模块继续独立使用，现有 `quarkus-jimmer` 负责 JDBC。

- [x] **K01 建立扩展骨架**（80 + 40 = 120 行）\
  扩展包含 runtime、deployment 和最小应用启动测试。引入响应式事务，PG 驱动由测试应用选择。检查启动依赖中只有一份 SQL 实现。
  [扩展描述](../quarkus-jimmer-reactive/runtime/src/main/resources/META-INF/quarkus-extension.yaml) · [无驱动启动](../quarkus-jimmer-reactive/deployment/src/test/java/io/github/flynndi/jimmer/reactive/quarkus/deployment/NoDriverTest.java)
- [x] **K02 注入 Client**（50 + 50 = 100 行）\
  为默认及命名 PostgreSQL 池分别注册客户端，并按数据源应用 [ORM 配置](README.md#quarkus-接入)。覆盖仅命名池、客户端停用、连接池停用和构建期开关。两个活动库用相同主键读取不同数据，分别断言配置。事务内禁止跨库另见 K13。[双库用例](../quarkus-jimmer-reactive/integration-tests/src/test/java/io/github/flynndi/jimmer/reactive/quarkus/it/MultipleDataSourcesTest.java) · [配置覆盖用例](../quarkus-jimmer-reactive/integration-tests/src/test/java/io/github/flynndi/jimmer/reactive/quarkus/it/ReactiveConfigTest.java)
  [客户端注册](../quarkus-jimmer-reactive/deployment/src/main/java/io/github/flynndi/jimmer/reactive/quarkus/deployment/JimmerReactiveProcessor.java) · [池的所有权和实体发现](../quarkus-jimmer-reactive/integration-tests/src/test/java/io/github/flynndi/jimmer/reactive/quarkus/it/ReactiveClientTest.java) · [严格事务与回滚](../quarkus-jimmer-reactive/integration-tests/src/test/java/io/github/flynndi/jimmer/reactive/quarkus/it/MutationTransactionTest.java)
  K02 配置改动可按以下顺序独立 review。
  1. **数据源注册与启停。** 从 [Processor](../quarkus-jimmer-reactive/deployment/src/main/java/io/github/flynndi/jimmer/reactive/quarkus/deployment/JimmerReactiveProcessor.java) 跟到 [Creator](../quarkus-jimmer-reactive/runtime/src/main/java/io/github/flynndi/jimmer/reactive/quarkus/runtime/ReactiveSqlClientCreator.java)，核对每个客户端使用同名池和配置。
  2. **元数据与分页。** [元数据策略测试](../jimmer-reactive-sql/src/test/java/org/babyfish/jimmer/sql/ast/impl/query/ClientMetadataStrategiesTest.java) 核对映射和软删除过滤，[PostgreSQL 分页测试](../jimmer-reactive-vertx/src/test/java/io/github/flynndi/jimmer/reactive/vertx/PostgresPageTest.java) 核对深分页和倒序优化。
  3. **保存关联。** [写入配置测试](../jimmer-reactive-vertx/src/test/java/io/github/flynndi/jimmer/reactive/vertx/PostgresMutationConfigTest.java) 覆盖目标 ID、默认解关联动作和跨父转移。[叶子删除测试](../jimmer-reactive-vertx/src/test/java/io/github/flynndi/jimmer/reactive/vertx/PostgresDissociationDeleteTest.java) 对照 FK 策略、命令 JOIN 上限、实际行数和回滚。
  4. **SQL 日志与校验。** [配置覆盖测试](../quarkus-jimmer-reactive/integration-tests/src/test/java/io/github/flynndi/jimmer/reactive/quarkus/it/ReactiveConfigTest.java) 从 CDI 注入的客户端写入、查询并捕获日志，[无效配置测试](../quarkus-jimmer-reactive/integration-tests/src/test/java/io/github/flynndi/jimmer/reactive/quarkus/it/InvalidDataSourceConfigTest.java) 检查具体数据源的错误键。
- [x] **K03 适配惰性查询**（45 + 55 = 100 行）\
  默认及命名数据源均可注入 [MutinyJSqlClient](../quarkus-jimmer-reactive/runtime/src/main/java/io/github/flynndi/jimmer/reactive/quarkus/MutinyJSqlClient.java)。构建 Uni 时不借连接，同一 Uni 的两次并发订阅各自执行查询。[订阅测试](../quarkus-jimmer-reactive/integration-tests/src/test/java/io/github/flynndi/jimmer/reactive/quarkus/it/MutinySubscriptionTest.java) · [双库路由](../quarkus-jimmer-reactive/integration-tests/src/test/java/io/github/flynndi/jimmer/reactive/quarkus/it/MultipleDataSourcesTest.java)
- [x] **K04 适配惰性保存**（40 + 55 = 95 行）\
  `save(entity)` 在订阅时执行。`chain` 只在保存成功后发起 `findById`，保存失败时查询次数为零。[订阅测试](../quarkus-jimmer-reactive/integration-tests/src/test/java/io/github/flynndi/jimmer/reactive/quarkus/it/MutinySubscriptionTest.java) · [PostgreSQL 保存后回读](../quarkus-jimmer-reactive/integration-tests/src/test/java/io/github/flynndi/jimmer/reactive/quarkus/it/MutinyPostgresTest.java)

### Mutiny 业务 API 对齐

接 K04，在 K05 前完成。K03–K04 已验证惰性订阅；这一组让业务代码只用 Mutiny 客户端即可完成相同操作，后续事务用例可以直接使用最终的公开 API。[设计约束](README.md#mutinyjsqlclient-的订阅语义) · [核心客户端接口](../jimmer-reactive-sql/src/main/java/io/github/flynndi/jimmer/reactive/ReactiveJSqlClient.java)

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

1. 查询、投影与分页见 [MutinyQueryTest](../quarkus-jimmer-reactive/integration-tests/src/test/java/io/github/flynndi/jimmer/reactive/quarkus/it/MutinyQueryTest.java)，同一查询的并发订阅见 [MutinySubscriptionTest](../quarkus-jimmer-reactive/integration-tests/src/test/java/io/github/flynndi/jimmer/reactive/quarkus/it/MutinySubscriptionTest.java)，交错组合共享查询的并发 SQL 准备见 [MergedQueryPlanTest](../jimmer-reactive-sql/src/test/java/org/babyfish/jimmer/sql/ast/impl/query/MergedQueryPlanTest.java)。
2. 单条及批量保存、直接 DML 和事务事件见 [MutinyMutationTest](../quarkus-jimmer-reactive/integration-tests/src/test/java/io/github/flynndi/jimmer/reactive/quarkus/it/MutinyMutationTest.java)。
3. 显式连接的成功、失败、取消与订阅上下文见 [MutinyConnectionScopeTest](../quarkus-jimmer-reactive/integration-tests/src/test/java/io/github/flynndi/jimmer/reactive/quarkus/it/MutinyConnectionScopeTest.java)。
4. 核心接口及其查询、命令的签名检查见 [MutinyApiParityTest](../quarkus-jimmer-reactive/integration-tests/src/test/java/io/github/flynndi/jimmer/reactive/quarkus/it/MutinyApiParityTest.java)。扩展保留已有的 Stage 回调桥接入口，业务可全程直接调用 Mutiny DSL。

### 框架事务与 Native Image

- [x] **K05 接入事务包装池**（50 + 55 = 105 行）\
  通过事务池借到连接后在连接上执行 SQL。PostgreSQL 用例核对同一事务 ID，以及外层回滚后 Jimmer 写入和直接用池写入的可见性。[事务池](../quarkus-jimmer-reactive/runtime/src/main/java/io/github/flynndi/jimmer/reactive/quarkus/runtime/JimmerTransactionalPool.java) · [双库回归](../quarkus-jimmer-reactive/integration-tests/src/test/java/io/github/flynndi/jimmer/reactive/quarkus/it/TransactionalPoolTest.java)
- [x] **K06 注册并清理事务资源**（50 + 60 = 110 行）\
  验证启用时可解析 Jimmer 的后备 `ReactiveResource`，在同一 duplicated context 上检查成功、失败和取消后的上下文清理。[资源实现](../quarkus-jimmer-reactive/runtime/src/main/java/io/github/flynndi/jimmer/reactive/quarkus/runtime/JimmerReactiveResource.java) · [生命周期测试](../quarkus-jimmer-reactive/integration-tests/src/test/java/io/github/flynndi/jimmer/reactive/quarkus/it/ReactiveResourceTest.java)
- [x] **K07 验证嵌套 REQUIRED**（0 + 115 = 115 行）\
  两个 CDI Bean 各写一行，内层读到外层记录，且 PostgreSQL 后端 PID 和事务 ID 一致。外层提交后，独立连接读到两行。Worker 上调用外层代理、再到安全 EventLoop 订阅时，严格模式拒绝首写，表中仍为零行。[嵌套事务测试](../quarkus-jimmer-reactive/integration-tests/src/test/java/io/github/flynndi/jimmer/reactive/quarkus/it/NestedTransactionTest.java)
- [x] **K08 验证外层回滚**（0 + 70 = 70 行）\
  内层成功返回后让外层失败，调用方收到原异常，独立连接查不到两行。在同一 duplicated context 随即执行下一笔嵌套事务，观察连接只读到新提交的两行。[回滚与恢复测试](../quarkus-jimmer-reactive/integration-tests/src/test/java/io/github/flynndi/jimmer/reactive/quarkus/it/NestedTransactionTest.java)
- [x] **K09 验证回滚规则**（0 + 70 = 70 行）\
  对同一个带 `@Rollback(false)` 的受检异常，分别验证默认提交和方法级 `rollbackOn` 回滚。运行时异常匹配 `rollbackOn` 时回滚，同时匹配 `dontRollbackOn` 时提交。四笔事务均核对原异常和独立连接看到的数据。[回滚规则测试](../quarkus-jimmer-reactive/integration-tests/src/test/java/io/github/flynndi/jimmer/reactive/quarkus/it/TransactionRollbackRulesTest.java)
- [x] **K10 验证语句完成后取消**（0 + 70 = 70 行）\
  在两行写完、下一段 Uni 等待时取消订阅。观察连接查到空表，同一上下文用大小为 1 的池在原 PostgreSQL 会话上提交下一笔事务。[取消测试](../quarkus-jimmer-reactive/integration-tests/src/test/java/io/github/flynndi/jimmer/reactive/quarkus/it/TransactionCancellationTest.java)
- [x] **K11 验证语句执行中取消**（30 + 80 = 110 行）\
  观察连接持表锁，`pg_blocking_pids` 确认首条 INSERT 已在等待。在原上下文取消后该语句仍在等锁，解锁后序列恰好递增一次，两行均未提交，后续写入回调未执行。单连接池可在相同后端会话提交下一笔事务。[锁等待和取消测试](../quarkus-jimmer-reactive/integration-tests/src/test/java/io/github/flynndi/jimmer/reactive/quarkus/it/TransactionCancellationTest.java)
- [x] **K12 验证并发事务隔离**（0 + 85 = 85 行）\
  两个独立的 duplicated context 同时写入，各自只读到自己的行。第三条连接在两笔事务都打开时、以及一笔回滚后均读到空表，另一笔提交后只读到已提交行。[并发事务测试](../quarkus-jimmer-reactive/integration-tests/src/test/java/io/github/flynndi/jimmer/reactive/quarkus/it/ConcurrentTransactionTest.java)
- [x] **K13 拒绝事务内跨库**（45 + 60 = 105 行）\
  随 K05 前置验收：Quarkus 的事务连接按上下文共享，首次借用时需要记录数据源身份。第二个库在发 SQL 前被拒绝；外层写入回滚后，同一上下文可以在命名库开启并提交新事务。[PostgreSQL 双库用例](../quarkus-jimmer-reactive/integration-tests/src/test/java/io/github/flynndi/jimmer/reactive/quarkus/it/TransactionalPoolTest.java)
- [x] **K14 检查资源冲突**（35 + 60 = 95 行）\
  在 ArC 构建期按拦截器的 `@Default ReactiveResource` 解析规则检查。低优先级备用资源可共存。普通 Bean 覆盖 Jimmer 或同优先级产生歧义时，构建失败并指出冲突资源。[资源选择](../quarkus-jimmer-reactive/deployment/src/main/java/io/github/flynndi/jimmer/reactive/quarkus/deployment/JimmerReactiveProcessor.java) · [优先级](../quarkus-jimmer-reactive/deployment/src/test/java/io/github/flynndi/jimmer/reactive/quarkus/deployment/TransactionResourcePriorityTest.java) · [覆盖](../quarkus-jimmer-reactive/deployment/src/test/java/io/github/flynndi/jimmer/reactive/quarkus/deployment/TransactionResourceOverrideTest.java) · [歧义](../quarkus-jimmer-reactive/deployment/src/test/java/io/github/flynndi/jimmer/reactive/quarkus/deployment/TransactionResourceAmbiguityTest.java)
- [x] **K15 Native Image 冒烟验证**（50 + 65 = 115 行）\
  JDK 21 编译的集成应用已用 GraalVM 25 构建为 macOS arm64 可执行文件。连接 PostgreSQL 17.12 后，在同一事务保存 APT 实体并查询读回，主动失败后由独立连接确认回滚。静态内存读行沿用 T08。[冒烟入口](../quarkus-jimmer-reactive/integration-tests/src/main/java/io/github/flynndi/jimmer/reactive/quarkus/it/NativeSmoke.java) · [构建和运行命令](#quarkus-native-image-冒烟)

## 验收方法

从 `jimmer-reactive` 根目录执行本阶段的 Java 验收。SQL 模块测试覆盖客户端的连接与执行契约、查询准备、映射和模型元数据。Vert.x 模块通过响应式入口验证驱动、读写、事务与数据库结果。

```sh
./gradlew :jimmer-reactive-sql:test
./gradlew :jimmer-reactive-sql-test:jimmer-reactive-sql-test-kotlin:check
./gradlew :jimmer-reactive-vertx:test --tests '*ReactiveQueryCompilationTest' --tests '*GeneratedModelTest'
./gradlew :jimmer-reactive-vertx:test
./gradlew build
```

1. **API 与作用域。** Client 便捷方法和 `getEntities()` 使用相同的连接作用域，过期的绑定连接会使查询和命令失败。编译测试覆盖同步终结方法及 JDBC 连接不能传入公开 API。[编译测试](../jimmer-reactive-vertx/src/test/java/io/github/flynndi/jimmer/reactive/vertx/ReactiveQueryCompilationTest.java) · [连接作用域](../jimmer-reactive-vertx/src/test/java/io/github/flynndi/jimmer/reactive/vertx/BoundClientTest.java)
2. **模型生成。** 同版本官方 APT 生成的 Draft、Table、Fetcher 能编译使用，生成表基类来源唯一。KSP 消费模块独立验证 Kotlin 模型的生成、类路径和加载状态。[GeneratedModelTest](../jimmer-reactive-vertx/src/test/java/io/github/flynndi/jimmer/reactive/vertx/GeneratedModelTest.java)
3. **真库行为。** 查询用固定数据和预期 SQL、参数、字段加载状态与对象图验收。保存以写入顺序、受影响行以及另一条连接能否观察到提交或回滚为准。命令级 `setTransactionRequired(false)` 覆盖 Client 的严格模式，调用方已开启的事务仍能回滚。[Book 查询](../jimmer-reactive-vertx/src/test/java/io/github/flynndi/jimmer/reactive/vertx/PostgresBookQueryTest.java) · [事务覆盖和回滚](../jimmer-reactive-vertx/src/test/java/io/github/flynndi/jimmer/reactive/vertx/PostgresSaveTransactionTest.java)

### PostgreSQL 真库测试

Vert.x 模块和 Kotlin 消费模块都通过 `JIMMER_TEST_PG_URI` 选择独立测试库，密码可通过 `JIMMER_TEST_PG_PASSWORD` 单独提供。未配置 URI 时跳过真库用例，指定 `-PrequirePostgres` 时缺少 URI 会失败。连接信息有效时，每次均重新执行测试。S 阶段用例要求测试账号能创建 schema。每例建立随机命名的独立 schema，保留一条观察连接检查写入结果，结束后清理本例的 schema。

Quarkus 扩展可单独运行 `./gradlew :quarkus-jimmer-reactive:integration-tests:test`。可使用 Docker Dev Services，也可将 `QUARKUS_DATASOURCE_REACTIVE_URL`、`QUARKUS_DATASOURCE_USERNAME`、`QUARKUS_DATASOURCE_PASSWORD` 指向现有 PostgreSQL。双库用例的第二个库使用 `QUARKUS_DATASOURCE__INVENTORY__REACTIVE_URL`、`QUARKUS_DATASOURCE__INVENTORY__USERNAME`、`QUARKUS_DATASOURCE__INVENTORY__PASSWORD`，两个 URL 的数据库名须不同。用例使用会话临时表验证连接池隔离。

在项目根目录运行以下命令可用 Docker 创建一次性测试库。端口仅绑定本机，退出子 Shell 时删除容器。

```sh
(
  set -e
  export POSTGRES_PASSWORD="$(openssl rand -hex 20)"
  pg=$(docker run -d --rm -p 127.0.0.1::5432 --tmpfs /var/lib/postgresql/data \
      -e POSTGRES_PASSWORD -e POSTGRES_USER=jr_test -e POSTGRES_DB=jr_test postgres:17-alpine)
  trap 'docker rm -f "$pg" >/dev/null' EXIT
  for i in $(seq 1 30); do
    docker exec "$pg" pg_isready -q -h 127.0.0.1 -U jr_test -d jr_test && break
    sleep 1
  done
  export JIMMER_TEST_PG_URI="postgresql://jr_test@$(docker port "$pg" 5432/tcp)/jr_test"
  export JIMMER_TEST_PG_PASSWORD="$POSTGRES_PASSWORD"
  ./gradlew :jimmer-reactive-vertx:test -PrequirePostgres
)
```

### Quarkus Native Image 冒烟

在项目根目录运行。将 `JAVA_HOME` 指向 JDK 21，`GRAALVM_HOME` 指向安装了 `native-image` 的 GraalVM。本次使用 Oracle GraalVM 25.0.4.1.1 构建 macOS arm64 可执行文件。

```sh
./gradlew :quarkus-jimmer-reactive:integration-tests:quarkusBuild \
  -Dquarkus.native.enabled=true -Dquarkus.package.jar.enabled=false \
  -Dquarkus.package.main-class=native-smoke -Dquarkus.datasource.db-kind=postgresql \
  -Dquarkus.native.additional-build-args=-Ob,-J-XX:ActiveProcessorCount=4 \
  -Dquarkus.native.native-image-xmx=6g
```

将 `QUARKUS_DATASOURCE_REACTIVE_URL`、`QUARKUS_DATASOURCE_USERNAME`、`QUARKUS_DATASOURCE_PASSWORD` 指向允许创建 schema 的 PostgreSQL 测试库。冒烟程序用一条连接保持观察会话，另一条连接执行 Jimmer 事务。

```sh
QUARKUS_JIMMER_REACTIVE_DEFAULT_SCHEMA="jr_native_$(date +%s)_$$" \
QUARKUS_DATASOURCE_REACTIVE_MAX_SIZE=2 \
QUARKUS_JIMMER_REACTIVE_MUTATION_TRANSACTION_REQUIRED=true \
  ./quarkus-jimmer-reactive/integration-tests/build/integration-tests-0.1-preview-runner
```

PostgreSQL 17.12 上，原生进程在事务中保存并用生成的 Table 读回 ID 为 1 的实体，收到预期异常后，观察连接查到零行。程序清理本次创建的 schema，输出 `Native generated-model query and PostgreSQL rollback passed` 并以 0 退出。用例覆盖 Java APT 标量实体。扩展登记实体清单及模型反射信息，将 Jimmer 的可选 JSON 探测延后到运行时，内存行适配器无需注册 `ResultSet` 动态代理。[原生元数据](../quarkus-jimmer-reactive/deployment/src/main/java/io/github/flynndi/jimmer/reactive/quarkus/deployment/JimmerReactiveNativeProcessor.java)

### Review 记录

**S10 · 图书写入等待书店主键**　前置 S09。执行链见 [ReactiveSimpleEntitySaveCommandImpl](../jimmer-reactive-sql/src/main/java/io/github/flynndi/jimmer/reactive/impl/ReactiveSimpleEntitySaveCommandImpl.java)，时序见 [InsertCascadeTest](../jimmer-reactive-vertx/src/test/java/io/github/flynndi/jimmer/reactive/vertx/InsertCascadeTest.java)。

- 可控连接挂起书店插入时只有一条 SQL。返回 ID 91 后图书参数为 `["child", 91]`，第二次返回 ID 23。全程借还各一次。父 ID 缺失或取消时不再插入图书。
- PostgreSQL 17 使用上面的 `-PrequirePostgres` 命令验证。[PostgresSaveTest](../jimmer-reactive-vertx/src/test/java/io/github/flynndi/jimmer/reactive/vertx/PostgresSaveTest.java) 的 3 个用例和 [PostgresSaveTransactionTest](../jimmer-reactive-vertx/src/test/java/io/github/flynndi/jimmer/reactive/vertx/PostgresSaveTransactionTest.java) 的 4 个用例全部通过，无跳过。真库夹具从 101 和 501 分别分配书店与图书 ID，另持独立连接检查提交结果。

**评审边界**　仅有编译通过、H2 兼容模式通过或 PostgreSQL 用例被跳过，都不能勾选对应的真库验收项。若实际工作需要新的独立行为，先补一条有测试的小任务。MySQL、R2DBC 和流式背压（包括 Kotlin `Flow`）仍留待单独定范围。
