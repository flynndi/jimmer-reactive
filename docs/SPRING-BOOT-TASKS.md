# Spring Boot 与 WebFlux 任务清单

[Spring Boot 接入设计](SPRING-BOOT-DESIGN.md) · [核心与 Quarkus 任务清单](QUARKUS-TASKS.md) · [每轮设计检查](QUARKUS-TASKS.md#每轮设计检查)

**每轮第一项检查是[最大限度复用已有基础设施](SPRING-BOOT-DESIGN.md#首要约束--最大限度复用已有基础设施)。** 开工前对照 Quarkus、Vert.x、SQL 核心与上游 Jimmer 的同一调用链。优先直接复用，其次共享纯逻辑。无法复用或有更好的设计时，先提出具体差异、取舍与验证方法。评审记录须列出复用的实现、必要新增和回归证据。

**SP 和 RD 已完成，下一步从 ST01 开始。** 首个可用目标是注入 `ReactorJSqlClient`，在 Spring 事务中与 `DatabaseClient` 读写同一条数据，异常后从独立连接查不到写入。先验证执行作用域，再展开其余重载。`ReactorKSqlClient` 复用相同的执行和事务路径。

勾选项附有可检查的测试或实验记录。每项括号是实现与构建配置行数 + 测试与夹具行数，按[通用评审预算规则](QUARKUS-TASKS.md#如何控制每次-review-的大小)计算。每项独立可编译，先测内部路径再公开能力。超过 180 行先拆分。每次附上游复用点、必要差异和实测结果。涉及 PostgreSQL 的任务不能用跳过测试或仅编译通过代替。

## 已建立的基线

- [x] **SB00a 模块和版本目录**（44 + 0 = 44 行） 独立 R2DBC 适配模块和单一 Spring Boot starter，JDK 21、Boot 4.2.0、R2DBC SPI、Reactor。IDE 与 Gradle 项目列表一致。
- [x] **SB00b Spring 框架验证**（0 + 127 = 127 行） [starter 测试](../jimmer-reactive-spring-boot-starter/src/test/java/io/github/flynndi/jimmer/reactive/spring/R2dbcStarterTest.java) 覆盖无 Web 服务启动、事务 ID 对照和 NULL 类型绑定。见[观测结果](SPRING-BOOT-DESIGN.md#现有验证)。这一组只验证框架行为，Jimmer 执行链见 RD。

## SP · 先判断是否需要调整核心

本轮仅增加测试依赖和实验用例，SQL 核心保持不变。[实验结论与后续边界](SPRING-BOOT-DESIGN.md#sp-阶段验证结果) · [共用可控连接](../jimmer-reactive-spring-boot-starter/src/test/java/io/github/flynndi/jimmer/reactive/spring/RecordingConnection.java)

评审时先看 SP01 与 SP02 共用的 `SubscriptionScopeTest`，再看隔离、绑定和取消用例。共新增 12 个用例，另在原有 PostgreSQL 用例中验证 `Parameters.in(Long.class)`。

- [x] **SP01 预构建查询**（25 + 75 = 100 行） 在订阅前组装 Java 查询，分别用两个上下文订阅。用两条不同连接验证 `QueryExecution` 的实际归属，覆盖 `limit(0)` 不借连接。
- [x] **SP02 保存与回调作用域**（35 + 70 = 105 行） 对照旧命令与回调内新建命令实际使用的连接。验证重复订阅、回调抛错、命令失效，以及调用方连接可继续使用。
- [x] **SP03 过滤与缓存隔离**（35 + 75 = 110 行） 同一个 Mono 同时传入两个租户，按订阅派生过滤器并创建查询。交错完成，校验根和子查询参数。非事务可命中缓存，事务和显式连接不读共享缓存。
- [x] **SP04 类型信息**（40 + 65 = 105 行） 跟踪 `DbLiteral.DbNull` 从 SQL 到执行器的路径，分别检查查询、更新、批次以及自定义执行器。补查事务缓存直接传入的 null。
- [x] **SP05 取消信号与实际完成**（30 + 80 = 110 行） 覆盖等待借用、COUNT 在途、归还中和显式连接上的取消。记录 Future 取消、驱动完成、停止后续 SQL 和归还时点。

## RD · 第一条 PostgreSQL 查询

本轮沿用 [现有 ORM 与执行流程](SPRING-BOOT-DESIGN.md#r2dbc-驱动适配)，生产代码只增加 [R2dbcReactiveConnection](../jimmer-reactive-r2dbc/src/main/java/io/github/flynndi/jimmer/reactive/r2dbc/R2dbcReactiveConnection.java) 与 [R2dbcReactiveExecutor](../jimmer-reactive-r2dbc/src/main/java/io/github/flynndi/jimmer/reactive/r2dbc/R2dbcReactiveExecutor.java)，同时将原有占位符渲染移入共享模块。驱动模块无 Spring 和 Vert.x 生产依赖。

为便于逐项评审，将夹具与连接所有权、渲染实现与原测试迁移、类型保留与实际绑定分开列出。行数包含移动前的删除和移动后的新增，同一文件的公共部分只统计一次。

- [x] **RD01a 真库夹具**（44 + 50 = 94 行） [PostgresTestSupport](../jimmer-reactive-r2dbc/src/test/java/io/github/flynndi/jimmer/reactive/r2dbc/PostgresTestSupport.java) 从 `ConnectionFactory` 获取独立连接。四个模块共用 PostgreSQL 测试开关，驱动只加在测试运行时。
- [x] **RD01b 连接借还**（46 + 76 = 122 行） 复用 `ReactiveConnectionManager.of`。[连接测试](../jimmer-reactive-r2dbc/src/test/java/io/github/flynndi/jimmer/reactive/r2dbc/R2dbcConnectionManagerTest.java) 验证创建失败、空结果、等待关闭、关闭失败只释放一次和外部连接免借还。
- [x] **RD02a 共享占位符**（101 + 0 = 101 行） [ParameterMarkers](../jimmer-reactive-sql/src/main/java/io/github/flynndi/jimmer/reactive/runtime/ParameterMarkers.java) 从 Vert.x 移到 SQL 模块，两端共用 `POSTGRES`。Vert.x 显式传入的驱动仍优先决定语法。
- [x] **RD02b 占位符回归**（0 + 109 = 109 行） [通用测试](../jimmer-reactive-sql/src/test/java/io/github/flynndi/jimmer/reactive/runtime/ParameterMarkersTest.java) 随实现迁移。覆盖类型后缀、JSON 运算符、字面量、错误偏移。保留 [Vert.x 驱动测试](../jimmer-reactive-vertx/src/test/java/io/github/flynndi/jimmer/reactive/vertx/PostgresParameterMarkersTest.java)，重复值由 RD03b 在真库验证。
- [x] **RD03a 保留空值类型**（56 + 25 = 81 行） 将 [SP04 实验](../jimmer-reactive-spring-boot-starter/src/test/java/io/github/flynndi/jimmer/reactive/spring/ParameterBindingTest.java) 改用生产执行器。查询、更新、批次均在默认解包前保留 `DbNull` 类型。实际多组返回留给 RP04。
- [x] **RD03b 单组绑定**（16 + 69 = 85 行） [真库用例](../jimmer-reactive-r2dbc/src/test/java/io/github/flynndi/jimmer/reactive/r2dbc/PostgresConnectionTest.java) 覆盖自定义执行器、转换后的 `DbValue`、重复值、UUID 和有类型 NULL。`$1` 对应索引 0。缓存日志的插入和标记替换由目标列推断裸 null 的类型。
- [x] **RD04 结果快照**（29 + 35 = 64 行） 在 `Result.map` 内按序读列并复制必要值。连接归还后核对重名列、空行集、SQL NULL、二进制和 JSON 文本。用现有 Jimmer Reader 读取含空列和 UUID 类型名的投影。
- [x] **RD05 ORM 按 ID 查询**（0 + 87 = 87 行） [PostgresOrmTest](../jimmer-reactive-r2dbc/src/test/java/io/github/flynndi/jimmer/reactive/r2dbc/PostgresOrmTest.java) 沿用 APT 生成的 `Book` 和 `BookStore`。核对投影、缺行、根过滤、关联查询及每次操作只借还一次。
- [x] **RD06 写入与返回值**（11 + 46 = 57 行） 多条结果依次消费，聚合实际更新数并[检查溢出](../jimmer-reactive-r2dbc/src/test/java/io/github/flynndi/jimmer/reactive/r2dbc/R2dbcUpdateCountTest.java)。沿用保存命令读出 `INSERT … RETURNING` 的自增主键，并通过 `findById` 回读。

**RD 验收结果**　JDK 21、PostgreSQL 17.12 下执行全仓 `check`，强制启用真库并重新执行全部任务。913 项测试通过，零跳过。R2DBC 模块的 11 项中有 7 项使用 PostgreSQL。核对 `runtimeClasspath`，驱动模块不传递 Spring、Vert.x、Quarkus 或 PostgreSQL 驱动。Spring 事务传播由 ST 单独验收。

## ST · Spring 首次接入与事务

依赖 SP、RD01–RD06。Spring 事务、自动配置和 Reactor 业务入口统一放在 `jimmer-reactive-spring-boot-starter`。先验证普通 Spring 上下文，不依赖 HTTP。首个交付点为 ST05。ST06–ST10 补齐失败和取消路径后，再扩展写 API。

- [ ] **ST01 订阅与连接借还**（50 + 65 = 115 行） `deferContextual` 捕获订阅上下文，按同一工厂配对获取和释放。未订阅和 `limit(0)` 零借用，完成、失败后各释放一次。普通查询保留缓存，不能一律预借连接。
- [ ] **ST02 最小 Java 入口**（50 + 60 = 110 行） 提供 `ReactorJSqlClient.findById`、`findOneById`。跨 `publishOn` 对照 `DatabaseClient` 的事务 ID 和后端 PID。
- [ ] **ST03 Spring 自动配置**（45 + 75 = 120 行） 通过 `AutoConfiguration.imports` 装配客户端，直接注入 `ConnectionFactory`。验证 Boot 创建与用户自定义的工厂均按原实例使用，`@Primary` 生效。无唯一候选、禁用或已有同类型客户端时退让。
- [ ] **ST04 写入和严格事务**（45 + 65 = 110 行） `save(entity)` 沿用现有命令。校验无事务普通写、严格模式拒绝、事务中允许写，检查首条 SQL 的执行次数。
- [ ] **ST05 声明式与编程式事务**（15 + 90 = 105 行） 代理调用 `@Transactional` 和使用 `TransactionalOperator`。混用 Jimmer 与 Spring，分别验证提交、第二条失败回滚及独立观察连接状态。
- [ ] **ST06 传播与挂起**（30 + 75 = 105 行） 验证 `REQUIRED`、`REQUIRES_NEW`、`NOT_SUPPORTED` 切换前后的连接身份。保存点嵌套按框架支持情况单独验收。
- [ ] **ST07 事务状态判断**（35 + 65 = 100 行） 对比实际事务与仅注册同步清理的资源。严格模式下只有已参与实际事务的连接可以写入，按首条写 SQL 的调用次数验收。
- [ ] **ST08 等待借用时取消**（35 + 65 = 100 行） 延迟发放连接，取消后到达的连接正确释放。不得发 SQL，显式连接不会被接管。
- [ ] **ST09 写入中取消**（35 + 80 = 115 行） 用 PG 锁挂起一次写入后取消，验证没有后续 SQL、回滚后库中无数据、单连接池可复用。若需同步等待清理，按 SP05 结论单拆。
- [ ] **ST10 显式作用域**（45 + 65 = 110 行） `withConnection` 回调返回冷 `Mono`，覆盖空完成、异常、嵌套和泄漏的命令，核对回调结束与资源归属。

## RP · PostgreSQL 类型和写入

依赖 RD。RP01–RP05 可与 ST 独立验证。保留核心 `PostgresDialect`、保存规则和异常分类。

- [ ] **RP01 标量和时间**（45 + 65 = 110 行） 覆盖精确数值、枚举、二进制、日期时间、时区和属性级 `ScalarProvider`。二进制先用 ORM 投影复现 `ByteArrayReader` 调用 `getBytes(int)` 时的缺口，再单独评审共享 `MemoryResultSet` 的实现。RD04 只验证驱动快照。
- [ ] **RP02 数组**（45 + 65 = 110 行） 接入 `TypedList` 和数组，验证 `ANY`、空数组、含 NULL 数组、复合键 IN 与关联批量加载。
- [ ] **RP03 JSONB**（50 + 65 = 115 行） 适配 PG `Json` 和现有 `JsonCodec`。区分 SQL NULL、JSON null、对象和字符串。缺少 Databind 时普通查询可用。
- [ ] **RP04 批量返回主键**（50 + 65 = 115 行） 逐组关联结果，覆盖零行、单行、不同批次和失败停止。不能保证映射时同一连接串行执行。
- [ ] **RP05 保存点与唯一冲突**（50 + 65 = 115 行） 复用 `SaveErrors`，从结构化异常读表名和约束，恢复保存点后验证后续查询。翻译开关关闭时保留原异常。
- [ ] **RP06 写入回归**（15 + 95 = 110 行） 用真实关联、级联、乐观锁及逻辑删除验证已有 ORM 在 R2DBC 上的 SQL 顺序与失败状态。

## RJ · ReactorJSqlClient 的业务 API

依赖 ST、RP。按[业务 API 约定](SPRING-BOOT-DESIGN.md#业务-api-与空值)逐组启用签名测试，已完成的组不允许回退。每项同时覆盖未订阅和重复订阅行为。

- [ ] **RJ01 终结操作和签名对照**（35 + 80 = 115 行） 对照 `ReactiveExecutable` 和 `MutinyApiParityTest` 解析继承泛型，增加 `CompletionStage` 到 `Mono` 映射，先验证 `execute` 和回调异常。
- [ ] **RJ02 根查询**（70 + 50 = 120 行） 保留 `MutableQuery` 的条件、排序、分组、子查询和 `exists`。预构建查询用订阅时的事务。
- [ ] **RJ03 投影重载**（100 + 45 = 145 行） 核对 `RootSelectable` 所有列数和泛型，验证元组、Fetcher 与 DTO 的返回类型。
- [ ] **RJ04 单行基数**（45 + 70 = 115 行） 验证 `fetchOne*`、`fetchFirst*` 的缺行、多行和标量 NULL。列表内 NULL 保留。
- [ ] **RJ05 分页**（65 + 55 = 120 行） 核对 count、page、slice、自定义页工厂、排序优化和零行分页，计数与数据查询同连接。
- [ ] **RJ06 集合与派生表**（65 + 55 = 120 行） 验证子查询、CTE、递归表和集合运算使用同一执行作用域，错误组合在 SQL 前失败。
- [ ] **RJ07 实体查询**（75 + 55 = 130 行） 覆盖 `getEntities`、Class、Fetcher、View、`findByIds` 与 Map，沿用聚合根和关联各自的过滤规则。
- [ ] **RJ08 单条保存**（75 + 55 = 130 行） 对齐命令选项、模式、结果投影和便捷方法。校验返回字段与影响行数。
- [ ] **RJ09 批量保存**（75 + 55 = 130 行） 对齐批量命令、输入顺序和结果。空批次不借连接，失败时无隐式重试。
- [ ] **RJ10 删除命令**（55 + 55 = 110 行） 对齐删除模式、关联清理和批量 ID，检查返回的 `DeleteResult`。
- [ ] **RJ11 关联操作**（75 + 55 = 130 行） 覆盖关联查询、保存命令、反向关联、替换和解除，检查中间表记录。
- [ ] **RJ12 条件写入**（65 + 55 = 120 行） 对齐可变 update 和 delete，验证条件、赋值和行数。
- [ ] **RJ13 插入与冲突写**（75 + 55 = 130 行） 对齐 insert、upsert 和来源表，覆盖冲突分支。
- [ ] **RJ14 返回投影**（95 + 50 = 145 行） 补齐 `ReturningSelectable` 重载，验证返回多列与无返回行。
- [ ] **RJ15 客户端完整性**（60 + 70 = 130 行） 对齐派生过滤器、触发器、缓存、翻译器和执行回调。17 组业务类型整体比对，不能从链式调用泄出 Stage 终结方法。

## SC · Spring Boot 配置与扩展点

依赖 ST03。按[配置表](SPRING-BOOT-DESIGN.md#jimmer-配置)核对 `jimmer.reactive` 下的开关、语言、校验模式、26 个运行选项、事件来源和 Builder 补充项。每项核对默认值及应用覆盖后的行为。连接工厂与事务管理器沿用 Spring 配置。

- [ ] **SC01 全局配置**（50 + 60 = 110 行） 绑定 `enabled`、`language`、`database-validation-mode`。校验语言大小写、未知值和 Kotlin 依赖缺失。生成 IDE 配置元数据。
- [ ] **SC02 映射配置**（45 + 60 = 105 行） 方言、schema、枚举与外键策略传到 Builder，验证方言类和 Bean 优先级。
- [ ] **SC03 Fetcher 配置**（45 + 60 = 105 行） 引用策略、两种批次大小、JOIN 深度分别验证实际 SQL 和非法范围。
- [ ] **SC04 查询优化**（40 + 60 = 100 行） 两种 IN 填充、offset 阈值、反向分页，验证适用与不适用的方言路径。
- [ ] **SC05 保存约束**（45 + 60 = 105 行） 补齐约束翻译、严格事务、仅 ID 校验、解关联检查、转移、逻辑删除和命令 JOIN 上限。
- [ ] **SC06 保存结果**（35 + 60 = 95 行） 分别验证类型变更、默认 RETURNING、保存后读全字段，检查单命令覆盖。
- [ ] **SC07 SQL 日志**（45 + 60 = 105 行） 覆盖四个日志选项、自定义执行器和格式化器。核对调用点、NULL 类型及日志开关不改变预编译参数。
- [ ] **SC08 扩展点查找**（55 + 60 = 115 行） 单值策略按 Spring 候选规则注入，集合策略按顺序收集并按 Bean 身份去重。测试父子容器、排序、代理和歧义。
- [ ] **SC09 元数据与标量**（50 + 60 = 110 行） 接入实体管理、命名、schema、占位符、时区、标量和 JSON 编解码。Jackson 2、3 和缺少 Databind 分别验证。
- [ ] **SC10 生成器**（55 + 60 = 115 行） 对接主键及逻辑删除值 Provider。按类型和名称选 Bean，验证代理调用和未找到实现时的诊断。
- [ ] **SC11 解析器**（50 + 65 = 115 行） 对接 `ReactiveTransientResolverProvider`。由解析器执行的查询复用事务连接，取消和递归保护仍生效。
- [ ] **SC12 过滤与回调**（55 + 65 = 120 行） 覆盖 Filter、草稿预处理、拦截器和异常翻译。委托现有 Jimmer 规则，保留 Spring AOP。
- [ ] **SC13 定制与初始化**（45 + 60 = 105 行） 校验定制器与初始化器顺序。验证客户端和缓存复用注入的工厂，初始化失败不关闭应用池。

## RK · ReactorKSqlClient 与协程

依赖 RJ、SC。沿用[现有 Kotlin 体验约束](QUARKUS-DESIGN.md#kotlin-调用体验的设计约束)。先让独立 Kotlin 消费端通过编译和运行，再接可选协程。

- [ ] **RK01 Kotlin 版本与模型**（45 + 70 = 115 行） 隔离验证仓库 Kotlin 2.1.20、KSP 与 Boot BOM 选择的 stdlib 2.4.21。用官方 KSP 生成模型，核对运行时 DSL 签名和排除项。不能用跳过元数据检查掩盖冲突。
- [ ] **RK02 注入**（55 + 60 = 115 行） Kotlin 模式复用 Java 客户端注册 `ReactorKSqlClient`，Java 模式缺少 Kotlin SQL DSL 时照常启动。
- [ ] **RK03 查询 DSL**（60 + 60 = 120 行） 复用 `createKQuery`、属性表达式和隐式子查询，验证 `executeQuery` 和每次订阅的作用域。
- [ ] **RK04 投影与分页**（65 + 55 = 120 行） 验证元组、DTO、可空投影、单行基数、Page、Slice 和集合运算的 Kotlin 类型。
- [ ] **RK05 实体与过滤**（65 + 60 = 125 行） 对齐 `KClass`、Fetcher DSL、KFilter、KSpecification、按 ID 查询以及客户端定制和初始化。
- [ ] **RK06 保存**（70 + 60 = 130 行） 覆盖实体和 Input，验证普通保存、显式模式保存和命令默认关联策略，检查 `KSimpleSaveResult`。
- [ ] **RK07 批量和删除**（70 + 60 = 130 行） 核对批量结果顺序、删除命令、关联配置及 Kotlin 结果访问方式。
- [ ] **RK08 条件写入与作用域**（55 + 65 = 120 行） 复用 `executeKUpdate`、`executeKDelete` 和 `withConnection`，回调外派生对象失效。
- [ ] **RK09 可选协程**（45 + 70 = 115 行） 使用 `kotlinx-coroutines-reactor` 验证 `awaitSingleOrNull`、`executeAndAwait` 和 Spring 挂起事务。取消后无已提交写入。

## SX · 事件、缓存和验收

依赖 SC，Kotlin 和 Native 验收另依赖 RK。先对照现有 Quarkus 的启动顺序和事件时点。

- [ ] **SX01 事件**（55 + 65 = 120 行） 绑定 `trigger-type`，验证实体和关联事件、监听器抛错、回滚与提交后监听。
- [ ] **SX02 数据库元数据**（55 + 60 = 115 行） 复用纯校验规则，用 R2DBC 获取 PG 元数据，检查 schema、表、列和外键。
- [ ] **SX03 启动校验**（40 + 65 = 105 行） NONE 零借用，WARNING 汇总，ERROR 清理后阻止启动。校验先于缓存初始化。
- [ ] **SX04 查询缓存**（50 + 60 = 110 行） 从 Spring 注入缓存工厂和放弃回调。验证事务、显式连接、租户和派生查询的缓存边界。
- [ ] **SX05 事务失效**（45 + 70 = 115 行） 绑定事务缓存开关并复用 `ReactiveTransactionCacheOperator`，核对初始化、提交可见、回滚不可见和可空日志列。
- [ ] **SX06 消费与停机**（50 + 65 = 115 行） 绑定批次大小和间隔，在 Spring 独立事务中消费，验证失败重试、无重入和关闭等待。
- [ ] **SX07 Java WebFlux**（40 + 75 = 115 行） 在独立应用加入 WebFlux 和驱动，APT 生成 Book。用 `WebTestClient` 验证查询、404、保存与失败回滚。确认无 JDBC 和 Quarkus 依赖。
- [ ] **SX08 Kotlin WebFlux**（35 + 70 = 105 行） 独立 KSP 应用复用同样的业务请求，核对 Kotlin DSL、序列化和挂起事务。
- [ ] **SX09 AOT 与 Native**（45 + 65 = 110 行） 核对 Java 模式可选类型隔离和运行提示，再执行原生程序的真实 PG 查询。Kotlin 原生验收另列结果，不能用 AOT 编译通过代替。
- [ ] **SX10 消费端与发布检查**（30 + 65 = 95 行） 用独立 Gradle 和 Maven 示例验证 starter 依赖、BOM、驱动选择和类来源。复跑原 Java、Kotlin、Vert.x、Quarkus 真库回归。

## 运行本轮测试

沿用[一次性 PostgreSQL 的启动和清理脚本](QUARKUS-TASKS.md#postgresql-真库测试)，配置 `JIMMER_TEST_PG_URI` 和可选的 `JIMMER_TEST_PG_PASSWORD` 后执行以下命令。未配置 URI 且没有 `-PrequirePostgres` 时，可运行离线上下文、可控连接及更新数测试。R2DBC 的 7 项和 starter 的 2 项真库用例会跳过。

```sh
./gradlew :jimmer-reactive-sql:test :jimmer-reactive-vertx:test :jimmer-reactive-r2dbc:test :jimmer-reactive-spring-boot-starter:test -PrequirePostgres
```
