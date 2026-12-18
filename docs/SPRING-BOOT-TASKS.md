# Spring Boot 与 WebFlux 任务清单

[Spring Boot 接入设计](SPRING-BOOT-DESIGN.md) · [核心与 Quarkus 任务清单](QUARKUS-TASKS.md) · [每轮设计检查](QUARKUS-TASKS.md#每轮设计检查) · [R2DBC 与 Vert.x 数据库适配](DATABASE-TASKS.md) · [响应式测试收敛](TEST-TASKS.md)

**每轮第一项检查是[最大限度复用已有基础设施](SPRING-BOOT-DESIGN.md#首要约束--最大限度复用已有基础设施)。** 开工前对照 Quarkus、Vert.x、SQL 核心与上游 Jimmer 的同一调用链。优先直接复用，其次共享纯逻辑。无法复用或有更好的设计时，先提出具体差异、取舍与验证方法。评审记录须列出复用的实现、必要新增和回归证据。

**SP 至 SX 已完成。** Java 与 Kotlin 客户端共用 Spring 选出的 `ConnectionFactory`。见[启动、事件和事务缓存](SPRING-BOOT-DESIGN.md#事件与启动顺序)及[消费端验收](SPRING-BOOT-DESIGN.md#webflux-应用与消费验证)。

勾选项附有可检查的测试或实验记录。每项括号是实现与构建配置行数 + 测试与夹具行数，按[通用评审预算规则](QUARKUS-TASKS.md#如何控制每次-review-的大小)计算。每项独立可编译，先测内部路径再公开能力。超过 180 行先拆分。每次附上游复用点、必要差异和实测结果。涉及 PostgreSQL 的任务不能用跳过测试或仅编译通过代替。

下文行数、测试数量和验收环境是各阶段完成时的历史基线。当前命令见[运行本轮测试](#运行本轮测试)，套件拆分见 [TI](TEST-TASKS.md#ti--框架与全量验收)。

## 已建立的基线

- [x] **SB00a 模块和版本目录**（44 + 0 = 44 行） 独立 R2DBC 适配模块和单一 Spring Boot starter，JDK 21、Boot 4.2.0、R2DBC SPI、Reactor。IDE 与 Gradle 项目列表一致。
- [x] **SB00b Spring 框架验证**（0 + 127 = 127 行） [R2dbcStarterTest](../jimmer-reactive-spring-boot/jimmer-reactive-spring-boot-starter/src/test/java/io/github/flynndi/jimmer/reactive/spring/postgresdriver/R2dbcStarterTest.java) 验证无 Web 服务启动，[PostgresStarterTest](../jimmer-reactive-spring-boot/jimmer-reactive-spring-boot-starter/src/test/java/io/github/flynndi/jimmer/reactive/spring/postgres/PostgresStarterTest.java) 验证事务 ID 和 NULL 类型绑定。见[观测结果](SPRING-BOOT-DESIGN.md#现有验证)。这一组只验证框架行为，Jimmer 执行链见 RD。

## SP · 先判断是否需要调整核心

本轮仅增加测试依赖和实验用例，SQL 核心保持不变。[实验结论与后续边界](SPRING-BOOT-DESIGN.md#sp-阶段验证结果) · [共用可控连接](../jimmer-reactive-spring-boot/jimmer-reactive-spring-boot-starter/src/test/java/io/github/flynndi/jimmer/reactive/spring/support/RecordingConnection.java)

评审时先看 SP01 与 SP02 共用的 `SubscriptionScopeTest`，再看隔离、绑定和取消用例。共新增 12 个用例，另在原有 PostgreSQL 用例中验证 `Parameters.in(Long.class)`。

- [x] **SP01 预构建查询**（25 + 75 = 100 行） 在订阅前组装 Java 查询，分别用两个上下文订阅。用两条不同连接验证 `QueryExecution` 的实际归属，覆盖 `limit(0)` 不借连接。
- [x] **SP02 保存与回调作用域**（35 + 70 = 105 行） 对照旧命令与回调内新建命令实际使用的连接。验证重复订阅、回调抛错、命令失效，以及调用方连接可继续使用。
- [x] **SP03 过滤与缓存隔离**（35 + 75 = 110 行） 同一个 Mono 同时传入两个租户，按订阅派生过滤器并创建查询。交错完成，校验根和子查询参数。非事务可命中缓存，事务和显式连接不读共享缓存。
- [x] **SP04 类型信息**（40 + 65 = 105 行） 跟踪 `DbLiteral.DbNull` 从 SQL 到执行器的路径，分别检查查询、更新、批次以及自定义执行器。补查事务缓存直接传入的 null。
- [x] **SP05 取消信号与实际完成**（30 + 80 = 110 行） 覆盖等待借用、COUNT 在途、归还中和显式连接上的取消。记录 Future 取消、驱动完成、停止后续 SQL 和归还时点。

## RD · 第一条 PostgreSQL 查询

本轮沿用 [现有 ORM 与执行流程](SPRING-BOOT-DESIGN.md#r2dbc-驱动适配)，生产代码只增加 [R2dbcReactiveConnection](../jimmer-reactive-r2dbc/src/main/java/io/github/flynndi/jimmer/reactive/r2dbc/R2dbcReactiveConnection.java) 与 [R2dbcReactiveExecutor](../jimmer-reactive-r2dbc/src/main/java/io/github/flynndi/jimmer/reactive/r2dbc/R2dbcReactiveExecutor.java)，同时将原有占位符渲染移入共享模块。驱动模块无 Spring 和 Vert.x 生产依赖。

为便于逐项评审，将夹具与连接所有权、渲染实现与原测试迁移、类型保留与实际绑定分开列出。行数包含移动前的删除和移动后的新增，同一文件的公共部分只统计一次。

- [x] **RD01a 真库夹具**（44 + 50 = 94 行） [PostgresTestSupport](../jimmer-reactive-r2dbc/src/test/java/io/github/flynndi/jimmer/reactive/r2dbc/postgres/PostgresTestSupport.java) 从 `ConnectionFactory` 获取独立连接。各模块通过 `postgresTest` 运行真库用例。
- [x] **RD01b 连接借还**（46 + 76 = 122 行） 复用 `ReactiveConnectionManager.of`。[连接测试](../jimmer-reactive-r2dbc/src/test/java/io/github/flynndi/jimmer/reactive/r2dbc/R2dbcConnectionManagerTest.java) 验证创建失败、空结果、等待关闭、关闭失败只释放一次和外部连接免借还。
- [x] **RD02a 共享占位符**（101 + 0 = 101 行） [ParameterMarkers](../jimmer-reactive-sql/src/main/java/io/github/flynndi/jimmer/reactive/runtime/ParameterMarkers.java) 从 Vert.x 移到 SQL 模块，两端共用 `POSTGRES`。Vert.x 显式传入的驱动仍优先决定语法。
- [x] **RD02b 占位符回归**（0 + 109 = 109 行） [通用测试](../jimmer-reactive-sql/src/test/java/io/github/flynndi/jimmer/reactive/runtime/ParameterMarkersTest.java) 随实现迁移。覆盖类型后缀、JSON 运算符、字面量、错误偏移。保留 [Vert.x 驱动测试](../jimmer-reactive-vertx/src/test/java/io/github/flynndi/jimmer/reactive/vertx/postgresdriver/PostgresParameterMarkersTest.java)，重复值由 RD03b 在真库验证。
- [x] **RD03a 保留空值类型**（56 + 25 = 81 行） 将 [SP04 实验](../jimmer-reactive-spring-boot/jimmer-reactive-spring-boot-starter/src/test/java/io/github/flynndi/jimmer/reactive/spring/transaction/ParameterBindingTest.java) 改用生产执行器。查询、更新、批次均在默认解包前保留 `DbNull` 类型。实际多组返回留给 RP04。
- [x] **RD03b 单组绑定**（16 + 69 = 85 行） [真库用例](../jimmer-reactive-r2dbc/src/test/java/io/github/flynndi/jimmer/reactive/r2dbc/postgres/PostgresConnectionTest.java) 覆盖自定义执行器、转换后的 `DbValue`、重复值、UUID 和有类型 NULL。`$1` 对应索引 0。缓存日志的插入和标记替换由目标列推断裸 null 的类型。
- [x] **RD04 结果快照**（29 + 35 = 64 行） 在 `Result.map` 内按序读列并复制必要值。连接归还后核对重名列、空行集、SQL NULL、二进制和 JSON 文本。用现有 Jimmer Reader 读取含空列和 UUID 类型名的投影。
- [x] **RD05 ORM 按 ID 查询**（0 + 87 = 87 行） [PostgresOrmTest](../jimmer-reactive-r2dbc/src/test/java/io/github/flynndi/jimmer/reactive/r2dbc/postgres/PostgresOrmTest.java) 沿用 APT 生成的 `Book` 和 `BookStore`。核对投影、缺行、根过滤、关联查询及每次操作只借还一次。
- [x] **RD06 写入与返回值**（11 + 46 = 57 行） 多条结果依次消费，聚合实际更新数并[检查溢出](../jimmer-reactive-r2dbc/src/test/java/io/github/flynndi/jimmer/reactive/r2dbc/R2dbcUpdateCountTest.java)。沿用保存命令读出 `INSERT … RETURNING` 的自增主键，并通过 `findById` 回读。

**RD 验收结果**　JDK 21、PostgreSQL 17.12 下执行全仓 `check`，强制启用真库并重新执行全部任务。913 项测试通过，零跳过。R2DBC 模块的 11 项中有 7 项使用 PostgreSQL。核对 `runtimeClasspath`，驱动模块不传递 Spring、Vert.x、Quarkus 或 PostgreSQL 驱动。Spring 事务传播由 ST 单独验收。

## ST · Spring 首次接入与事务

本轮对照 [Quarkus 事务池](../quarkus-jimmer-reactive/runtime/src/main/java/io/github/flynndi/jimmer/reactive/quarkus/runtime/JimmerTransactionalPool.java) 和 [MutinyJSqlClient](../quarkus-jimmer-reactive/runtime/src/main/java/io/github/flynndi/jimmer/reactive/quarkus/MutinyJSqlClient.java)，保留 Jimmer 的查询、缓存、写入、取消和回调失效规则。框架差异与必要的核心改动见 [执行与事务](SPRING-BOOT-DESIGN.md#执行与事务)。同一文件分项评审，公共部分只计一次。

- [x] **ST01a 按订阅派生客户端**（78 + 29 = 107 行） [SpringConnectionManager](../jimmer-reactive-spring-boot/jimmer-reactive-spring-boot-starter/src/main/java/io/github/flynndi/jimmer/reactive/spring/transaction/SpringConnectionManager.java) 按订阅捕获 Context，借还交给 `DatabaseClient.inConnection`。内部 `withConnectionManager` 复用原有派生构造器，未订阅和 `limit(0)` 不借连接，普通读取保留对象缓存。
- [x] **ST01b 上下文贯穿驱动**（27 + 84 = 111 行） [连接测试](../jimmer-reactive-spring-boot/jimmer-reactive-spring-boot-starter/src/test/java/io/github/flynndi/jimmer/reactive/spring/transaction/SpringConnectionManagerTest.java) 核对借用、执行、行映射、更新计数和释放看到的上下文。验证每次订阅独立，成功和失败均释放一次。只给 `Statement.execute` 写入上下文时，两种 `Result` 订阅都会失败。
- [x] **ST02a PostgreSQL 夹具**（0 + 95 = 95 行） [共享夹具](../jimmer-reactive-spring-boot/jimmer-reactive-spring-boot-starter/src/testFixtures/java/io/github/flynndi/jimmer/reactive/spring/PostgresTestSupport.java) 复用官方 APT 模型，每例创建并清理独立 schema，使用观察连接核对事务结果。
- [x] **ST02b 最小 Java 入口**（65 + 32 = 97 行） [ReactorJSqlClient](../jimmer-reactive-spring-boot/jimmer-reactive-spring-boot-starter/src/main/java/io/github/flynndi/jimmer/reactive/spring/ReactorJSqlClient.java) 的 `findById` 和 `findOneById` 支持实体类和 Fetcher。验证缺行、重复订阅和跨 `publishOn` 的事务 ID 与后端 PID。
- [x] **ST03a 自动装配**（40 + 68 = 108 行） [自动配置](../jimmer-reactive-spring-boot/jimmer-reactive-spring-boot-starter/src/main/java/io/github/flynndi/jimmer/reactive/spring/autoconfigure/JimmerReactiveAutoConfiguration.java) 沿用 Boot 或用户提供的工厂，按 `@Primary` 消歧，不注册裸 Stage 客户端。提前接入 SC09 中可选的 `EntityManager` Bean，缺省时使用 APT 资源。
- [x] **ST03b 退让与开关**（7 + 49 = 56 行） [上下文测试](../jimmer-reactive-spring-boot/jimmer-reactive-spring-boot-starter/src/test/java/io/github/flynndi/jimmer/reactive/spring/autoconfigure/JimmerReactiveAutoConfigurationTest.java) 验证没有唯一工厂、禁用和用户已注册客户端时退让。`enabled` 默认启用，严格写入默认关闭。
- [x] **ST04 写入与严格模式**（7 + 44 = 51 行） `save(entity)` 沿用保存命令。旧 Mono 在无事务时拒绝严格写入，在事务内重新订阅成功，普通写入允许自动提交。按首条 SQL 的执行次数验收。
- [x] **ST05 声明式与编程式事务**（0 + 63 = 63 行） [混合写入](../jimmer-reactive-spring-boot/integration-tests-java/src/test/java/io/github/flynndi/jimmer/reactive/spring/postgres/transaction/SpringTransactionTest.java) 使用 Boot 自动配置的客户端。`@Transactional` 代理和 `TransactionalOperator` 均覆盖提交、第二条 SQL 失败回滚和独立连接回读。
- [x] **ST06 传播与挂起**（0 + 16 = 16 行） [身份对照](../jimmer-reactive-spring-boot/integration-tests-java/src/test/java/io/github/flynndi/jimmer/reactive/spring/postgres/transaction/SpringTransactionTest.java) 验证 `REQUIRED` 复用、`REQUIRES_NEW` 和 `NOT_SUPPORTED` 切换以及外层连接恢复。嵌套保存点另行验收。
- [x] **ST07 事务状态判断**（25 + 54 = 79 行） [严格写入测试](../jimmer-reactive-spring-boot/integration-tests-java/src/test/java/io/github/flynndi/jimmer/reactive/spring/postgres/transaction/StrictMutationTest.java) 检查同工厂真实事务和连接身份。覆盖仅同步清理、另一工厂手动事务、同工厂另一连接以及 Spring 代理。
- [x] **ST08 等待连接时取消**（0 + 11 = 11 行） 在发起借用后取消，晚到的连接只释放一次，不执行 SQL。直接复用核心 `executeCancellable` 的取消隔离。
- [x] **ST09 写入中取消**（27 + 60 = 87 行） [锁等待测试](../jimmer-reactive-spring-boot/integration-tests-java/src/test/java/io/github/flynndi/jimmer/reactive/spring/postgres/transaction/SpringTransactionTest.java) 用 `beforeCompletion` 等待真实驱动工作结束。PG 序列证明只有第一条写入到达数据库。解锁后回滚，库中无数据，单连接池复用同一后端并可再次提交。
- [x] **ST10 显式作用域**（28 + 102 = 130 行） [作用域测试](../jimmer-reactive-spring-boot/jimmer-reactive-spring-boot-starter/src/test/java/io/github/flynndi/jimmer/reactive/spring/client/ReactorConnectionScopeTest.java) 覆盖空完成、异常、嵌套、取消、泄漏的命令与客户端。内层操作使用当前订阅上下文，外部连接归调用方。

**ST 验收结果**　JDK 21、PostgreSQL 17.12 下全仓 936 项通过，零跳过。starter 共 38 项，其中 13 项使用 PostgreSQL。另用[独立应用](SPRING-BOOT-DESIGN.md#独立消费验证)验证默认模型扫描和事务写入。

## RP · PostgreSQL 类型和写入

依赖 RD、ST。评审时建议先看共享 JSONB 标记（RP03a）和参数提取（RP02a–b），再看 R2DBC 方言接入（RP03b）。复用点及驱动差异见[适配说明](SPRING-BOOT-DESIGN.md#postgresql-类型与写入)。提取代码时两端的增删均计入行数。

- [x] **RP01a 共享读取入口**（59 + 32 = 91 行） ORM 投影先复现 `ByteArrayReader` 调用 `getBytes(int)` 失败，再给 [MemoryResultSet](../jimmer-reactive-sql/src/main/java/io/github/flynndi/jimmer/reactive/impl/MemoryResultSet.java) 补齐字节、数字及日期时间读取。[ReaderManager](../jimmer-reactive-sql/src/main/java/org/babyfish/jimmer/sql/runtime/ReaderManager.java) 直接读本地日期和时间。统一[真库夹具](../jimmer-reactive-r2dbc/src/test/java/io/github/flynndi/jimmer/reactive/r2dbc/postgres/PostgresTestSupport.java)的客户端和连接。
- [x] **RP01b 标量映射**（0 + 86 = 86 行） [标量测试](../jimmer-reactive-r2dbc/src/test/java/io/github/flynndi/jimmer/reactive/r2dbc/postgres/PostgresScalarTypeTest.java) 使用已有 APT 模型验证二进制、超过 long 范围的整数、高精度小数、数值空值、枚举和属性级 `ScalarProvider`，覆盖谓词与投影。
- [x] **RP01c 客户端时区**（14 + 53 = 67 行） [Variables](../jimmer-reactive-sql/src/main/java/org/babyfish/jimmer/sql/ast/impl/Variables.java) 按客户端时区绑定旧日期类型。以 `TimeRow` 验证时间戳读写、微秒、夏令时跳跃区间以及客户端、会话和 JVM 时区不同的情况。
- [x] **RP02a 共享时间转换**（75 + 0 = 75 行） 把 Vert.x 的时间值和组件类型转换移到 [PostgresParameters](../jimmer-reactive-sql/src/main/java/io/github/flynndi/jimmer/reactive/runtime/PostgresParameters.java)。时间数组和带类型 NULL 共用类型选择，SQL 模块保持无驱动依赖。
- [x] **RP02b 共享数组绑定**（101 + 0 = 101 行） 从 [VertxReactiveConnection](../jimmer-reactive-vertx/src/main/java/io/github/flynndi/jimmer/reactive/vertx/VertxReactiveConnection.java) 提取 `TypedList` 解包及数组转换。保留空数组的组件类型，处理含 NULL 的数组与 `Object[]` 形式的 IN 值。
- [x] **RP02c 数组与关联**（1 + 111 = 112 行） [数组测试](../jimmer-reactive-r2dbc/src/test/java/io/github/flynndi/jimmer/reactive/r2dbc/postgres/PostgresArrayTest.java) 验证原始类型数组、包装类型数组、列表、UUID 根查询的 `ANY`、复合键元组和一次批量关联加载。[类型测试](../jimmer-reactive-r2dbc/src/test/java/io/github/flynndi/jimmer/reactive/r2dbc/postgres/PostgresConnectionTest.java) 用 `pg_typeof` 核对空日期和时间的绑定类型。
- [x] **RP03a 共享 JSONB 语义**（93 + 0 = 93 行） 从 Vert.x 方言提取 [PostgresJsonDialect](../jimmer-reactive-sql/src/main/java/io/github/flynndi/jimmer/reactive/runtime/PostgresJsonDialect.java)，共享标记、SQL 类型和 Reader。[VertxPostgresDialect](../jimmer-reactive-vertx/src/main/java/io/github/flynndi/jimmer/reactive/vertx/VertxPostgresDialect.java) 保留自身的 JSON 值与 `Tuple.JSON_NULL` 转换。
- [x] **RP03b R2DBC 方言与默认扫描**（54 + 79 = 133 行） [R2dbcPostgresDialect](../jimmer-reactive-r2dbc/src/main/java/io/github/flynndi/jimmer/reactive/r2dbc/R2dbcPostgresDialect.java) 配合现有 `JsonCodec` 和 PG `Json`，通过 [Dialect](../jimmer-reactive-sql/src/main/java/org/babyfish/jimmer/sql/dialect/Dialect.java) 的按类型重载仅让 JSONB、bytea 退回标量 IN。[真库](../jimmer-reactive-r2dbc/src/test/java/io/github/flynndi/jimmer/reactive/r2dbc/postgres/PostgresJsonbTest.java) 区分 SQL NULL、JSON null、字符串和对象。[Boot 默认扫描](../jimmer-reactive-spring-boot/jimmer-reactive-spring-boot-starter/src/test/java/io/github/flynndi/jimmer/reactive/spring/autoconfigure/JimmerReactiveAutoConfigurationTest.java) 覆盖含 `@Serialized` 的模型。
- [x] **RP04a 批量返回主键**（15 + 63 = 78 行） [驱动](../jimmer-reactive-r2dbc/src/main/java/io/github/flynndi/jimmer/reactive/r2dbc/R2dbcReactiveConnection.java) 按输入在同一连接串行消费 `RETURNING`。[批量测试](../jimmer-reactive-r2dbc/src/test/java/io/github/flynndi/jimmer/reactive/r2dbc/postgres/PostgresBatchSaveTest.java) 验证空批次、零行、单行、不同插入列、主键回填和遇错即停。
- [x] **RP04b 取消后停止下一次写入**（20 + 42 = 62 行） 复用 `Dialect.isBatchDumb()` 和 [批量命令](../jimmer-reactive-sql/src/main/java/io/github/flynndi/jimmer/reactive/impl/ReactiveBatchEntitySaveCommandImpl.java) 原有的逐行执行路径。第一项执行中取消，等它结束后才归还连接，同形状第二项不会提交给驱动。
- [x] **RP05a 唯一冲突诊断**（34 + 62 = 96 行） [驱动异常](../jimmer-reactive-r2dbc/src/main/java/io/github/flynndi/jimmer/reactive/r2dbc/PostgresErrors.java) 只取结构化字段。两端共用 PostgreSQL 唯一冲突 SQLSTATE，沿用 `SaveErrors` 的翻译开关。[冲突测试](../jimmer-reactive-r2dbc/src/test/java/io/github/flynndi/jimmer/reactive/r2dbc/postgres/PostgresConflictTest.java) 覆盖表、schema、约束、原异常和其他完整性错误。
- [x] **RP05b 保存点与外层事务**（36 + 36 = 72 行） [保存点](../jimmer-reactive-r2dbc/src/main/java/io/github/flynndi/jimmer/reactive/r2dbc/PostgresSavepoint.java) 使用 R2DBC SPI，复用 [SaveErrors](../jimmer-reactive-sql/src/main/java/io/github/flynndi/jimmer/reactive/impl/SaveErrors.java) 的恢复、调查和释放顺序。[Spring 真库](../jimmer-reactive-spring-boot/integration-tests-java/src/test/java/io/github/flynndi/jimmer/reactive/spring/postgres/transaction/SpringTransactionTest.java) 捕获 `NotUnique` 后继续保存并提交。独立连接验证恢复后仍能由外层回滚。
- [x] **RP06 写入回归**（0 + 135 = 135 行） [写入测试](../jimmer-reactive-r2dbc/src/test/java/io/github/flynndi/jimmer/reactive/r2dbc/postgres/PostgresMutationTest.java) 使用 Worker、Task、BookStore、Department 和 Employee 验证父子主键、子项失败停止、乐观锁冲突、级联逻辑删除以及 SQL 顺序。沿用已有保存、关联与删除实现。

**RP 验收结果**　JDK 21、PostgreSQL 17.12 下强制重跑全仓 `check`，962 项通过，零跳过。R2DBC 模块 35 项，31 项使用真库。starter 40 项，14 项使用真库。另用[独立消费端](SPRING-BOOT-DESIGN.md#独立消费验证)验证默认实体扫描、无 Databind 的普通读写和驱动依赖隔离。

## RJ · ReactorJSqlClient 的业务 API

对照[业务 API 约定](SPRING-BOOT-DESIGN.md#业务-api-与空值)和[预建查询与命令](SPRING-BOOT-DESIGN.md#预建查询与命令)评审。建议先看 RJ01c 的订阅执行与 RJ06 的递归 CTE 修复，再按业务类型查阅对应的真库测试。跨项的 `ReactorJSqlClient` 和 `ReactorEntities` 按方法归入各项。共享签名检查和原测试移出的代码均计入测试行数。

- [x] **RJ01a 共享签名检查**（3 + 98 = 101 行） 把 Quarkus 的泛型解析提取到 SQL 的 [testFixtures](../jimmer-reactive-sql/src/testFixtures/java/io/github/flynndi/jimmer/reactive/testing/ReactiveApiParity.java)，检查继承方法、类型边界、嵌套返回类型与可变参数。
- [x] **RJ01b 保留 Mutiny 校验**（1 + 83 = 84 行） [MutinyApiParityTest](../quarkus-jimmer-reactive/integration-tests-java/src/test/java/io/github/flynndi/jimmer/reactive/quarkus/it/mutiny/MutinyApiParityTest.java) 沿用原 17 组类型映射，改用共享检查器。
- [x] **RJ01c 预建操作的执行环境**（108 + 17 = 125 行） [ReactiveStatements](../jimmer-reactive-sql/src/main/java/io/github/flynndi/jimmer/reactive/impl/ReactiveStatements.java) 按订阅派生执行环境，复用 `withConnectionManager`，保留原显式连接的有效期。[真库夹具](../jimmer-reactive-spring-boot/jimmer-reactive-spring-boot-starter/src/testFixtures/java/io/github/flynndi/jimmer/reactive/spring/PostgresTestSupport.java) 复用 R2DBC 方言、执行器与连接工厂。
- [x] **RJ01d 冷执行入口**（71 + 39 = 110 行） [ReactorExecutable](../jimmer-reactive-spring-boot/jimmer-reactive-spring-boot-starter/src/main/java/io/github/flynndi/jimmer/reactive/spring/ReactorExecutable.java) 与 [客户端](../jimmer-reactive-spring-boot/jimmer-reactive-spring-boot-starter/src/main/java/io/github/flynndi/jimmer/reactive/spring/ReactorJSqlClient.java) 统一返回 `Mono`。[回调测试](../jimmer-reactive-spring-boot/jimmer-reactive-spring-boot-starter/src/test/java/io/github/flynndi/jimmer/reactive/spring/client/ReactorClientTest.java) 覆盖延迟调用、二次订阅、同步异常、失败 Stage 和空值。
- [x] **RJ01e 显式连接**（40 + 18 = 58 行） [SpringConnectionManager](../jimmer-reactive-spring-boot/jimmer-reactive-spring-boot-starter/src/main/java/io/github/flynndi/jimmer/reactive/spring/transaction/SpringConnectionManager.java) 统一校验事务参与情况。非 R2DBC 连接仍可读，不能靠自报状态通过严格写入。回调外的查询和命令失效，包括 `limit(0)`。
- [x] **RJ02 根查询**（121 + 54 = 175 行） [ReactorMutableRootQuery](../jimmer-reactive-spring-boot/jimmer-reactive-spring-boot-starter/src/main/java/io/github/flynndi/jimmer/reactive/spring/ReactorMutableRootQuery.java) 实现原生 `MutableQuery`。复用条件、分组、排序和 `exists`。[并发订阅](../jimmer-reactive-spring-boot/integration-tests-java/src/test/java/io/github/flynndi/jimmer/reactive/spring/postgres/client/ReactorQueryTest.java) 分别核对 Spring 事务 ID 和后端进程，配置回调仅执行一次。
- [x] **RJ03 投影重载**（81 + 22 = 103 行） [ReactorRootSelectable](../jimmer-reactive-spring-boot/jimmer-reactive-spring-boot-starter/src/main/java/io/github/flynndi/jimmer/reactive/spring/ReactorRootSelectable.java) 对齐所有列数。验证 APT 生成的 Fetcher、DTO、分组元组和 `TupleMapper`。
- [x] **RJ04 单行基数与集合运算**（57 + 38 = 95 行） [ReactorTypedRootQuery](../jimmer-reactive-spring-boot/jimmer-reactive-spring-boot-starter/src/main/java/io/github/flynndi/jimmer/reactive/spring/ReactorTypedRootQuery.java) 复用核心的基数判断和集合投影校验。验证缺行、多行、标量 NULL、列表中的 NULL，拒绝跨客户端合并。
- [x] **RJ05 分页**（87 + 82 = 169 行） [分页测试](../jimmer-reactive-spring-boot/integration-tests-java/src/test/java/io/github/flynndi/jimmer/reactive/spring/postgres/client/ReactorQueryTest.java) 覆盖 `reselect`、计数、自定义页、空页、Slice 和逆序优化。COUNT 和数据查询共享连接。
- [x] **RJ06 派生表和递归 CTE**（42 + 87 = 129 行） [集合查询测试](../jimmer-reactive-spring-boot/integration-tests-java/src/test/java/io/github/flynndi/jimmer/reactive/spring/postgres/client/ReactorSetTest.java) 覆盖子查询、派生表、递归与 `unionAll`。修复 [重复渲染](../jimmer-reactive-sql/src/main/java/org/babyfish/jimmer/sql/ast/impl/query/BaseQueryExportAnalysis.java) 时递归自连接被挂到起始分支的问题。
- [x] **RJ07a 实体查询入口**（113 + 20 = 133 行） [ReactorEntities](../jimmer-reactive-spring-boot/jimmer-reactive-spring-boot-starter/src/main/java/io/github/flynndi/jimmer/reactive/spring/ReactorEntities.java) 沿用核心按 ID 查询，保留 `forUpdate` 和普通查询的差异。一次性 ID 输入在组装时留存。
- [x] **RJ07b 示例、视图与关联过滤**（28 + 65 = 93 行） [实体真库测试](../jimmer-reactive-spring-boot/integration-tests-java/src/test/java/io/github/flynndi/jimmer/reactive/spring/postgres/client/ReactorEntitiesTest.java) 核对 Class、Fetcher、View、Map、Example、逻辑删除和关联过滤器，以及本事务新增的关联。
- [x] **RJ08 单条保存**（105 + 45 = 150 行） [保存测试](../jimmer-reactive-spring-boot/integration-tests-java/src/test/java/io/github/flynndi/jimmer/reactive/spring/postgres/client/ReactorSaveTest.java) 核对预建命令选项、`SaveMode`、`AssociatedSaveMode`、结果投影、回滚和影响行数。
- [x] **RJ09 批量保存**（91 + 56 = 147 行） [批量命令](../jimmer-reactive-spring-boot/jimmer-reactive-spring-boot-starter/src/main/java/io/github/flynndi/jimmer/reactive/spring/ReactorBatchEntitySaveCommand.java) 保留输入顺序和核心命令快照。验证生成 ID、空批次零借用、失败不重试，以及一次性迭代器在便捷方法中重复订阅。
- [x] **RJ10 删除命令**（87 + 17 = 104 行） [ReactorDeleteCommand](../jimmer-reactive-spring-boot/jimmer-reactive-spring-boot-starter/src/main/java/io/github/flynndi/jimmer/reactive/spring/ReactorDeleteCommand.java) 保留删除模式、关联清理、严格事务和 `DeleteResult`。用重复 ID 验证去重和逻辑删除。
- [x] **RJ11a 关联与反向操作**（107 + 61 = 168 行） [关联真库测试](../jimmer-reactive-spring-boot/integration-tests-java/src/test/java/io/github/flynndi/jimmer/reactive/spring/postgres/client/ReactorAssociationTest.java) 核对中间表查询、替换、反向解除和同事务内的可见性。
- [x] **RJ11b 关联命令与清理**（65 + 20 = 85 行） [关联保存命令](../jimmer-reactive-spring-boot/jimmer-reactive-spring-boot-starter/src/main/java/io/github/flynndi/jimmer/reactive/spring/ReactorAssociationSaveCommand.java) 沿用冲突与替换选项，验证删除端点时中间表清理、回滚和再次订阅。
- [x] **RJ12a 条件更新**（71 + 44 = 115 行） [条件写入测试](../jimmer-reactive-spring-boot/integration-tests-java/src/test/java/io/github/flynndi/jimmer/reactive/spring/postgres/client/ReactorDmlTest.java) 覆盖原生 `Filterable`、表达式赋值、条件回调次数、严格事务和更新行数。
- [x] **RJ12b 条件删除**（64 + 17 = 81 行） [ReactorMutableDelete](../jimmer-reactive-spring-boot/jimmer-reactive-spring-boot-starter/src/main/java/io/github/flynndi/jimmer/reactive/spring/ReactorMutableDelete.java) 委托已有删除计划，验证物理删除、回滚、重新执行与零行。
- [x] **RJ13 插入与冲突写**（124 + 54 = 178 行） [插入真库测试](../jimmer-reactive-spring-boot/integration-tests-java/src/test/java/io/github/flynndi/jimmer/reactive/spring/postgres/client/ReactorInsertTest.java) 验证 insert-select 和 upsert 读取当次事务的数据源表，检查冲突忽略、插入和更新分支。
- [x] **RJ14 返回投影**（112 + 24 = 136 行） [ReactorReturningSelectable](../jimmer-reactive-spring-boot/jimmer-reactive-spring-boot-starter/src/main/java/io/github/flynndi/jimmer/reactive/spring/ReactorReturningSelectable.java) 对齐单列、多列和自定义元组。复用返回行读取，零行不调用映射器。
- [x] **RJ15 客户端完整性**（30 + 83 = 113 行） [ReactorApiParityTest](../jimmer-reactive-spring-boot/integration-tests-java/src/test/java/io/github/flynndi/jimmer/reactive/spring/client/ReactorApiParityTest.java) 校验全部 17 组类型，链式返回值不泄漏 Stage。[隔离测试](../jimmer-reactive-spring-boot/jimmer-reactive-spring-boot-starter/src/test/java/io/github/flynndi/jimmer/reactive/spring/client/SubscriptionIsolationTest.java) 验证按订阅选择过滤器，另核对缓存、触发器、BinLog 和命令级异常翻译。

**RJ 验收结果**　JDK 21、PostgreSQL 17.12，强制重跑全仓 `check`，989 项通过，零失败、零跳过。starter 67 项，其中 36 项使用 PostgreSQL。独立应用以官方 APT 生成模型，在同一事务内执行预建保存和查询，提交后再次订阅读回原值。动态租户使用 `Mono.deferContextual` 在订阅时选取过滤器和创建查询。

## SC · Spring Boot 配置与扩展点

参照[配置清单和生效范围](SPRING-BOOT-DESIGN.md#jimmer-配置)。建议先看 SC01b 的共享逻辑和 SC08 的候选查找，再看 SC10c 的泛型校验。配置绑定和共用测试夹具只在首处计数。迁移到 SQL 共享夹具的模型按测试夹具统计，计入原位置的删除和新位置的新增。

- [x] **SC01a 属性绑定与 IDE 元数据**（99 + 65 = 164 行） 用 [Boot 配置处理器](../jimmer-reactive-spring-boot/jimmer-reactive-spring-boot-starter/build.gradle.kts) 为 [JimmerReactiveProperties](../jimmer-reactive-spring-boot/jimmer-reactive-spring-boot-starter/src/main/java/io/github/flynndi/jimmer/reactive/spring/autoconfigure/JimmerReactiveProperties.java) 生成元数据。[启动测试](../jimmer-reactive-spring-boot/jimmer-reactive-spring-boot-starter/src/test/java/io/github/flynndi/jimmer/reactive/spring/autoconfigure/JimmerReactivePropertiesTest.java) 校验语言、缺少 Kotlin 模块、校验模式、缓存参数及错误配置名。
- [x] **SC01b 共用 Builder 映射**（89 + 79 = 168 行） 从 Quarkus 提取 [ReactiveSqlClientConfig](../jimmer-reactive-sql/src/main/java/io/github/flynndi/jimmer/reactive/runtime/ReactiveSqlClientConfig.java)。两端共用 16 项设置的应用逻辑及方言选择。[配置对照](../jimmer-reactive-spring-boot/jimmer-reactive-spring-boot-starter/src/test/java/io/github/flynndi/jimmer/reactive/spring/autoconfigure/SqlClientSettingsTest.java) 逐项检查运行时默认值和覆盖值。
- [x] **SC01c IDE 属性说明**（40 + 0 = 40 行） 在属性记录中标明各选项用途和生效条件，检查 starter JAR 中的 `META-INF/spring-configuration-metadata.json`，34 个配置键均含说明。
- [x] **SC02 方言与映射**（66 + 85 = 151 行） [元数据装配](../jimmer-reactive-spring-boot/jimmer-reactive-spring-boot-starter/src/main/java/io/github/flynndi/jimmer/reactive/spring/autoconfigure/JimmerMetadataBeans.java) 按显式类、应用 Bean、驱动默认值选择方言。[映射测试](../jimmer-reactive-spring-boot/jimmer-reactive-spring-boot-starter/src/test/java/io/github/flynndi/jimmer/reactive/spring/autoconfigure/MappingConfigTest.java) 核对通用 PostgreSQL 类名、多个候选、schema、命名、时区与枚举转换。
- [x] **SC03 Fetcher 配置**（0 + 95 = 95 行） 通过[真库 SQL 记录](../jimmer-reactive-spring-boot/integration-tests-java/src/test/java/io/github/flynndi/jimmer/reactive/spring/postgres/config/ConfigTestSupport.java)和[抓取测试](../jimmer-reactive-spring-boot/integration-tests-java/src/test/java/io/github/flynndi/jimmer/reactive/spring/postgres/config/FetcherConfigTest.java)核对两种批次大小、引用抓取策略和 JOIN 深度。
- [x] **SC04 查询优化**（0 + 89 = 89 行） [PostgreSQL](../jimmer-reactive-spring-boot/integration-tests-java/src/test/java/io/github/flynndi/jimmer/reactive/spring/postgres/config/QueryConfigTest.java) 验证 `ANY`、offset 优化阈值和逆序尾页。[离线方言](../jimmer-reactive-spring-boot/jimmer-reactive-spring-boot-starter/src/test/java/io/github/flynndi/jimmer/reactive/spring/autoconfigure/InListConfigTest.java) 验证普通与展开的 IN 列表填充彼此独立。
- [x] **SC05a 复用解关联模型**（0 + 86 = 86 行） 把 Vert.x 的 [DissociationParent](../jimmer-reactive-sql/src/testFixtures/java/org/babyfish/jimmer/sql/model/wild/DissociationParent.java) 和子表迁到共享 APT 测试模型。原用例调整导入，保留真实外键和逻辑删除列。
- [x] **SC05b 保存约束**（0 + 95 = 95 行） [保存测试](../jimmer-reactive-spring-boot/integration-tests-java/src/test/java/io/github/flynndi/jimmer/reactive/spring/postgres/config/SaveConfigTest.java) 对照严格事务、约束翻译、仅 ID 校验、转移、解关联、逻辑删除和命令 JOIN 上限。
- [x] **SC06 保存结果**（0 + 65 = 65 行） [结果测试](../jimmer-reactive-spring-boot/integration-tests-java/src/test/java/io/github/flynndi/jimmer/reactive/spring/postgres/config/SaveConfigTest.java) 通过数据库触发器和继承模型验证默认 RETURNING、保存后读全字段与类型变更。命令覆盖不修改客户端默认值。
- [x] **SC07 SQL 日志**（8 + 77 = 85 行） [日志测试](../jimmer-reactive-spring-boot/jimmer-reactive-spring-boot-starter/src/test/java/io/github/flynndi/jimmer/reactive/spring/autoconfigure/SqlLoggingConfigTest.java) 同时核对四项日志设置、自定义格式化器、调用点及传给执行器的实际 SQL、类型化 NULL 与绑定参数。
- [x] **SC08 Spring 候选查找**（48 + 51 = 99 行） [SqlClientBeans](../jimmer-reactive-spring-boot/jimmer-reactive-spring-boot-starter/src/main/java/io/github/flynndi/jimmer/reactive/spring/autoconfigure/SqlClientBeans.java) 按 Spring 候选规则选择单值，按顺序和实例身份收集集合。共用[上下文夹具](../jimmer-reactive-spring-boot/jimmer-reactive-spring-boot-starter/src/test/java/io/github/flynndi/jimmer/reactive/spring/support/SpringClientTestSupport.java)，歧义、父子容器、代理和别名分别由 SC02、SC10、SC12、SC13 验证。
- [x] **SC09a 元数据和标量**（0 + 14 = 14 行） [默认扫描](../jimmer-reactive-spring-boot/jimmer-reactive-spring-boot-starter/src/test/java/io/github/flynndi/jimmer/reactive/spring/autoconfigure/JimmerReactiveAutoConfigurationTest.java) 通过 Spring 解析表、列和 schema 占位符。策略 Bean 与属性级标量读写分别由 SC02、SC12 验证。
- [x] **SC09b 可选 JSON 依赖**（89 + 72 = 161 行） [JacksonCodecs](../jimmer-reactive-sql/src/main/java/io/github/flynndi/jimmer/reactive/runtime/JacksonCodecs.java) 共用 Quarkus 的 Mapper 适配逻辑。[JSONB 读写](../jimmer-reactive-spring-boot/jimmer-reactive-spring-boot-starter/src/test/java/io/github/flynndi/jimmer/reactive/spring/postgres/PostgresJsonConfigTest.java) 覆盖显式编解码器优先级、两代 Jackson 和延迟探测。独立消费端另验缺少 Databind。
- [x] **SC10a 共享 Provider 装配**（127 + 0 = 127 行） 抽取 [ReactiveStrategyProviders](../jimmer-reactive-sql/src/main/java/io/github/flynndi/jimmer/reactive/di/ReactiveStrategyProviders.java)。复用三种 Provider 的优先级和默认实例化逻辑，Quarkus 保留按数据源和 CDI 限定符查找。
- [x] **SC10b Spring 策略查找**（54 + 53 = 107 行） [Spring Provider](../jimmer-reactive-spring-boot/jimmer-reactive-spring-boot-starter/src/main/java/io/github/flynndi/jimmer/reactive/spring/autoconfigure/JimmerProviderBeans.java) 支持按类型和名称查找。具体类不能直接命中 JDK 代理时核对代理目标。复用 Vert.x 已有主键和逻辑删除值模型。
- [x] **SC10c 代理与生成器校验**（15 + 103 = 118 行） [GeneratorManager](../jimmer-reactive-sql/src/main/java/org/babyfish/jimmer/sql/GeneratorManager.java) 使用 `AopProxyProvider` 校验泛型。[真库测试](../jimmer-reactive-spring-boot/integration-tests-java/src/test/java/io/github/flynndi/jimmer/reactive/spring/postgres/provider/StrategyProviderTest.java) 验证主键实际值、两次代理拦截、逻辑删除值、自定义 Provider 及缺失引用名。
- [x] **SC11a 解析器与事务**（0 + 133 = 133 行） 将 [ResolverNode](../jimmer-reactive-sql/src/testFixtures/java/org/babyfish/jimmer/sql/model/provider/ResolverNode.java) 迁到共享测试模型。[解析器测试](../jimmer-reactive-spring-boot/integration-tests-java/src/test/java/io/github/flynndi/jimmer/reactive/spring/postgres/provider/StrategyProviderTest.java) 用按类和名称解析的策略读取同一 Spring 事务内的新行。
- [x] **SC11b 解析器生命周期**（0 + 64 = 64 行） [作用域测试](../jimmer-reactive-spring-boot/jimmer-reactive-spring-boot-starter/src/test/java/io/github/flynndi/jimmer/reactive/spring/client/ResolverScopeTest.java) 覆盖重叠 ID 的递归保护、取消后不再发 SQL 和回调客户端失效。
- [x] **SC12 过滤器和保存回调**（8 + 103 = 111 行） [扩展点测试](../jimmer-reactive-spring-boot/integration-tests-java/src/test/java/io/github/flynndi/jimmer/reactive/spring/postgres/provider/ExtensionBeansTest.java) 验证重复注册同一标量 Bean、写入和条件参数转换、过滤器、草稿预处理、拦截器和异常翻译的 Spring AOP 调用。
- [x] **SC13a 定制与初始化**（15 + 96 = 111 行） [生命周期测试](../jimmer-reactive-spring-boot/jimmer-reactive-spring-boot-starter/src/test/java/io/github/flynndi/jimmer/reactive/spring/autoconfigure/ClientLifecycleTest.java) 对照父子容器排序、同名覆盖、别名、定制器先于初始化器，以及子容器初始化失败时父容器仍持有连接池。
- [x] **SC13b 工厂与缓存**（14 + 55 = 69 行） [缓存测试](../jimmer-reactive-spring-boot/integration-tests-java/src/test/java/io/github/flynndi/jimmer/reactive/spring/postgres/cache/CacheFactoryTest.java) 验证实际使用注入的缓存，事务内绕过缓存并与 `DatabaseClient` 共享事务。定制器不能把查询改派给单独的从库。事务缓存开关只接入应用已有的操作器。

**SC 验收**　JDK 21、PostgreSQL 17.12 下清理 Vert.x 和 Kotlin 测试输出，强制重跑全仓 `check`，1,026 项通过，零失败、零跳过。starter 104 项。[独立应用](SPRING-BOOT-DESIGN.md#独立消费验证)覆盖缺少 Databind、只有 Jackson 2、只有 Jackson 3 三种运行时类路径。starter 在无数据库环境执行 49 项，另有 55 项需要 PostgreSQL。

## RK · ReactorKSqlClient 与协程

沿用[Kotlin 体验约束](QUARKUS-DESIGN.md#kotlin-调用体验的设计约束)和[按订阅执行的设计](SPRING-BOOT-DESIGN.md#kotlin-客户端与协程)。评审可先看 [ReactorKSqlClient](../jimmer-reactive-spring-boot/jimmer-reactive-spring-boot-starter/src/main/kotlin/io/github/flynndi/jimmer/reactive/spring/ReactorKSqlClient.kt) 和 [ReactorKEntities](../jimmer-reactive-spring-boot/jimmer-reactive-spring-boot-starter/src/main/kotlin/io/github/flynndi/jimmer/reactive/spring/ReactorKEntities.kt)。Java 客户端负责 Spring 事务，Kotlin 模块提供 DSL 与结果转换，starter 负责按订阅执行和按语言装配。共用文件按职责分摊，迁移夹具和提取代码包含原位置的删除。

- [x] **RK01a 版本与模型**（29 + 30 = 59 行） [独立消费端](../jimmer-reactive-spring-boot/integration-tests-kotlin/build.gradle.kts) 使用 Kotlin 2.4.21 编译，沿用 Spring Boot BOM。验证官方 KSP 的 Draft、Fetcher、Input 和 [SQL 类来源](../jimmer-reactive-spring-boot/integration-tests-kotlin/src/test/kotlin/io/github/flynndi/jimmer/reactive/spring/client/KotlinConsumerTest.kt)。通过 `kspTestFixtures` 加载共享 DTO。
- [x] **RK01b 真库隔离**（0 + 111 = 111 行） 提取 [SpringPostgresTestSupport](../jimmer-reactive-spring-boot/jimmer-reactive-spring-boot-starter/src/testFixtures/java/io/github/flynndi/jimmer/reactive/spring/SpringPostgresTestSupport.java)，Java 与 Kotlin 共用随机 schema、连接工厂、事务操作器及清理。Java 模型建表由 [PostgresTestSupport](../jimmer-reactive-spring-boot/jimmer-reactive-spring-boot-starter/src/testFixtures/java/io/github/flynndi/jimmer/reactive/spring/PostgresTestSupport.java) 负责。
- [x] **RK01c 启动夹具**（0 + 100 = 100 行） [上下文创建](../jimmer-reactive-spring-boot/jimmer-reactive-spring-boot-starter/src/testFixtures/java/io/github/flynndi/jimmer/reactive/spring/SpringContextTestSupport.java) 沿用 Spring 自动配置。[Kotlin 测试](../jimmer-reactive-spring-boot/integration-tests-kotlin/src/test/kotlin/io/github/flynndi/jimmer/reactive/spring/postgres/support/PostgresKotlinTestSupport.kt) 仅声明模型和建表语句，Java 测试类路径继续排除 Kotlin SQL。
- [x] **RK02 注入与回调**（78 + 60 = 138 行） [自动配置](../jimmer-reactive-spring-boot/jimmer-reactive-spring-boot-starter/src/main/java/io/github/flynndi/jimmer/reactive/spring/autoconfigure/JimmerReactiveAutoConfiguration.java) 用 Boot Binder 统一语言判断。验证大小写、首尾空格、用户 Bean 优先、定制器与初始化器顺序、两个客户端共用运行时。已有 Java 测试覆盖缺少 Kotlin 模块。
- [x] **RK03 查询 DSL**（49 + 64 = 113 行） [关联子查询](../jimmer-reactive-spring-boot/integration-tests-kotlin/src/test/kotlin/io/github/flynndi/jimmer/reactive/spring/postgres/client/ReactorKQueryTest.kt) 复用 `createKQuery` 和 KSP 属性表达式。重复订阅同一个 `executeQuery`，对照事务中途和回滚后的读取结果、构造次数。
- [x] **RK04 投影与分页**（74 + 50 = 124 行） [查询终结方法](../jimmer-reactive-spring-boot/jimmer-reactive-spring-boot-starter/src/main/kotlin/io/github/flynndi/jimmer/reactive/spring/ReactorKConfigurableRootQuery.kt) 覆盖元组、DTO、可空单列和列表、单行基数、Page、Slice、`union` 和 `unionAll`。
- [x] **RK05a 实体和 Specification**（52 + 28 = 80 行） KClass、Fetcher DSL、按 ID 查询和映射复用 `ReactorEntities`。用 KSP 生成的 `BookSpecification` 和 `KSpecificationArgs` 在内部执行关联子查询。保留 A10 对公开 `where(spec)` 的限制。
- [x] **RK05b 过滤器**（93 + 65 = 158 行） [共享过滤器元数据](../jimmer-reactive-sql-kotlin/src/main/kotlin/io/github/flynndi/jimmer/reactive/kt/runtime/KotlinFilterMetadata.kt) 复用代理目标类与 Jimmer 转换器。覆盖[特殊接口](../jimmer-reactive-spring-boot/integration-tests-kotlin/src/test/kotlin/io/github/flynndi/jimmer/reactive/spring/filter/KotlinFilterMetadataTest.kt)、[代理过滤和按订阅启停](../jimmer-reactive-spring-boot/integration-tests-kotlin/src/test/kotlin/io/github/flynndi/jimmer/reactive/spring/postgres/config/ReactorKConfigurationTest.kt)，Quarkus 保留原 CDI 注册路径。
- [x] **RK06a 保存默认值**（63 + 26 = 89 行） 在 [KotlinSaves](../jimmer-reactive-sql-kotlin/src/main/kotlin/io/github/flynndi/jimmer/reactive/kt/runtime/KotlinSaves.kt) 共用显式模式配置，协程、Mutiny 和 Reactor 入口沿用各自签名。通过关联行数区分普通保存、显式模式快捷方法和显式模式命令。
- [x] **RK06b 单条保存**（58 + 52 = 110 行） [实体和 Input 保存](../jimmer-reactive-spring-boot/integration-tests-kotlin/src/test/kotlin/io/github/flynndi/jimmer/reactive/spring/postgres/client/ReactorKMutationTest.kt) 验证订阅前不配置、每次订阅检查事务、Fetcher 返回列和 `KSimpleSaveResult`。
- [x] **RK07a 批量保存**（65 + 17 = 82 行） 保存一次性 Iterable 快照，每次订阅转换 Input，验证 `KBatchSaveResult` 输入顺序、生成 ID 和重复订阅。
- [x] **RK07b 按 ID 删除**（65 + 21 = 86 行） [删除配置](../jimmer-reactive-sql-kotlin/src/main/kotlin/io/github/flynndi/jimmer/reactive/kt/ReactiveKDeleteCommandDsl.kt) 将属性引用转成 Jimmer 元数据。复用 `ReactiveDeleteCommand`，验证解除关联规则、事务要求、重复 ID 和 `KDeleteResult`。
- [x] **RK08 条件写入与作用域**（25 + 47 = 72 行） 复用 `executeKUpdate`、`executeKDelete` 和 Java 的 `withConnection`。验证重订阅时重建写入条件，回调外派生查询和写操作失效，调用方仍可使用原连接。
- [x] **RK09 可选协程**（0 + 106 = 106 行） 直接使用 [Spring 和 kotlinx 的协程扩展](../jimmer-reactive-spring-boot/integration-tests-kotlin/src/test/kotlin/io/github/flynndi/jimmer/reactive/spring/postgres/transaction/ReactorKCoroutineTest.kt)。验证 `awaitSingleOrNull`、挂起事务提交与异常回滚。分别取消 `executeAndAwait` 和代理调用的 `@Transactional suspend`，确认回滚完成且写入不可见。

**RK 验收**　JDK 21、PostgreSQL 17.12 下强制全仓 `check`，1,048 项通过，零失败、零跳过。Spring Java 104 项，独立 Kotlin 消费端 22 项。另见[独立 Gradle 应用与依赖验证](SPRING-BOOT-DESIGN.md#独立消费验证)。

## SX · 事件、缓存和验收

沿用 Quarkus 的启动顺序和事件时点。校验规则、缓存投递与测试夹具放在共享模块，Spring 只处理订阅上下文、Bean 生命周期、事务和 AOT。以下按评审范围分组，涉及既有文件的移动按新增与删除双计。

- [x] **SX01a 订阅中的事件来源**（70 + 0 = 70 行） [触发器](../jimmer-reactive-sql/src/main/java/io/github/flynndi/jimmer/reactive/impl/ReactiveTriggersImpl.java) 共享 Jimmer 监听器注册表。每次订阅只绑定当前连接管理器，复用 Spring 的事务上下文，核心无 Spring 依赖。
- [x] **SX01b Spring 事件**（82 + 0 = 82 行） [SpringEventDispatcher](../jimmer-reactive-spring-boot/jimmer-reactive-spring-boot-starter/src/main/java/io/github/flynndi/jimmer/reactive/spring/autoconfigure/SpringEventDispatcher.java) 按 `trigger-type` 和监听器泛型注册。保留实体与关联事件类型，复用 Spring 的阶段监听。
- [x] **SX01c 事件时点**（0 + 121 = 121 行） [真库事件测试](../jimmer-reactive-spring-boot/integration-tests-java/src/test/java/io/github/flynndi/jimmer/reactive/spring/postgres/event/MutationEventTest.java) 验证重订阅、监听器异常、提交和回滚后通知、关联事件与外部变更。
- [x] **SX02a 元数据**（138 + 0 = 138 行） 将 [PostgreSQL 目录查询](../jimmer-reactive-sql/src/main/java/io/github/flynndi/jimmer/reactive/runtime/PostgresDatabaseMetadata.java) 从 Vert.x 移到 SQL，沿用一次快照与列顺序，改用 `ReactiveConnection`。
- [x] **SX02b 映射与主表**（170 + 0 = 170 行） 将原校验器的实体枚举、映射名称、主表和主键检查移入 [PostgresDatabaseValidator](../jimmer-reactive-sql/src/main/java/io/github/flynndi/jimmer/reactive/runtime/PostgresDatabaseValidator.java)。移动的行按新增和删除双计。
- [x] **SX02c 列与关联**（145 + 0 = 145 行） 共用空值、中间表、组合外键、目标列和忽略规则。继续汇总为上游 `DatabaseValidationException`。
- [x] **SX02d 两个驱动**（80 + 67 = 147 行） [Vert.x 入口](../jimmer-reactive-vertx/src/main/java/io/github/flynndi/jimmer/reactive/vertx/ReactiveDatabaseValidators.java) 保留 `Future` 和直接异常。复跑原驱动用例，[R2DBC](../jimmer-reactive-r2dbc/src/test/java/io/github/flynndi/jimmer/reactive/r2dbc/postgres/PostgresDatabaseValidationTest.java) 覆盖当前事务的 schema、外键和连接归属。
- [x] **SX03 启动校验**（25 + 116 = 141 行） 复用 Boot 初始化顺序。[单连接池](../jimmer-reactive-spring-boot/integration-tests-java/src/test/java/io/github/flynndi/jimmer/reactive/spring/postgres/config/DatabaseValidationTest.java) 验证 NONE 零借用、WARNING 汇总后初始化缓存、ERROR 释放连接并阻止建表。
- [x] **SX04a 共用缓存夹具**（1 + 127 = 128 行） 把 Vert.x 原有的 [TestCache](../jimmer-reactive-sql/src/testFixtures/java/io/github/flynndi/jimmer/reactive/testing/TestCache.java) 移入 SQL 测试夹具，供两边使用。保留原有版本检查与失效行为。
- [x] **SX04b 查询缓存**（0 + 91 = 91 行） [Spring 缓存测试](../jimmer-reactive-spring-boot/integration-tests-java/src/test/java/io/github/flynndi/jimmer/reactive/spring/postgres/cache/CacheFactoryTest.java) 覆盖租户、派生过滤视图、回填、事务和显式连接绕过缓存、放弃原因。
- [x] **SX05a 失效目标**（83 + 0 = 83 行） 抽取 [TransactionCacheTargets](../jimmer-reactive-sql/src/main/java/io/github/flynndi/jimmer/reactive/cache/TransactionCacheTargets.java)。Quarkus 与 Spring 共用本地失效和外部投递顺序，保留各自的 Bean 解析。
- [x] **SX05b 自动装配**（66 + 12 = 78 行） [自动配置](../jimmer-reactive-spring-boot/jimmer-reactive-spring-boot-starter/src/main/java/io/github/flynndi/jimmer/reactive/spring/autoconfigure/JimmerReactiveAutoConfiguration.java) 复用现有 JSON 策略与 `ReactiveTransactionCacheOperator`。验证应用自管时退让、缺少失效目标时启动失败。
- [x] **SX05c 事务失效**（0 + 146 = 146 行） [真库测试](../jimmer-reactive-spring-boot/integration-tests-java/src/test/java/io/github/flynndi/jimmer/reactive/spring/postgres/cache/TransactionCacheTest.java) 覆盖按键失效、可空日志列、提交可见、回滚不可见、独立消费与失败重试。投递尚未结束时取消手动订阅，对比外层事务前后的 PostgreSQL 事务 ID。
- [x] **SX06 消费与停机**（92 + 72 = 164 行） [ReactorCacheFlusher](../jimmer-reactive-spring-boot/jimmer-reactive-spring-boot-starter/src/main/java/io/github/flynndi/jimmer/reactive/spring/cache/ReactorCacheFlusher.java) 沿用 Quarkus 的批次和完成后调度策略。用 Spring 独立事务验证定时重试、无重入、订阅取消和停机等待。
- [x] **SX07 Java WebFlux**（91 + 59 = 150 行） [Java 应用](../jimmer-reactive-spring-boot/integration-tests-java) 独立运行 APT，真实 HTTP 验证 404、保存、读回、失败回滚、依赖隔离和数据库最终状态。
- [x] **SX08 Kotlin WebFlux**（94 + 0 = 94 行） [Kotlin 应用](../jimmer-reactive-spring-boot/integration-tests-kotlin) 独立运行 KSP，与 Java 应用共用 H2 和 PostgreSQL 的 HTTP 测试夹具。在 `suspend` 方法中验证 Kotlin DSL、序列化和事务。
- [x] **SX09 AOT 与 Native**（72 + 44 = 116 行） [模型提示](../jimmer-reactive-spring-boot/jimmer-reactive-spring-boot-starter/src/main/java/io/github/flynndi/jimmer/reactive/spring/autoconfigure/JimmerRuntimeHints.java) 对齐 Quarkus 的生成类约定。两个示例共用 Netty 反射声明。见[原生验收](SPRING-BOOT-DESIGN.md#原生验收)。
- [x] **SX10 消费端与发布检查**（11 + 0 = 11 行） 将模块和测试接入版本目录与统一构建。[独立应用](SPRING-BOOT-DESIGN.md#webflux-应用与消费验证) 从临时仓库分别消费 Gradle 元数据与 Maven POM，校验 BOM、驱动选择和类来源。

以上 SX 条目保留 PostgreSQL 阶段的历史范围。DA08、DA09 已将[结构校验与事务缓存](SPRING-BOOT-DESIGN.md#事件与启动顺序)接入六种 R2DBC 产品。结构校验按实际连接与方言选择目录查询，自动事务缓存另按连接工厂选择产品并在操作时核实。[TC08](DATABASE-TASKS.md#收敛缓存日志与启动检查) 已移除 MySQL 和 MariaDB 的事务采集要求，运行条件见[缓存与停机](SPRING-BOOT-DESIGN.md#缓存与停机)。

**事务缓存**　[TC03、TC05a](DATABASE-TASKS.md#先验证框架的事务边界) 已通过 PostgreSQL 验收，覆盖业务订阅取消、单连接池复用和共享消费批次。六种数据库启用缓存的自动装配验收结果见 [TC09a](DATABASE-TASKS.md#框架与数据库验收)。

**SX 验收**　JDK 21、PostgreSQL 17.12 下强制重跑全仓 `check`，86 个 Gradle 任务执行，1,067 项测试通过，零失败、零跳过。SQL 398 项，Kotlin SQL 35 项，Vert.x 350 项，R2DBC 36 项，Spring starter 120 项，Spring Kotlin 22 项，WebFlux 两个应用各 1 项，Quarkus 部署与应用合计 104 项。

独立 Gradle 和 Maven 消费者各 2 项通过。GraalVM 25 构建的 Java、Kotlin 程序分别连接独立的 PostgreSQL，5 个 HTTP 请求均符合预期，并通过最终表数据断言。这些独立验证另计。详见[原生程序复验步骤](SPRING-BOOT-DESIGN.md#原生验收)。

## 运行本轮测试

从仓库根目录运行。Spring 的[三个子项目](SPRING-BOOT-DESIGN.md#模块和命名)按数据库划分测试任务。每个数据库套件只加载对应驱动。直接运行示例见 [WebFlux 应用](SPRING-BOOT-DESIGN.md#webflux-应用与消费验证)。

| 验证范围 | 命令 |
| --- | --- |
| Spring 离线测试 | `./gradlew -p jimmer-reactive-spring-boot test` |
| Spring 离线测试、PostgreSQL 和两个 WebFlux 应用 | `./gradlew -p jimmer-reactive-spring-boot test postgresTest` |
| 仅 Kotlin 应用的 PostgreSQL HTTP 测试 | `./gradlew :jimmer-reactive-spring-boot:integration-tests-kotlin:postgresTest --tests '*BookWebFluxTest'` |
| Spring 的 [H2 内存事务](DATABASE-TASKS.md#h2-验收记录)及两个应用的 WebFlux 示例 | `./gradlew -p jimmer-reactive-spring-boot h2Test` |
| Spring 的 [MySQL 事务](DATABASE-TASKS.md#mysql-验收记录) | `./gradlew -p jimmer-reactive-spring-boot mysqlTest` |
| 全仓所有数据库集成测试 | `./gradlew integrationTest` |

`test` 无需数据库服务。Java starter 的默认测试类路径不含数据库驱动。逻辑删除默认值与事务缓存需要 Jackson，缺少 Databind 的启动条件由独立套件验证。该任务还会分别执行 `postgresDriverTest`、`jackson2Test` 和 `jackson3Test`，各自使用独立类路径。见[离线启动验证](SPRING-BOOT-DESIGN.md#现有验证)。

`h2Test` 在本机内存库运行。[Java 入口](../jimmer-reactive-spring-boot/integration-tests-java/src/test/java/io/github/flynndi/jimmer/reactive/spring/h2/BookWebFluxTest.java) 和 [Kotlin 入口](../jimmer-reactive-spring-boot/integration-tests-kotlin/src/test/kotlin/io/github/flynndi/jimmer/reactive/spring/h2/BookWebFluxTest.kt) 继承 [AbstractBookWebFluxTest](../jimmer-reactive-spring-boot/jimmer-reactive-spring-boot-starter/src/testFixtures/java/io/github/flynndi/jimmer/reactive/spring/AbstractBookWebFluxTest.java)，通过随机端口访问示例。测试按应用包筛选生成的实体索引，避免与共享 SQL 夹具的同名表冲突。

`postgresTest` 使用[本机 PostgreSQL 测试库](QUARKUS-TASKS.md#postgresql-真库测试) `localhost:5432/test`，账号需要能创建临时表和测试 schema。[Java 入口](../jimmer-reactive-spring-boot/integration-tests-java/src/test/java/io/github/flynndi/jimmer/reactive/spring/postgres/controller/BookWebFluxTest.java) 与 [Kotlin 入口](../jimmer-reactive-spring-boot/integration-tests-kotlin/src/test/kotlin/io/github/flynndi/jimmer/reactive/spring/postgres/controller/BookWebFluxTest.kt) 继承 [AbstractPostgresWebFluxTest](../jimmer-reactive-spring-boot/jimmer-reactive-spring-boot-starter/src/testFixtures/java/io/github/flynndi/jimmer/reactive/spring/AbstractPostgresWebFluxTest.java)。夹具在随机 schema 中自动加载 [schema.sql](../jimmer-reactive-spring-boot/integration-tests-java/src/main/resources/schema.sql)，复用 H2 的 HTTP 写入断言，再从数据库检查提交与回滚。这一任务还覆盖客户端、配置和事务等非 HTTP 测试。

六库驱动验证分别由 starter 和 Kotlin 应用承担。[DA06 共享用例](../jimmer-reactive-spring-boot/integration-tests-kotlin/src/test/kotlin/io/github/flynndi/jimmer/reactive/spring/support/ReactorKDatabaseTest.kt) 在事务中保存 `BookInput`，按生成的 ID 读回投影，回滚后确认表为空。将上表的 `mysqlTest` 换成 [`mariadbTest`](DATABASE-TASKS.md#mariadb-验收记录)、[`sqlserverTest`](DATABASE-TASKS.md#sql-server-验收记录) 或 [`oracleTest`](DATABASE-TASKS.md#oracle-验收记录) 即可切换数据库。运行 `integrationTest` 前需备齐[各库测试环境](DATABASE-TASKS.md#逐库验收)。

两个 WebFlux 示例共用 [Native 资源](../jimmer-reactive-spring-boot/integration-tests-java/src/native/resources)。`-Pnative -PnativeDatabase=mysql` 选择单个原生驱动，原生构建默认使用 `postgresql`，可用 `-Pnative -PnativeDatabase=h2` 选择 H2。详见[原生验收](SPRING-BOOT-DESIGN.md#原生验收)。

### 示例模块合并后的验收

从空构建目录运行三个子项目的测试。离线测试及独立启动测试 63 项、H2 15 项、PostgreSQL 96 项、MySQL 7 项、MariaDB 4 项，合计 185 项，零失败、零跳过。原有 Kotlin 消费端的 SQL Server 和 Oracle 测试已迁移，本轮未连接这两种数据库。

两个普通 Boot JAR 都通过 HTTP 验证了查询、创建、局部更新与回滚。H2 和 PostgreSQL 的 Spring AOT 代码均编译通过。H2 还在 JVM 上启用 `-Dspring.aot.enabled=true` 运行了相同的 HTTP 验证。本轮没有构建 GraalVM 原生可执行文件。
