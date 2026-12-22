# R2DBC 与 Vert.x 数据库适配任务清单

[核心设计](QUARKUS-DESIGN.md#设计约束--优先复用-jimmer-的类与接口) · [Spring 复用约束](SPRING-BOOT-DESIGN.md#首要约束--最大限度复用已有基础设施) · [每轮设计检查](QUARKUS-TASKS.md#每轮设计检查) · [评审预算](QUARKUS-TASKS.md#如何控制每次-review-的大小) · [响应式测试收敛](TEST-TASKS.md)

2026 年 12 月 13 日调研，代码基线 `c41a547`。PostgreSQL 已有端到端验收记录。MySQL 8.4 的两个驱动已通过查询、显式与自增主键、默认保存、批量写入和框架事务的 [Java 真库验收](#mysql-验收记录)。关联、Kotlin、Native、元数据校验和事务缓存分别记录，具体边界见[交付记录](#交付记录)。MariaDB 11.4 的两条驱动、Spring 原生连接和 Quarkus 双库事务已通过 [Java 真库验收](#mariadb-验收记录)。H2 的 [R2DBC 内存测试](#h2-验收记录) 已通过，SQL Server 2022 的两个驱动和框架事务已通过 [Java 真库验收](#sql-server-验收记录)。Oracle Free 的两条驱动已通过[查询、单行取键和框架回滚验收](#oracle-验收记录)。

[驱动矩阵](#支持范围) · [复用点](#复用边界与现有缺口) · [实施顺序](#实施顺序) · [分库任务](#分库任务) · [逐库验收](#逐库验收) · [TC 事务缓存改造](#框架托管的事务缓存)

**运行测试**　根目录执行 `./gradlew test` 跑离线测试。单库任务为 `postgresTest`、`mysqlTest`、`mariadbTest`、`h2Test`、`sqlserverTest` 和 `oracleTest`。跨库用例单独运行 `postgresMysqlTest` 或 `mysqlMariadbTest`。`./gradlew integrationTest` 汇总上述全部套件。测试不自动启动外部数据库。下文各阶段的数量和类路径记录对应迁移前的历史基线。

**当前进度**　已覆盖 6 种数据库、11 个驱动组合。大结果集的 `stream()` 支持范围单列在[流式查询驱动矩阵](BACKPRESSURE-TASKS.md#bx-验收记录)。[逐库验收](#逐库验收)记录共用测试、各组合的限制和复现命令。早期任务中的 PG 保护描述保留当时的验证范围。结构校验见 [DA08](#校验与事务缓存)，事务缓存的当前条件见 [TC06a–TC08](#收敛缓存日志与启动检查)，显式启用缓存的框架组合见 [TC09](#框架与数据库验收)。

## 支持范围

**只适配 Jimmer 已有专用方言、且对应响应式驱动明确支持的数据库。** 以 [Jimmer 0.12.6 发布源码](https://repo.maven.apache.org/maven2/org/babyfish/jimmer/jimmer-sql/0.12.6/jimmer-sql-0.12.6-sources.jar)和[本项目的方言实现](../jimmer-reactive-sql/src/main/java/org/babyfish/jimmer/sql/dialect)为准，分别核对 R2DBC 和 Vert.x 的驱动目录。沿用已有方言，不为扩充数据库范围新建方言，也不通过兼容协议或 JDBC 桥接增加支持项。

两端共同覆盖 PostgreSQL、MySQL、MariaDB、SQL Server 和 Oracle，R2DBC 另含 H2 内存测试。合计 6 种数据库、11 个组合，其中 PostgreSQL 两个组合沿用现有回归测试。[Quarkus Java 示例](../quarkus-jimmer-reactive/integration-tests-java/src/main/resources/application.yml) 通过 Vert.x JDBC Client 访问 H2，仅供本地演示，不计入原生响应式驱动矩阵。

[根构建](../build.gradle.kts) 统一使用 JDK 21。[项目版本目录](../gradle/libs.versions.toml)锁定 Jimmer 0.12.6、R2DBC SPI 1.0.0.RELEASE、Spring Boot 4.2.0、Vert.x 5.2.3 和 Quarkus 4.0.1。驱动可连接、独立适配器通过、框架事务通过三项分别记录。服务端版本及可用特性以实际测试矩阵为准。

### R2DBC 与 Spring Boot

[R2DBC 驱动目录](https://r2dbc.io/drivers/)与 Jimmer 方言取交集后保留以下 6 项。本项目使用 Spring R2DBC 提供的连接与事务，无需引入 Spring Data。候选版本来自 [Spring Boot BOM](https://repo.maven.apache.org/maven2/org/springframework/boot/spring-boot-dependencies/4.2.0/spring-boot-dependencies-4.2.0.pom)。除 PostgreSQL 基线外，各厂商驱动只在对应的数据库专项中加载。

| 数据库 | R2DBC 驱动与候选版本 | 标记与键值路径 | 目标 |
| --- | --- | --- | --- |
| PostgreSQL | [org.postgresql:r2dbc-postgresql](https://github.com/pgjdbc/r2dbc-postgresql) 1.1.3.RELEASE | `$1`，`RETURNING`，JSONB 和数组保持现状 | 回归 |
| MySQL | [io.asyncer:r2dbc-mysql](https://github.com/asyncer-io/r2dbc-mysql) 1.4.3 | `?`，单行 `returnGeneratedValues` 取最后插入的 ID | 首批读写 |
| MariaDB | [org.mariadb:r2dbc-mariadb](https://github.com/mariadb-corporation/mariadb-connector-r2dbc) 1.4.2 | `?`，独立验证驱动对 10.5 起 `RETURNING` 的使用 | 首批读写 |
| SQL Server | [io.r2dbc:r2dbc-mssql](https://github.com/r2dbc/r2dbc-mssql) 1.0.7.RELEASE | `@P0`，按 `P0` 绑定，`OUTPUT INSERTED` | [查询与单行读写](#sql-server-验收记录) |
| Oracle | [com.oracle.database.r2dbc:oracle-r2dbc](https://github.com/oracle/oracle-r2dbc) 1.3.0 | `:P0`，按 `P0` 绑定，取键必须指定实际 ID 列，空列名列表会返回 ROWID | [查询与单行读写](#oracle-验收记录) |
| H2 | [io.r2dbc:r2dbc-h2](https://github.com/r2dbc/r2dbc-h2) 1.1.0.RELEASE | `$1`，`H2Dialect` 的 `FINAL TABLE` 已通过[内存测试](#h2-验收记录) | 仅内存测试，H2 的文件和网络 I/O 可能阻塞 |

标记约定对照 [Spring 的解析器](https://github.com/spring-projects/spring-framework/blob/main/spring-r2dbc/src/main/java/org/springframework/r2dbc/core/binding/BindMarkersFactoryResolver.java)和本地 Spring Framework 7.1.0 源码。命名方式只是所选驱动的一种可验证用法。

### Vert.x 与 Quarkus

核对 [Vert.x 客户端目录](https://vertx.io/docs/)、[Quarkus 扩展及占位符表](https://quarkus.io/guides/reactive-sql-clients/) 和 [Quarkus 平台 BOM](https://repo.maven.apache.org/maven2/io/quarkus/platform/quarkus-bom/4.0.1/quarkus-bom-4.0.1.pom)。本轮使用 4 个驱动覆盖 5 种 `db-kind`，MySQL 与 MariaDB 共用驱动。表中后缀分别对应 `io.vertx:vertx-<后缀>-client` 和 `io.quarkus:quarkus-reactive-<后缀>-client`。消费应用选择驱动。

| 数据库 / `db-kind` | 后缀 | 标记与键值路径 | 复用的 Jimmer 方言 |
| --- | --- | --- | --- |
| PostgreSQL / `postgresql` | [pg](https://vertx.io/docs/vertx-pg-client/java/) | `$1`，`RETURNING` | `VertxPostgresDialect`，回归 |
| MySQL / `mysql` | [mysql](https://vertx.io/docs/vertx-mysql-client/java/) | `?`，单行 `MySQLClient.LAST_INSERTED_ID` | `MySqlDialect` |
| MariaDB / `mariadb` | [mysql](https://vertx.io/docs/vertx-mysql-client/java/) | `?`，先验证单行 ID 属性，显式配置 `db-kind=mariadb` | `MariaDbDialect`，按版本启用锁语法 |
| SQL Server / `mssql` | [mssql](https://vertx.io/docs/vertx-mssql-client/java/) | `@P1` 起，`OUTPUT INSERTED.id` 位于 `VALUES` 前 | `SqlServerDialect` |
| Oracle / `oracle` | [oracle](https://vertx.io/docs/vertx-oracle-client/java/) | `?`，`OraclePrepareOptions` 指定键列，取 `OracleClient.GENERATED_KEYS` | [`OracleDialect`](#oracle-验收记录) |

Vert.x 文档随版本更新，标记优先交给实际 `Driver`，例如 [5.2.3 的 MSSQL 源码](https://repo.maven.apache.org/maven2/io/vertx/vertx-mssql-client/5.2.3/vertx-mssql-client-5.2.3-sources.jar)。[Oracle R2DBC](https://github.com/oracle/oracle-r2dbc) 使用 Oracle JDBC Reactive Extensions，[Vert.x Oracle 5.2.3](https://repo.maven.apache.org/maven2/io/vertx/vertx-oracle-client/5.2.3/vertx-oracle-client-5.2.3.pom) 也依赖 `ojdbc11`。这项依赖仅限实际选择 Oracle 的应用。Quarkus 组合使用平台选定的 `ojdbc17`，版本见[依赖边界](#oracle-验收记录)。若部署要求运行时完全不含 JDBC 驱动，两端 Oracle 组合都不符合该条件。

## 复用边界与现有缺口

| 责任 | 直接沿用 | 需要改的地方 |
| --- | --- | --- |
| SQL 语义 | [Dialect](../jimmer-reactive-sql/src/main/java/org/babyfish/jimmer/sql/dialect/Dialect.java)、[QueryPlan](../jimmer-reactive-sql/src/main/java/org/babyfish/jimmer/sql/ast/impl/query/QueryPlan.java)、`SqlBuilder`、`BatchSqlBuilder`、`ReaderManager`、[MemoryResultSet](../jimmer-reactive-sql/src/main/java/io/github/flynndi/jimmer/reactive/impl/MemoryResultSet.java) | 在 SQL 生成前确定方言。分页、锁、别名、IN 拆分、冲突语法和返回列由方言决定。新驱动不复制 DSL、Reader 或保存流程 |
| 执行与回填 | [StatementExecution](../jimmer-reactive-sql/src/main/java/io/github/flynndi/jimmer/reactive/impl/StatementExecution.java)、[ReactiveExecutor](../jimmer-reactive-sql/src/main/java/io/github/flynndi/jimmer/reactive/ReactiveExecutor.java)、[ReactiveConnection](../jimmer-reactive-sql/src/main/java/io/github/flynndi/jimmer/reactive/ReactiveConnection.java)、[ParameterMarkers](../jimmer-reactive-sql/src/main/java/io/github/flynndi/jimmer/reactive/runtime/ParameterMarkers.java) | 方言决定 SQL 能否返回行，驱动决定如何取回键。保留连接所有权、取消、日志及异常装饰器。只有现有三种执行方法无法表达驱动生成键时，才补最小默认方法 |
| 两端驱动 | [R2dbcReactiveConnection](../jimmer-reactive-r2dbc/src/main/java/io/github/flynndi/jimmer/reactive/r2dbc/R2dbcReactiveConnection.java)、[R2dbcReactiveExecutor](../jimmer-reactive-r2dbc/src/main/java/io/github/flynndi/jimmer/reactive/r2dbc/R2dbcReactiveExecutor.java)、[VertxReactiveConnection](../jimmer-reactive-vertx/src/main/java/io/github/flynndi/jimmer/reactive/vertx/VertxReactiveConnection.java) | 共用 [DatabaseProduct](../jimmer-reactive-sql/src/main/java/io/github/flynndi/jimmer/reactive/runtime/DatabaseProduct.java) 识别产品和检查内置方言。R2DBC 由 `R2dbcDriver` 配对标记和绑定，Vert.x 优先使用 `Driver`。两端分别隔离 PG 参数、保存点和异常 |
| 框架接入 | [ReactiveSqlClientConfig](../jimmer-reactive-sql/src/main/java/io/github/flynndi/jimmer/reactive/runtime/ReactiveSqlClientConfig.java)、[Spring 装配](../jimmer-reactive-spring-boot/jimmer-reactive-spring-boot-starter/src/main/java/io/github/flynndi/jimmer/reactive/spring/autoconfigure/JimmerMetadataBeans.java)、[Quarkus 装配](../quarkus-jimmer-reactive/runtime/src/main/java/io/github/flynndi/jimmer/reactive/quarkus/runtime/di/JimmerMetadataBeans.java) | 保留显式方言类名优先，其次按现有规则选 Bean，最后按数据源推断。DB02 已分开处理显式 `PostgresDialect` 和推断值，Spring 按工厂推断。Quarkus 使用每个响应式数据源的类型和显式版本。未知来源不能默认为 PG |
| 启动与缓存 | [ReactiveDatabaseValidator](../jimmer-reactive-sql/src/main/java/io/github/flynndi/jimmer/reactive/runtime/ReactiveDatabaseValidator.java)、[ReactiveTransactionCacheOperator](../jimmer-reactive-sql/src/main/java/io/github/flynndi/jimmer/reactive/cache/ReactiveTransactionCacheOperator.java) | 由 SQL 层读取产品目录、校验 Jimmer 映射并生成日志 SQL。框架从选定数据源提供连接与事务，校验产品和方言冲突。普通缓存独立于日志消费 |

两种框架共用同一套 Java / Kotlin 业务接口。保留 `ReactiveJSqlClient`、`ReactiveKSqlClient` 与现有 Reactor、Mutiny 门面。先在现有模块中适配，SQL 核心不引入驱动、Spring 或 Quarkus。驱动依赖由消费应用选择，确需引用厂商类型时沿用 `compileOnly` 和隔离实现，驱动模块与 Spring 测试按数据库隔离运行时类路径。Quarkus 复用同一模块的测试应用模型，通过 [测试依赖](../quarkus-jimmer-reactive/build.gradle.kts) 注册扩展，再由 `@TestProfile` 指定数据源。版本在 [libs.versions.toml](../gradle/libs.versions.toml) 管理，已由对应 BOM 管理的依赖不重复定版。

**第一轮取舍**　独立应用继续通过 Builder 设置 `Dialect`，框架从已经选定的数据源推断。以 MySQL 为例，SQL 计划由 `MySqlDialect` 生成，R2DBC 取驱动返回的键，Vert.x 读取结果属性，两个值最后走同一个实体回填逻辑。驱动识别不得覆写用户的自定义方言。遇到明确冲突的系统内置组合，在首条业务 SQL 之前提示检查方言、驱动与数据源。

## 实施顺序

1. **第一个可评审结果**　DB01–DB04 先锁住现有 PG 结果、配置选择和真库测试入口，随后 DR01–DR04、DV01–DV03 可以并行。RM01 和 VM01 各自在只装 MySQL 驱动的应用中执行一条带参 `Book` 查询。
2. **第一个读写闭环**　DB05–DB07、DW01–DW03 完成后先做 DR05 和 DV04，再做 DW04–DW05、RM02 和 VM02，打通显式 ID 和自增 ID。DS01–DS03、DQ01–DQ03 复用框架事务，RM03、VM03 验证提交和回滚，DQ04 验证异构数据源。此时只标已通过的查询和单行写入。
3. **保存语义与后续数据库**　DW06 起补默认保存、批量、关联和冲突恢复。先验证 MySQL，再接 MariaDB，随后推进 SQL Server 和 Oracle。每接入一个驱动，按[逐库验收](#逐库验收)记录可用功能。H2 内存测试可独立安排。
4. **按组合发布**　完成一项只勾对应任务。独立使用、Spring、Quarkus、Kotlin、Native、校验和事务缓存分别标记。尚未支持的写入模式必须在执行 DML 前拒绝。

每项括号为**实现与配置 + 测试与夹具 = 预计改动行数**，含删除。先对照上游和本库同名类型。单次只 review 一个行为，普通改动控制在 80–140 行，涉及连接或回滚尽量不超过 120 行。超过 180 行先拆 `a/b`。每次交付列出复用点、必要差异、实际 diff 和测试证据。下列预算不包含其他任务，按需重复的验收项按每个组合分别计算。

### DB · 共用入口与安全边界

已完成项按“实现与配置 + 测试与夹具”记录本轮实际增删，未完成项仍为预算。DB05 与 DB06 共用 [PostgresFeatureTest](../jimmer-reactive-sql/src/test/java/io/github/flynndi/jimmer/reactive/PostgresFeatureTest.java)，共用夹具只计一次。DB07 可分两部分 review，先看 SQL 读取的 142 行，再看 Vert.x 数值转换的 20 行。

- [x] **DB01 PG 行为基线**（0 + 45 = 45 行） [R2DBC](../jimmer-reactive-r2dbc/src/test/java/io/github/flynndi/jimmer/reactive/r2dbc/postgres/PostgresOrmTest.java) 与 [Vert.x](../jimmer-reactive-vertx/src/test/java/io/github/flynndi/jimmer/reactive/vertx/postgres/PostgresScalarSaveTest.java) 用同一个 APT 模型 `SysUser` 校验 INSERT 与按 ID 查询的 SQL 和绑定值。保存 `saved` 后影响一行，生成主键 41，按 41 回查得到相同的描述。
- [x] **DB02 方言优先级**（15 + 48 = 63 行） [方言解析](../jimmer-reactive-sql/src/main/java/io/github/flynndi/jimmer/reactive/runtime/ReactiveSqlClientConfig.java) 分开显式标准 PG 类名的驱动适配和缺省推断。保留原四参数调用，五参数重载验证 MySQL 缺省值、用户子类、Bean 覆盖与歧义报错。按驱动接入推断见 DS01 / DQ02。
- [x] **DB03 标记替换**（0 + 24 = 24 行） 复用 `ParameterMarkers.render`，仅扩展[测试](../jimmer-reactive-sql/src/test/java/io/github/flynndi/jimmer/reactive/runtime/ParameterMarkersTest.java)。覆盖 `?`、`$1`、`@P0`、`@P1`、`:P0`、两位序号、引号内问号与 `?::varbinary` 后缀，沿用原 SQL 参数末尾偏移。
- [x] **DB04 真库选择**（32 + 114 = 146 行） [测试套件](../buildSrc/src/main/kotlin/DatabaseTests.kt) 按驱动项目和数据库任务选择测试，复用两个 `PostgresTestSupport` 的连接、临时表或独立 schema 和清理流程。DB 阶段先注册 PG 任务，DR 阶段再为 MySQL 隔离运行时类路径。当前两个驱动模块按[测试包](TEST-TASKS.md#按包组织测试)选择用例。
- [x] **DB05 校验开关**（46 + 72 = 118 行） [校验器](../jimmer-reactive-sql/src/main/java/io/github/flynndi/jimmer/reactive/runtime/PostgresDatabaseValidator.java) 通过 `MetadataStrategy` 和驱动报告的产品名检查方言与实际连接。独立调用在读取系统目录前拒绝不匹配或未知的连接。[Spring 启动测试](../jimmer-reactive-spring-boot/integration-tests-java/src/test/java/io/github/flynndi/jimmer/reactive/spring/postgres/config/DatabaseValidationTest.java) 覆盖 NONE 不借连接、WARNING 明确告警跳过、ERROR 启动失败。
- [x] **DB06 事务缓存开关**（41 + 57 = 98 行） Builder 在定制器运行后检查方言，未启用事务缓存时保留普通缓存行为。[事务缓存](../jimmer-reactive-sql/src/main/java/io/github/flynndi/jimmer/reactive/cache/ReactiveTransactionCacheOperator.java) 在初始化、记录、按键删除与刷新时核对实际连接，避免直接调用绕过检查。Spring 验证不支持的方言在建表及定时任务启动前失败。
- [x] **DB07 值读取**（101 + 61 = 162 行） [MemoryResultSet](../jimmer-reactive-sql/src/main/java/io/github/flynndi/jimmer/reactive/impl/MemoryResultSet.java) 处理 NULL、原生布尔值和数值 0 / 1，拒绝未知数值类型、溢出和整数截断。`ReaderManager` 使用 `toBigIntegerExact`。[Vert.x 驱动测试](../jimmer-reactive-vertx/src/test/java/io/github/flynndi/jimmer/reactive/vertx/postgres/VertxReactiveConnectionTest.java) 区分 `9007199254740993.0100`、NaN 和 SQL NULL，核心不依赖 Vert.x 数值类型。

#### DB 验收记录

自定义连接或包装器使用 PG 校验和事务缓存时，需要实现或转发 [ReactiveConnection.databaseProductName()](../jimmer-reactive-sql/src/main/java/io/github/flynndi/jimmer/reactive/ReactiveConnection.java)。默认返回 `null`，表示无法确认产品。现有两端驱动直接读连接元数据，不额外发 SQL。DB 阶段的非 PG 用例使用显式 MySQL 方言和可控连接。两端 MySQL 驱动的真库结果见 DR 和 DV。

在根目录执行 `./gradlew postgresTest` 前，先准备[本机 PostgreSQL 双库](QUARKUS-TASKS.md#postgresql-真库测试) `test` 和 `inventory`。只验证两个驱动时，以下命令只需 `localhost:5432/test`。

```sh
./gradlew :jimmer-reactive-r2dbc:postgresTest
./gradlew :jimmer-reactive-vertx:postgresTest
```

2026 年 12 月 14 日在 JDK 21 和临时 PostgreSQL 17.12 上验证。SQL、R2DBC、Vert.x、Kotlin 消费模块及 Spring 四个子项目通过 977 项，Quarkus 扩展与 Java / Kotlin 集成测试通过 104 项，合计 1,081 项，零跳过。改动模块通过 Spotless。

[TB 迁移](TEST-TASKS.md#tb-验收记录)后，两个驱动模块的 `test` 只跑离线测试。PostgreSQL 真库回归单独执行 `postgresTest`。以下为 DB 阶段记录。开启 `--build-cache` 后连续执行两次，两端均重新运行，R2DBC 32 项、Vert.x 243 项全部通过，已包含在对应模块总数中。

### DR · R2DBC 独立适配器

本轮按实际增删计数，含移入共享夹具的代码，测试辅助代码只计一次。DR05 依赖的 DW03 随本轮完成。建议按 DR01a、DR01b、DR02、DR03、DR04a、DR04b、DW03、DR05 的顺序评审。

- [x] **DR01 驱动识别**（130 + 74 = 204 行，分两次评审）
  - **a 工厂与显式连接**（78 + 35 = 113 行） [R2dbcDriver](../jimmer-reactive-r2dbc/src/main/java/io/github/flynndi/jimmer/reactive/r2dbc/R2dbcDriver.java) 从工厂元数据识别驱动，无需借连接。显式连接读取产品名。代理隐藏元数据时可传驱动，`withContext` 保留该选择。见[连接管理测试](../jimmer-reactive-r2dbc/src/test/java/io/github/flynndi/jimmer/reactive/r2dbc/R2dbcConnectionManagerTest.java)。
  - **b 方言和 Spring 连接**（52 + 39 = 91 行） [QueryExecution](../jimmer-reactive-sql/src/main/java/io/github/flynndi/jimmer/reactive/impl/QueryExecution.java) 在连接作用域内调用 `validateDialect`。内置方言与驱动冲突时，在首条 SQL 之前失败并归还连接。保留自定义方言。Spring 复用工厂元数据，测试包含真实连接池，事务归属仍由 Spring 决定。
- [x] **DR02 绑定与索引**（41 + 85 = 126 行） [标记与绑定测试](../jimmer-reactive-r2dbc/src/test/java/io/github/flynndi/jimmer/reactive/r2dbc/R2dbcStatementTest.java) 覆盖六种产品。位置参数从 0 起，`@P0` 和 `:P0` 都按 `P0` 绑定。复用 `ParameterMarkers.render` 与现有自定义执行器委托。
- [x] **DR03 PG 类型隔离**（23 + 15 = 38 行） 继续在 `DbNull` 解包前保留类型。只在 PG 分支使用 `Json`、数组和时间类型转换。非 PG 的裸 Java null 在执行前拒绝。复用现有 PG JSON null、字符串、SQL NULL 和数组测试，另测非 PG 批量绑定。
- [x] **DR04 结果与异常隔离**（31 + 190 = 221 行，分两次评审）
  - **a 真库夹具**（21 + 109 = 130 行） 从 PG 测试提取 [R2dbcTestSupport](../jimmer-reactive-r2dbc/src/test/java/io/github/flynndi/jimmer/reactive/r2dbc/R2dbcTestSupport.java)，共用连接开关、Builder 和超时。MySQL 独立解析测试依赖并断言 PG 驱动不可见。
  - **b 行与错误**（10 + 81 = 91 行） 在 `Row` 回调内按序号快照，保留重名列、复制二进制、依次消费多份结果。仅 PG 启用结构化唯一键诊断与保存点。MySQL 事务内验证 SQL 失败后原连接仍可用。
- [x] **DR05 返回生成键**（48 + 63 = 111 行） DW03 后只在已验证的 MySQL 路径调用 [Statement.returnGeneratedValues](https://r2dbc.io/spec/1.0.0.RELEASE/api/io/r2dbc/spi/Statement.html)，传入物理 ID 列。SPI 默认实现可能不处理请求，所有结果只消费一次，要求恰好一个有效键。缺失、重复、NULL 或 Asyncer 无自增值时返回的 0 均报错，绝不重发 INSERT。无符号大数保留原值，实体 ID 转换留在 DW04。

#### 独立 R2DBC 配置

应用提供 `ConnectionFactory`。下例使用已有的 `MySqlDialect` 和 Java APT 模型。PostgreSQL 改用 `new R2dbcPostgresDialect()` 并配对对应的连接工厂。框架装配继续使用自己的连接管理器。

```java
ReactiveJSqlClient client = ReactiveJSqlClient.newBuilder()
        .setDialect(new MySqlDialect())
        .setEntityManager(new EntityManager(SysUser.class))
        .setConnectionManager(R2dbcReactiveConnection.manager(factory))
        .setExecutor(R2dbcReactiveExecutor.INSTANCE)
        .build();

var user = client.findById(SysUserFetcher.$.description(), 41L);
```

工厂代理隐藏元数据时使用 `R2dbcReactiveConnection.manager(factory, R2dbcDriver.MYSQL)`。调用方持有原始连接时可用 `new R2dbcReactiveConnection(connection, R2dbcDriver.MYSQL)`，调用方仍负责事务与关闭。驱动选择决定协议行为。结构校验和事务缓存还会核对实际连接与方言，支持范围见 [DA08](#校验与事务缓存) 和 [TC09](#框架与数据库验收)。

#### DR 验收记录

[R2DBC](../jimmer-reactive-r2dbc/src/test/java/io/github/flynndi/jimmer/reactive/r2dbc/mysql/MySqlConnectionTest.java) 和 [Vert.x](../jimmer-reactive-vertx/src/test/java/io/github/flynndi/jimmer/reactive/vertx/mysql/MySqlConnectionTest.java) 共用 `localhost:3306/test`，本机测试用户名 `test`、密码 `123456`。已有测试库时运行 `./gradlew mysqlTest` 同时验证两个适配器、Quarkus Kotlin 和 [Spring starter](#ds-验收记录)。只测驱动时按模块执行 `:jimmer-reactive-r2dbc:mysqlTest` 和 `:jimmer-reactive-vertx:mysqlTest`。需要临时实例时，在端口空闲的机器上执行以下命令。

启动后可继续运行多库验收，结束时用 `docker stop "$my"` 清理临时实例。

```sh
my=$(docker run -d --rm -p 127.0.0.1:3306:3306 --tmpfs /var/lib/mysql \
  -e MYSQL_ROOT_PASSWORD=123456 -e MYSQL_DATABASE=test -e MYSQL_USER=test -e MYSQL_PASSWORD=123456 \
  mysql:8.4 --performance-schema=OFF)
for i in $(seq 1 65); do
  docker exec -e MYSQL_PWD=123456 "$my" mysql -h127.0.0.1 -utest test -Nse 'select 1' 2>/dev/null && break
  sleep 1
done
./gradlew mysqlTest
```

MySQL 8.4.13 和 Asyncer 1.4.3 实测自增键 41，复用 `SysUserFetcher` 按 ID 回查成功。无自增列的写入报缺键，回查只有一行。独立驱动的普通 `test` 排除真库测试，`postgresTest` 只验证 PG。MariaDB 的原生驱动见 [RA 验收](#mariadb-验收记录)。H2 的内存测试见 [RH 验收](#h2-验收记录)。SQL Server 见 [RS 验收](#sql-server-验收记录)。Oracle 见 [RO 验收](#oracle-验收记录)。

2026 年 12 月 14 日用 JDK 21、PostgreSQL 17.12 和 MySQL 8.4.13 验证。SQL 410 项，Vert.x 352 项，R2DBC 50 项和独立 MySQL 3 项，Kotlin 消费模块 35 项，Spring 148 项，Quarkus 104 项。合计 1,102 项，零失败、零跳过。另跑 PG 专项 275 项，已包含在模块计数内。Spotless 通过，未重跑 Native Image。

### DV · Vert.x 独立适配器

按实际增删统计，含共用代码的移动。实现及配置 317 行，测试及夹具 331 行。建议先看产品识别和标记，再看元组、事务及取键。测试配置单独看 DV01c。

- [x] **DV01 驱动与标记**
  - **a 产品与方言**（113 + 0 = 113 行）把 DR 的产品名解析与内置方言校验提取到 [DatabaseProduct](../jimmer-reactive-sql/src/main/java/io/github/flynndi/jimmer/reactive/runtime/DatabaseProduct.java)。沿用两端现有的 `validateDialect` 入口，保留自定义方言。SQL 模块不依赖驱动。
  - **b 标记与包装连接**（61 + 51 = 112 行）[VertxReactiveConnection](../jimmer-reactive-vertx/src/main/java/io/github/flynndi/jimmer/reactive/vertx/VertxReactiveConnection.java) 优先调用显式 `Driver.appendQueryPlaceholder`。未提供驱动时，借到连接后识别产品，复用 `ParameterMarkers` 处理 PG 的 `$1` 和 SQL Server 的 `@P1`，MySQL、MariaDB、Oracle 保留 `?`。未知产品要求显式配置。见[标记测试](../jimmer-reactive-vertx/src/test/java/io/github/flynndi/jimmer/reactive/vertx/postgresdriver/PostgresParameterMarkersTest.java)。
  - **c 驱动隔离**（49 + 73 = 122 行）两端共用[测试套件](../buildSrc/src/main/kotlin/DatabaseTests.kt)。各数据库用例在 `src/test` 下分包，`mysqlTest` 只加载 MySQL 驱动。离线生成键检查在 `mysqlDriverTest` 中运行。共用 [VertxTestSupport](../jimmer-reactive-vertx/src/test/java/io/github/flynndi/jimmer/reactive/vertx/VertxTestSupport.java) 管理单连接池和超时。
- [x] **DV02 元组与行**（9 + 88 = 97 行）仅 PG 使用 `PostgresParameters`。驱动边界将 `byte[]` 绑定为 `Buffer`，将返回的 `Buffer` 读成字节数组，沿用 `ReactiveResultSet` 和 Jimmer Reader。覆盖 PG 的 `bytea` 和 MySQL 的原生 Buffer、二进制、时间、空值和重名列。MySQL 用例固定在同一连接上建临时表、写入和回查。
- [x] **DV03 事务与错误**（19 + 18 = 37 行）沿用 `SqlConnection.transaction()` 和可选 PG 异常适配。MySQL 事务内不创建 PG 保存点，重复键错误保留原始 `23000`，不据此推断唯一约束。调用方回滚后用同一连接确认写入已撤销。
- [x] **DV04 返回生成键**
  - **a 单行键**（41 + 92 = 133 行）复用 DW03 的 `insertReturningKey`。[MySqlGeneratedKeys](../jimmer-reactive-vertx/src/main/java/io/github/flynndi/jimmer/reactive/vertx/MySqlGeneratedKeys.java) 只接受影响一行、无返回行和后续结果的 INSERT，读取驱动提供的正数 `Long` 属性。缺键、错型或结果不唯一时失败，不用行数推算 ID，也不重发 INSERT。
  - **b 批次对应关系**（25 + 9 = 34 行）按 `RowSet.next()` 顺序消费，结果集数量必须等于输入元组数量，空行集也占一个位置。空批次不发 SQL。[结果测试](../jimmer-reactive-vertx/src/test/java/io/github/flynndi/jimmer/reactive/vertx/mysqldriver/MySqlGeneratedKeysTest.java) 使用 Vert.x 自带的行集和属性类型检查。

#### 独立 Vert.x 配置

应用提供 MySQL 驱动和 `Pool`，沿用现有 Builder。下例的 `pool` 由调用方关闭。已有连接可以通过 `withConnection` 传入，事务仍由调用方控制。

```java
ReactiveJSqlClient client = ReactiveJSqlClient.newBuilder()
        .setDialect(new MySqlDialect())
        .setEntityManager(new EntityManager(SysUser.class))
        .setConnectionManager(VertxReactiveConnection.manager(pool, MySQLDriver.INSTANCE))
        .build();
CompletionStage<SysUser> user = client.findById(SysUserFetcher.$.description(), 41L);
```

#### DV 验收记录

在[同一套本机测试库](#dr-验收记录)上执行 `./gradlew :jimmer-reactive-vertx:mysqlTest`。MySQL 驱动也服务 MariaDB，取键要求元数据明确报告 MySQL 或 MariaDB，见 [VA 验收](#mariadb-验收记录)。SQL Server 的驱动实测见 [VS 验收](#sql-server-验收记录)，Oracle 的两种驱动选择方式和原连接事务见 [VO 验收](#oracle-验收记录)。后续 ORM 写入结果见 DW，Quarkus 接线由 DQ 和 VM 验收。

2026 年 12 月 14 日用 JDK 21、PostgreSQL 17.12 和 MySQL 8.4.13 验证。SQL 410 项、Vert.x 355 项、R2DBC 50 项、Kotlin 消费模块 35 项、Spring 148 项、Quarkus 104 项。另有 MySQL 专项 9 项，其中 Vert.x 4 项真库和 2 项结果集测试，R2DBC 3 项真库。合计 1,111 项通过，零失败、零跳过。PG 专项 276 项均已计入对应模块。Spotless 通过，未重跑 Native Image。

### DW · 两端共用的写入链路

对照上游 `PreHandler`、`Operator`、`SaveReturningFactory`、`ChildTableOperator` 和 `MiddleTableOperator`。两端共用 [InsertPlan](../jimmer-reactive-sql/src/main/java/org/babyfish/jimmer/sql/ast/impl/mutation/InsertPlan.java)、[ScalarSaveSql](../jimmer-reactive-sql/src/main/java/io/github/flynndi/jimmer/reactive/impl/ScalarSaveSql.java) 和 [StatementExecution](../jimmer-reactive-sql/src/main/java/io/github/flynndi/jimmer/reactive/impl/StatementExecution.java)。继续由方言决定 SQL，驱动报告能否取键及按输入顺序返回批次结果，应用或框架持有事务。

本轮相对 `212e956` 共 786 行实现及配置、1,155 行测试及夹具，按增删统计，共用部分只计一次。DW03 已先行交付。建议先看 DW01、DW02、DW04、DW05，再按编号评审其余行为。共用 [MySQL 测试夹具](../jimmer-reactive-vertx/src/test/java/io/github/flynndi/jimmer/reactive/vertx/MySqlTestSupport.java) 和 Gradle 测试发现单独计 2 + 87 = 89 行。

- [x] **DW01 已知 ID**（108 + 20 = 128 行）[InsertColumns](../jimmer-reactive-sql/src/main/java/org/babyfish/jimmer/sql/ast/impl/mutation/InsertColumns.java) 和 `InsertPlan` 共用 Shape、列、变量与偏移。方言支持返回行时沿用 `insertReturning`，普通 INSERT 按上游列顺序渲染。显式 ID 和 `UserIdGenerator` 的结果直接进入参数，待绑定的外键和序列值各有独立位置。
- [x] **DW02 单行计数**（80 + 47 = 127 行）[ScalarSaves](../jimmer-reactive-sql/src/main/java/io/github/flynndi/jimmer/reactive/impl/ScalarSaves.java) 与单行计划共用执行入口。已知 ID 的普通 INSERT 必须影响一行。无返回行的 UPDATE 计数为零时，有版本条件按乐观锁处理，其他情况按原匹配条件核对 ID，区分未命中与值未变化。
- [x] **DW03 驱动生成键契约**（49 + 96 = 145 行） 随 DR05 提前完成。上游 `Operator` 在准备 INSERT 时请求生成键，现有 `select`、`update` 都无法表达要返回的物理列。增加默认 `insertReturningKey`，连接默认拒绝，执行器委托给连接并保留函数式接口。先看 [StatementExecution](../jimmer-reactive-sql/src/main/java/io/github/flynndi/jimmer/reactive/impl/StatementExecution.java) 与核心测试（44 + 74 = 118 行），复用渲染、日志、异常翻译和取消检查。再看 Spring `UnverifiedConnection` 转发（5 + 22 = 27 行），保持严格事务限制。DW01、DW02 和 DW04 接入 ORM 写入。
- [x] **DW04 单行回填**（70 + 46 = 116 行）只有驱动声明 `supportsGeneratedKeys()` 才能安排依赖自增键的写入。传物理列名，复用 `MemoryResultSet` 的精确整数转换和 `GeneratedIds.requireValue`，缺键、小数和溢出均失败。返回行中的 ID 也要匹配已分配的 ID。见[单行测试](../jimmer-reactive-sql/src/test/java/io/github/flynndi/jimmer/reactive/impl/SingleInsertTest.java)。
- [x] **DW05 保存结果**（0 + 49 = 49 行）直接沿用 [SaveResultFetch](../jimmer-reactive-sql/src/main/java/io/github/flynndi/jimmer/reactive/impl/SaveResultFetch.java) 和 `SaveShapeMatcher`。未请求额外投影时不回查。缺失的默认列或显式要求刷新的列在原连接上按 ID 读取。覆盖版本、取消、回查失败和禁止重发 INSERT。
- [x] **DW06 普通更新和删除**（46 + 108 = 154 行）`UpdatePlan` 和 `ReactiveDeleter` 复用 `MutationQuerySupport.renderUpdate`，按方言选择别名和 FROM。MySQL 真库验证带版本条件的更新、逻辑删除及物理删除，SQL Server 的更新和物理删除另见 [MS02](#sql-server-验收记录)。保留现有模型限制和 INSERT SELECT renderer。
- [x] **DW07 默认保存决策**
  - **a 选择冲突目标**（67 + 54 = 121 行）检查方言原生能力、唯一键数量、用户生成的候选 ID、版本和可空键。MySQL 不能指定冲突列，显式 ID 和业务键可能指向不同记录时走锁定查询。空业务键同时要求注解和方言支持 NULLS NOT DISTINCT。PG 真库验证复用同一行，MySQL 验证写前拒绝。
  - **b 并发与事务**（54 + 91 = 145 行）[双连接测试](../jimmer-reactive-vertx/src/test/java/io/github/flynndi/jimmer/reactive/vertx/mysql/MySqlUpsertTest.java) 用两个事务保存相同业务键，验证最终一行、同一个 ID 和更新后的值。已有相同业务键而显式 ID 不同时保留原始唯一键错误。MySQL 原生 UPSERT 更新一行时，驱动计数 2 折算为一个实体。
- [x] **DW08 条件更新**（32 + 75 = 107 行）[ScalarUpsertContext](../jimmer-reactive-sql/src/main/java/io/github/flynndi/jimmer/reactive/impl/ScalarUpsertContext.java) 按上游 `Operator` 为各赋值生成条件，版本最后更新。MySQL 的计数无法证明版本条件成立，实际执行用带版本谓词的 UPDATE。验证 `INSERT_IF_ABSENT` 已存在时拒绝且计数为零，不覆盖未加载字段，版本过期时报乐观锁错误。
- [x] **DW09 批量顺序**
  - **a 能力选择**（57 + 33 = 90 行）[批量保存](../jimmer-reactive-sql/src/main/java/io/github/flynndi/jimmer/reactive/impl/ReactiveBatchEntitySaveCommandImpl.java) 要求方言与连接同时保证有序返回。Vert.x PG 保留按 Shape 分组，R2DBC、序列、版本、监听及不保证顺序的连接共用单行流程。
  - **b 串行执行**（47 + 60 = 107 行）[R2DBC MySQL](../jimmer-reactive-r2dbc/src/test/java/io/github/flynndi/jimmer/reactive/r2dbc/mysql/MySqlBatchSaveTest.java) 混合自增与显式 ID，按输入位置核对 41、101、102。中途失败不执行后续行，空结果、取消和重复 ID 均有保护。
- [x] **DW10 级联写入**（45 + 112 = 157 行）[ChildSaves](../jimmer-reactive-sql/src/main/java/io/github/flynndi/jimmer/reactive/impl/ChildSaves.java) 与单条和批量命令在首条写入前检查所有已知形状、事务和取键能力。父 ID 返回后才绑定子表。MySQL 验证 101 与 501 回填、子项失败、停止后续项和外部回滚。依赖真实父 ID 的子项拦截器只能在父项写入后调用，其异常需要外部事务回滚。
- [x] **DW11 关联变更**
  - **a 转移与保留集**（61 + 44 = 105 行）非 PG 子表按主键逐项计数，分清未找到与真实转移。复用 `QueryRows.read` 读取无符号 ID。批量替换一次应用完整保留集，包含原请求 ID 和新增子项 ID。验证所有权查询后才出现的关联仍被保留。
  - **b 中间表**（19 + 73 = 92 行）按 `isMultiInsertionSupported`、批大小和 `getMaxInListSize()` 除以每对的列数限制单批。复用 `ComparisonPredicates`。MySQL 忽略冲突时若计数不足，再核对完整键对，避免静默忽略其他唯一键冲突。
- [x] **DW12 关联事件**（42 + 55 = 97 行）[关联测试](../jimmer-reactive-vertx/src/test/java/io/github/flynndi/jimmer/reactive/vertx/mysql/MySqlAssociationsTest.java) 核对新增、重复、转移和回滚。MySQL 监听场景按单对写入，只有实际变更才发事件。带历史或筛选条件的中间表及无法由计数确定变更键的集合删除，有监听时在 DML 前拒绝。PG 保留 RETURNING。
- [x] **DW13 冲突诊断**（32 + 109 = 141 行）[SaveErrors](../jimmer-reactive-sql/src/main/java/io/github/flynndi/jimmer/reactive/impl/SaveErrors.java) 根据 `isTransactionAbortedByError` 和连接状态决定是否使用保存点。已中止事务缺少可用保存点或回滚失败时不再查询。清理错误附加到原异常。只有结构化约束信息才交给 `ReactiveEntityInvestigator`，MySQL 的 23000 继续保留驱动错误。
- [x] **DW14 序列**（24 + 92 = 116 行）复用 `TreeNode` 和 `Dialect.getSelectIdFromSequenceSql`，在写入连接取值后绑定原 INSERT 的 ID 列。PG 临时序列验证生成 ID 41，显式 ID 7 不消耗序列。取值失败、行数不对或取消均不再发 INSERT。

#### DW 验收记录

用 `./gradlew mysqlTest` 验证两端，`./gradlew postgresTest` 回归原路径。单独运行驱动的 `test` 时不要求运行数据库。MySQL 的普通 INSERT、UPDATE 和可直接按主键执行的原生 UPSERT 沿用调用方的事务设置。需要先锁定查询、写入后按业务键确认 ID 或发送事务事件时，必须已有事务。全图原子性由调用方的事务保证。SQL 核心不持有数据源，不自行开启事务。

2026 年 12 月 14 日用 JDK 21、PostgreSQL 17.12 和 MySQL 8.4.13 验证。SQL 424 项、Vert.x 364 项、R2DBC 50 项、Kotlin 消费模块 35 项、Spring 148 项、Quarkus 104 项。另有 MySQL 专项 26 项，其中 Vert.x 19 项真库和 2 项受控结果集测试，R2DBC 5 项真库。合计 1,151 项通过，零失败、零跳过。PG 专项 278 项均已计入对应模块。改动涉及的 Spotless 检查通过。MySQL 的 Spring 和 Quarkus 事务接线留到 DS、DQ 和对应数据库验收阶段，本轮未重跑 Native Image。

### DS · Spring Boot 接线

相对 `de2f380` 增删 27 行生产代码、18 行测试构建配置和 222 行测试与夹具。SQL 核心、独立驱动和客户端 API 保持不变。建议先看 DS01 的方言装配，再看 DS03 的测试入口，最后看 DS02 的事务与缓存。共用夹具按首次使用计入。

- [x] **DS01 单连接工厂**（27 + 84 = 111 行）[自动配置](../jimmer-reactive-spring-boot/jimmer-reactive-spring-boot-starter/src/main/java/io/github/flynndi/jimmer/reactive/spring/autoconfigure/JimmerReactiveAutoConfiguration.java) 从 Boot 已选中的 `ConnectionFactory` 读取 `R2dbcDriver`，把识别结果同时交给 [JimmerMetadataBeans](../jimmer-reactive-spring-boot/jimmer-reactive-spring-boot-starter/src/main/java/io/github/flynndi/jimmer/reactive/spring/autoconfigure/JimmerMetadataBeans.java) 和启动连接管理器。复用 `ReactiveSqlClientConfig.resolveDialect` 的五参数重载，显式类名优先于应用 Bean，缺省时才构造驱动对应的方言。[候选选择测试](../jimmer-reactive-spring-boot/jimmer-reactive-spring-boot-starter/src/test/java/io/github/flynndi/jimmer/reactive/spring/autoconfigure/JimmerReactiveAutoConfigurationTest.java) 覆盖主候选、歧义退让、六种产品名和未知产品，推断不借连接。
- [x] **DS02 上下文与启动**（0 + 82 = 82 行）直接沿用 [SpringConnectionManager](../jimmer-reactive-spring-boot/jimmer-reactive-spring-boot-starter/src/main/java/io/github/flynndi/jimmer/reactive/spring/transaction/SpringConnectionManager.java)、`QueryRows`、DB05 和 DB06。复用 PG 用例的 `UserCache`，在单连接池上用同一个查询验证缓存回源、命中和事务内绕过。显式连接读取当前值，回滚后不污染缓存。MySQL 开启事务缓存时在借连接和建日志表前拒绝，校验 `ERROR` 阻止启动，`WARNING` 告警并放行。
- [x] **DS03 无 PG 的消费端**（18 + 56 = 74 行）[MySqlStarterTest](../jimmer-reactive-spring-boot/jimmer-reactive-spring-boot-starter/src/test/java/io/github/flynndi/jimmer/reactive/spring/mysql/MySqlStarterTest.java) 通过独立的 `mysqlTest` 套件复用 Boot 测试上下文。排除 PG 驱动和 Jackson 2/3 Databind，检查直连工厂、`DatabaseClient` 命名参数、`R2dbcTransactionManager` 与 `ReactorJSqlClient`。仅测试运行时引入 Asyncer。

#### DS 验收记录

复用[本机 MySQL 库](#dr-验收记录)。运行 `./gradlew :jimmer-reactive-spring-boot:jimmer-reactive-spring-boot-starter:mysqlTest`，报告见 `jimmer-reactive-spring-boot/jimmer-reactive-spring-boot-starter/build/reports/tests/mysqlTest/index.html`。MySQL 8.4.13 与 Asyncer 1.4.3 的 3 项测试通过。`DatabaseClient` 更新后，事务内 Jimmer 读取 `pending`，回滚后在显式连接上读到 `current`。RM03 另验 Jimmer 写入、声明式事务与另一连接上的回滚结果。

独立 Gradle 消费项目用 `--include-build` 引用本地工程，仅声明 starter 和 `io.asyncer:r2dbc-mysql`。Boot 4.2.0 选中 `MySqlDialect`，`DatabaseClient` 和事务管理器共用直连工厂，`select :v` 返回绑定值。需要连接池时由应用引入 `io.r2dbc:r2dbc-pool`。

**标记解析的边界**　六种标准产品名使用可控工厂通过 Spring 上下文测试。另用代理工厂报告短名 `SQL Server`，独立 `R2dbcDriver` 能识别，Spring R2DBC 7.1.0 只匹配 `Microsoft SQL Server`，短名会触发 `NoBindMarkersFactoryException`。在临时消费应用通过 `META-INF/spring.factories` 注册 `BindMarkersFactoryResolver.BindMarkerFactoryProvider` 后，`DatabaseClient` 创建成功，首个标记为 `@P0`。starter 未注册全局 provider。RS01 再核对真实驱动元数据。MariaDB 的 Spring 真库结果见 [RA01](#mariadb-验收记录)。H2 的 Spring 内存事务见 [RH02](#h2-验收记录)。真实 SQL Server 的工厂报告 `Microsoft SQL Server`，见 [RS02](#sql-server-验收记录)。Oracle 的 Spring 事务回滚见 [RO02](#oracle-验收记录)。

2026 年 12 月 14 日用 JDK 21、PostgreSQL 17.12 和 MySQL 8.4.13 运行 JVM 回归。SQL 424 项、Vert.x 364 项、R2DBC 50 项、Kotlin 消费模块 35 项、Spring 151 项、Quarkus 104 项。另有 MySQL 专项 29 项，包含 Spring 3 项、R2DBC 5 项和 Vert.x 21 项。合计 1,157 项通过，零失败、零跳过。PG 专项 278 项均已计入对应模块。改动涉及的 Spotless 检查通过，独立消费项目另计，本轮未重跑 Native Image。

### DQ · Quarkus 接线

相对 `370bd6e` 增删 104 行生产代码、12 行测试构建配置、387 行测试及夹具。各组按下方顺序评审，共用测试和移动代码只计一次。SQL 核心、Vert.x 适配器、连接借还、事务池和 Java / Kotlin 业务 API 都保持原实现。

- [x] **DQ01 按数据源注册**（34 + 67 = 101 行）[registerClients](../quarkus-jimmer-reactive/deployment/src/main/java/io/github/flynndi/jimmer/reactive/quarkus/deployment/JimmerReactiveProcessor.java) 按 `ReactiveDataSourceBuildItem` 和 `DatabaseKind` 选出 PostgreSQL、MySQL、MariaDB、SQL Server 和 Oracle。沿用同名的 `Pool` 限定符、备用 Bean、客户端启停与池的活动状态。无对应池时仅停用本库，不支持的类型不注册。见 [DataSourceDialectTest](../quarkus-jimmer-reactive/deployment/src/test/java/io/github/flynndi/jimmer/reactive/quarkus/deployment/DataSourceDialectTest.java)。
- [x] **DQ02 方言选择**（46 + 43 = 89 行）[ReactiveSqlClientCreator](../quarkus-jimmer-reactive/runtime/src/main/java/io/github/flynndi/jimmer/reactive/quarkus/runtime/ReactiveSqlClientCreator.java) 接收库名、标准化的 `DatabaseProduct` 和显式版本。[元数据装配](../quarkus-jimmer-reactive/runtime/src/main/java/io/github/flynndi/jimmer/reactive/quarkus/runtime/di/JimmerMetadataBeans.java) 复用 `ReactiveSqlClientConfig.resolveDialect`，按类名、应用 Bean、推断值依次选择。沿用原 `quarkus-jimmer` 的产品别名、MySQL 5 和 MariaDB 锁版本逻辑，不借连接探测。用 `BatchSqlBuilder` 验证显式 MariaDB 10.6 支持 `SKIP LOCKED`，Quarkus 默认版本和无效版本均不能开启。
- [x] **DQ03 事务与启动**
  - **a 校验范围**（0 + 67 = 67 行）[启动校验测试](../quarkus-jimmer-reactive/deployment/src/test/java/io/github/flynndi/jimmer/reactive/quarkus/deployment/DatabaseValidationStartupTest.java) 复用现有全局 `database-validation-mode` 与逐库校验流程。默认 PG 与具名 MySQL 的错误按库汇总，跳过已停用的库。共享 `StartupTestPools` 把任何提前借连接的行为暴露给测试。
  - **b 缓存建表前检查**（24 + 62 = 86 行）[TransactionCacheLifecycle](../quarkus-jimmer-reactive/runtime/src/main/java/io/github/flynndi/jimmer/reactive/quarkus/runtime/cache/TransactionCacheLifecycle.java) 先检查所有启用库的产品、最终方言和清理目标，再逐个初始化和调度。即使为 MySQL 指定 PG 方言，也会在建表前报告本库的 `transaction-cache.enabled` 配置键。见[启动失败测试](../quarkus-jimmer-reactive/deployment/src/test/java/io/github/flynndi/jimmer/reactive/quarkus/deployment/TransactionCacheStartupTest.java)。初始化时仍对实际连接做 PG 检查。
- [x] **DQ04 异构数据源**
  - **a 过滤与缓存**（12 + 97 = 109 行）[MySqlDataSourceTest](../quarkus-jimmer-reactive/integration-tests-java/src/test/java/io/github/flynndi/jimmer/reactive/quarkus/it/postgresmysql/MySqlDataSourceTest.java) 在两库使用相同的 `AuditedEntry` 模型和主键。带参查询分别从各自的会话临时表读取，只有 `warehouse` 的过滤器隐藏第二行。默认库使用事务缓存，MySQL 不加载默认库缓存。MySQL 扩展由 Quarkus BOM 定版。
  - **b 事务与回滚**（0 + 51 = 51 行）复用 [JimmerTransactionalPool](../quarkus-jimmer-reactive/runtime/src/main/java/io/github/flynndi/jimmer/reactive/quarkus/runtime/JimmerTransactionalPool.java) 和 `TransactionTestSupport`。调用 `@Transactional` CDI 方法及订阅均在安全的 duplicated context 中进行。两库各自写入并读到 `pending`，随后分别回滚，直接查表得到 `pg` 和 `mysql`。同一事务内从 PG 切换到 MySQL 时失败，不提供跨库原子提交。

#### DQ 验收记录

准备[默认 PostgreSQL](QUARKUS-TASKS.md#postgresql-真库测试) 和 [MySQL](#dr-验收记录) 的本机 `test` 库。两个库都允许创建会话临时表。以下命令单独运行异构库的 Java 测试，包含 VM03 的事务用例。

```sh
./gradlew :quarkus-jimmer-reactive:integration-tests-java:postgresMysqlTest
```

Quarkus 4.0.1 的测试报告确认同时加载 `reactive-pg-client` 和 `reactive-mysql-client`。报告位于 `quarkus-jimmer-reactive/integration-tests-java/build/reports/tests/postgresMysqlTest/index.html`。[VA02](#mariadb-验收记录) 已验证 MariaDB 与 MySQL 两个具名数据源。SQL Server 具名库的回滚见 [VS02](#sql-server-验收记录)。Oracle 具名数据源的事务读写和回滚见 [VO02](#oracle-验收记录)。[VM03](#mysql-验收记录) 已验证 MySQL 上的框架 SQL 混用与强制事务配置，Kotlin 的 MySQL 验收留给 DA06。

2026 年 12 月 14 日用 JDK 21、PostgreSQL 17.12 和 MySQL 8.4.13 运行 JVM 回归。Quarkus 110 项（deployment 15 项、Java 72 项、Kotlin 23 项），其中 Java 包含 2 项异构库测试。SQL 424 项、Vert.x 364 项、R2DBC 50 项、Kotlin 消费模块 35 项、Spring 151 项。另有 MySQL 专项 29 项。合计 1,163 项通过，零失败、零跳过。PG 专项 278 项均已计入对应模块。改动模块的 Spotless 检查通过，本轮未重跑 Native Image。

## 分库任务

以下 `R` 表示 R2DBC 路线，`V` 表示 Vert.x 路线。每个库都先过独立驱动，再开对应框架入口。共享任务只做一次，第二个驱动直接复用已有 SQL 计划和行为断言。每个新库按 DB04 配置隔离的测试环境，不让本地其他驱动掩盖依赖缺失。

### MySQL · 第一条完整链路

相对 `cde993b` 增删 509 行，含生产代码 3 行、测试构建配置 2 行、测试与模型 504 行。两端共用 JUnit 接口中的断言，驱动负责创建连接和管理测试事务。下列行数含删除，共用代码只计一次。

- [x] **RM01 独立查询**
  - **a 模型与查询**（2 + 74 = 76 行）[Book](../jimmer-reactive-sql/src/testFixtures/java/org/babyfish/jimmer/sql/model/mysql/Book.java) 用单一业务键和自增 ID 覆盖原生 UPSERT。原有通用 Book 是 UUID 与复合业务键，保留原样。共用 [MySqlBookTests](../jimmer-reactive-sql/src/testFixtures/java/io/github/flynndi/jimmer/reactive/testing/MySqlBookTests.java) 对同一组数据按多个参数筛选、降序分页和计数，校验二进制投影与 NULL。使用 `byte @Nullable []` 让 APT 将数组本身标记为可空。
  - **b R2DBC 连接**（0 + 84 = 84 行）[MySqlBookTest](../jimmer-reactive-r2dbc/src/test/java/io/github/flynndi/jimmer/reactive/r2dbc/mysql/MySqlBookTest.java) 复用 Asyncer 和 `R2dbcReactiveExecutor`。挂起真库计数结果的传递，取消分页，确认释放回调等到结果处理结束、没有第二条分页 SQL 且原连接仍能查询。
- [x] **VM01 独立查询**（0 + 77 = 77 行）[Vert.x 入口](../jimmer-reactive-vertx/src/test/java/io/github/flynndi/jimmer/reactive/vertx/mysql/MySqlBookTest.java) 复用 RM01 断言和已有 `Tuple`、`Buffer` 转换。[连接用例](../jimmer-reactive-vertx/src/test/java/io/github/flynndi/jimmer/reactive/vertx/mysql/MySqlConnectionTest.java) 在显式事务里读到未提交值，调用方回滚归还连接，单连接池随后两次独立查询都看不到该行。
- [x] **RM02 自增 ID**（3 + 16 = 19 行）[InsertColumns](../jimmer-reactive-sql/src/main/java/org/babyfish/jimmer/sql/ast/impl/mutation/InsertColumns.java) 放行驱动和 Reader 已支持的 `byte[]` 单列标量。共享用例通过 `INSERT_ONLY` 写入显式 ID 7 和自增 ID 41，同连接核对标量、实体、NULL 和二进制。沿用 DR05 的单列取键和缺失键不重试用例。
- [x] **VM02 自增 ID**（沿用 RM02 与 DV04）通过 `LAST_INSERTED_ID` 核对相同数据。已有[结果属性测试](../jimmer-reactive-vertx/src/test/java/io/github/flynndi/jimmer/reactive/vertx/mysqldriver/MySqlGeneratedKeysTest.java) 覆盖缺失、错类型和多条结果，真库确认无自增列时只执行一次写入。
- [x] **RM03 Spring 事务**（0 + 76 = 76 行）[MySqlStarterTest](../jimmer-reactive-spring-boot/jimmer-reactive-spring-boot-starter/src/test/java/io/github/flynndi/jimmer/reactive/spring/mysql/MySqlStarterTest.java) 在 `TransactionalOperator` 和 `@Transactional` 下分别执行回滚和提交。Jimmer 写入后由 `DatabaseClient` 按新 ID 读到未提交值。关闭连接池，用新连接分别核对 0 行和 1 行。
- [x] **VM03 Quarkus 事务**（0 + 45 = 45 行）[MySqlDataSourceTest](../quarkus-jimmer-reactive/integration-tests-java/src/test/java/io/github/flynndi/jimmer/reactive/quarkus/it/postgresmysql/MySqlDataSourceTest.java) 预先构造同一组 `Uni`，在事务外订阅时拒绝写入，在两个 `@Transactional` 调用中分别回滚和提交。原生 SQL 使用 `TransactionalContextPool`，用 `CONNECTION_ID()` 和未提交值限定更新，再由 Jimmer 回读。
- [x] **MY01 冲突与计数**（0 + 84 = 84 行）拦截实际 UPSERT 的驱动计数。验证[两条唯一键指向不同记录](../jimmer-reactive-r2dbc/src/test/java/io/github/flynndi/jimmer/reactive/r2dbc/mysql/MySqlBatchSaveTest.java)时不会覆盖另一行，[过期版本](../jimmer-reactive-vertx/src/test/java/io/github/flynndi/jimmer/reactive/vertx/mysql/MySqlScalarSaveTest.java) 触发乐观锁异常。另用 [Vert.x 变更行模式](../jimmer-reactive-vertx/src/test/java/io/github/flynndi/jimmer/reactive/vertx/mysql/MySqlAffectedRowsTest.java) 重跑同一套查询与保存。
- [x] **MY02 默认保存**（0 + 48 = 48 行）两端共用 `save(book)` 和 `saveEntitiesCommand(inputs).execute()`。将会话自增步长设为 3，按业务键核对数据库中的真实 ID、重复对象、返回顺序和最终版次。中途显式 ID 与另一行业务键冲突时保留之前的写入，后续行未执行，调用方回滚后表为空。

#### MySQL 验收记录

准备[本机 MySQL 测试库](#dr-验收记录)。Spring 的跨连接用例需要创建、删除随机命名的 InnoDB 表。Quarkus 异构用例还需要[本机 PostgreSQL](QUARKUS-TASKS.md#postgresql-真库测试)。

```sh
./gradlew mysqlTest
./gradlew :quarkus-jimmer-reactive:integration-tests-java:postgresMysqlTest
```

按业务键插入、更新为新值、再次写入相同值时，Asyncer 和 Vert.x 默认配置返回的原始计数依次为 `1、2、1`，Vert.x 开启 `useAffectedRows` 后为 `1、2、0`。单实体保存把更新分支的 2 折算为 1，保留同值更新的 0。三次保存都成功，按业务键回查的主键均为 41。该路径需要调用方提供事务。

2026 年 12 月 14 日以 JDK 21、MySQL 8.4.13 和 PostgreSQL 17.12 验证。`mysqlTest` 共 49 项，R2DBC 12 项、Vert.x 32 项、Spring 5 项。Quarkus 的 3 项异构库用例计入其 Java 集成测试。报告见各模块的 `build/reports/tests/mysqlTest/index.html` 和 [Quarkus 报告路径](#dq-验收记录)。

JVM 回归共 1,184 项通过，零失败、零跳过。包括上述 49 项、SQL 424 项、Vert.x 364 项、R2DBC 50 项、Kotlin 消费模块 35 项、Spring 151 项和 Quarkus 111 项。PG 专项 278 项已计入对应模块。改动模块的 Spotless 检查通过。SQL 发布的 POM 和 Gradle 模块元数据均不含测试模型依赖。本轮未运行 Native Image，MySQL 的 Kotlin 消费端留给 DA06。

### MariaDB · 两条驱动分别验证

相对 `3afe2e7` 增删 410 行，含驱动生产代码 9 行、测试构建配置 54 行、测试与夹具 347 行。复用 `MariaDbDialect`、`DatabaseProduct`、`InsertPlan` 和两端既有的生成键读取。未改 SQL 核心、Spring 和 Quarkus 的生产代码。

- [x] **RA01 原生驱动**
  - **a 测试隔离**（43 + 3 = 46 行）复用[数据库测试套件](../buildSrc/src/main/kotlin/DatabaseTests.kt)，分别注册 `mysqlTest` 和 `mariadbTest`。[版本目录](../gradle/libs.versions.toml)锁定原生驱动。两个 R2DBC 测试模块只在 MariaDB 专项加载该驱动，Vert.x 两项均选用 MySQL 客户端。
  - **b 连接与 Spring**（0 + 94 = 94 行）[原生连接](../jimmer-reactive-r2dbc/src/test/java/io/github/flynndi/jimmer/reactive/r2dbc/mariadb/MariaDbBookTest.java) 验证产品名、`?` 的顺序绑定、带问号的中文参数和 `DATETIME(6)` 的微秒精度。[Spring 启动](../jimmer-reactive-spring-boot/jimmer-reactive-spring-boot-starter/src/test/java/io/github/flynndi/jimmer/reactive/spring/mariadb/MariaDbStarterTest.java) 排除 Asyncer、PG 和 MariaDB JDBC，检查无版本方言，`DatabaseClient` 插入后通过 Jimmer 在同一事务锁定读取会话临时表。
- [x] **RA02 保存**（6 + 59 = 65 行）[R2dbcDriver](../jimmer-reactive-r2dbc/src/main/java/io/github/flynndi/jimmer/reactive/r2dbc/R2dbcDriver.java) 为 MariaDB 启用原有的单列取键与结果校验。[StatementExecution](../jimmer-reactive-sql/src/main/java/io/github/flynndi/jimmer/reactive/impl/StatementExecution.java) 对无返回行的 INSERT 请求 `returnGeneratedValues(ID)`，由 Connector/R2DBC 决定是否附加 `RETURNING`。自带 `RETURNING ID, NAME` 的 SQL 走 `select`，两条路径分别返回 41、42。验证按 ID 更新、同键 UPSERT 回填、批量失败和外部回滚。[受控结果测试](../jimmer-reactive-r2dbc/src/test/java/io/github/flynndi/jimmer/reactive/r2dbc/R2dbcStatementTest.java) 验证缺键、空键和多行返回时只执行一次。
- [x] **VA01 共享驱动**（3 + 69 = 72 行）[VertxReactiveConnection](../jimmer-reactive-vertx/src/main/java/io/github/flynndi/jimmer/reactive/vertx/VertxReactiveConnection.java) 依据连接元数据校验方言。显式传入 `MySQLDriver` 也不能将 MariaDB 连接视作 MySQL。[实测](../jimmer-reactive-vertx/src/test/java/io/github/flynndi/jimmer/reactive/vertx/mariadb/MariaDbBookTest.java) 无参方言拒绝扩展锁选项，传入服务器报告的主次版本后，`NOWAIT`、`WAIT 1` 和 `SKIP LOCKED` 可在事务中执行。这里只验证语法和取数，未模拟锁竞争。
- [x] **VA02 保存与双库事务**（11 + 122 = 133 行）通过 `MySqlGeneratedKeys` 读取 `LAST_INSERTED_ID`。两端共用 [Book 断言](../jimmer-reactive-sql/src/testFixtures/java/io/github/flynndi/jimmer/reactive/testing/MySqlBookTests.java)，用自增步长 3 和乱序输入逐行核对 `INSERT_ONLY` 的主键及默认保存结果。[Quarkus 双库](../quarkus-jimmer-reactive/integration-tests-java/src/test/java/io/github/flynndi/jimmer/reactive/quarkus/it/mysqlmariadb/MariaDbDataSourceTest.java) 显式指定 `catalog` 为 MariaDB、`warehouse` 为 MySQL。相同实体分别使用自增 ID 41 和应用生成的 ID 501。两库各自提交，跨库事务被拒绝后只保留原来两行。

#### MariaDB 验收记录

[测试地址](../jimmer-reactive-sql/src/testFixtures/java/io/github/flynndi/jimmer/reactive/testing/NativeDatabases.java)采用 `mariadb://test:123456@localhost:3307/test`，R2DBC 加 `r2dbc:` 前缀。容器内仍使用 3306，宿主机的 3306 留给同时运行的 [MySQL](#dr-验收记录)。单独测试 MariaDB 只需运行第一条 Gradle 命令，第二条还需要 MySQL。

```sh
./gradlew mariadbTest
./gradlew :quarkus-jimmer-reactive:integration-tests-java:mysqlMariadbTest
```

需要临时库时，先启动容器并等待初始化完成。测试结束后用 `docker stop "$ma"` 清理本次容器。

```sh
ma=$(docker run -d --rm -p 127.0.0.1:3307:3306 --tmpfs /var/lib/mysql \
  -e MARIADB_ROOT_PASSWORD=123456 -e MARIADB_DATABASE=test -e MARIADB_USER=test -e MARIADB_PASSWORD=123456 \
  mariadb:11.4 --performance-schema=OFF)
for i in $(seq 1 60); do
  docker exec "$ma" healthcheck.sh --connect --innodb_initialized && break
  sleep 1
done
```

2026 年 12 月 14 日用 JDK 21、MariaDB 11.4.14、MySQL 8.4.13 和 PostgreSQL 17.12 验证。`mariadbTest` 共 18 项，R2DBC 9 项、Vert.x 8 项、Spring 1 项。Quarkus 的 MariaDB 与 MySQL 双库用例另计入 Java 集成测试。各模块的报告位于 `build/reports/tests/mariadbTest/index.html`，Quarkus Java 双库报告位于该模块的 `build/reports/tests/mysqlMariadbTest/index.html`。当时的 `dependencyInsight` 显示 R2DBC 和 Spring 普通测试不含 MariaDB 驱动，Quarkus 普通测试不含响应式 MySQL 扩展。TI 迁移后的 Quarkus 测试类路径见[复用边界](#复用边界与现有缺口)。

本轮共 1,207 项通过，零失败、零跳过。SQL 424 项、Vert.x 364 项、R2DBC 51 项、Kotlin 消费模块 35 项、Spring 151 项、Quarkus 112 项，另有 MySQL 专项 52 项和 MariaDB 专项 18 项。PG 专项 278 项已计入对应模块。改动模块的 Spotless 检查通过。MariaDB 只在上述服务端版本验证了 Java 路径，未覆盖旧版本、Kotlin 消费端、Native Image、元数据校验和事务缓存。

### H2 · 仅 R2DBC 测试用途

- [x] **RH01 内存查询**（9 + 96 = 105 行） 在 [H2DatabaseTest](../jimmer-reactive-r2dbc/src/test/java/io/github/flynndi/jimmer/reactive/r2dbc/h2/H2DatabaseTest.java) 的独立内存库验证原生 `REGULAR` 模式、`$1::varbinary` 与 `$2`、混合大小写字符串、标量和表投影、多 ID 谓词。最后一条连接关闭后，按原名重连已查不到旧表。
- [x] **RH02 内存写入**（2 + 97 = 99 行） 复用 `H2Dialect.insertReturning` 和 `updateReturning`。独立连接通过两条 `FINAL TABLE` 语句分别取回 identity 41、列默认值和更新后的显式 NULL，校验调用方回滚。[H2StarterTest](../jimmer-reactive-spring-boot/jimmer-reactive-spring-boot-starter/src/test/java/io/github/flynndi/jimmer/reactive/spring/h2/H2StarterTest.java) 另验 Spring 自动选择方言和事务回滚。

#### H2 验收记录

在根目录运行 `./gradlew h2Test`，无需启动外部数据库。单独运行时选择对应模块。

```sh
./gradlew :jimmer-reactive-r2dbc:h2Test
./gradlew :jimmer-reactive-spring-boot:jimmer-reactive-spring-boot-starter:h2Test
```

[NativeDatabases.h2()](../jimmer-reactive-sql/src/testFixtures/java/io/github/flynndi/jimmer/reactive/testing/NativeDatabases.java) 为每个测试分配 `r2dbc:h2:mem:///test_<UUID>` 的独立库名。Spring 用例关闭连接池并保留一条连接，确保建表、框架事务和回滚后检查使用同一个内存库。`ReactorJSqlClient` 保存后，`DatabaseClient` 在同一事务内能读取新行。`TransactionalOperator` 回滚后，独立查询返回零行，最后关闭保留的连接。

普通 `table.id().in(List.of(3L, 1L))` 首次实测触发 `ANY` 优化，驱动无法编码 `TypedList`。只在 [H2Dialect](../jimmer-reactive-sql/src/main/java/org/babyfish/jimmer/sql/dialect/H2Dialect.java) 关闭 `isAnyEqualityOfArraySupported()`，由已有的谓词渲染器生成 `in ($1, $2)`。保留数组列的方言声明，本轮未验证数组列的读写。

2026 年 12 月 14 日用 JDK 21、`io.r2dbc:r2dbc-h2:1.1.0.RELEASE` 验证。独立 R2DBC 使用 H2 2.4.240，4 项通过。Spring 使用 BOM 选定的 H2 2.5.252，1 项通过。报告位于各模块的 `build/reports/tests/h2Test/index.html`。两边的 `h2TestRuntimeClasspath` 均已排除 PostgreSQL 驱动，`runtimeClasspath` 和 `testRuntimeClasspath` 均不含 `r2dbc-h2`。仅验证 Java JVM 内存模式，不覆盖 H2 文件或网络模式，其他数据库仍需独立验收。

本轮 JVM 回归共 1,212 项通过，零失败、零跳过。SQL 424 项、Vert.x 364 项、R2DBC 51 项、Kotlin 消费模块 35 项、Spring 151 项、Quarkus 112 项，另有 MySQL 52 项、MariaDB 18 项和 H2 5 项。PostgreSQL 专项重跑的 278 项已计入对应模块。改动模块的 Spotless 检查通过。

### SQL Server · 先验证 SQL，再接两种标记

- [x] **MS01 查询方言**（71 + 122 = 193 行） 分两步 review。
  - **a 查询计划**（71 + 57 = 128 行） [方言和 AST](../jimmer-reactive-sql/src/main/java/org/babyfish/jimmer/sql/ast/impl/query/AbstractConfigurableTypedQueryImpl.java) 复用已有分页、锁模式和表别名，在当前语句内传递表锁提示。[规划测试](../jimmer-reactive-sql/src/test/java/org/babyfish/jimmer/sql/ast/impl/query/SqlServerQueryPlanTest.java) 覆盖 JOIN、子查询隔离、拒绝不支持的等待策略和 `exists`。
  - **b 实际查询**（0 + 65 = 65 行） [SqlServerQueryTest](../jimmer-reactive-r2dbc/src/test/java/io/github/flynndi/jimmer/reactive/r2dbc/sqlserver/SqlServerQueryTest.java) 使用复合 ID，验证锁定分页、无排序限行、去重和 1,001 个绑定值的 `IN` 拆分。
- [x] **MS02 写入方言**（15 + 92 = 107 行） 复用插入上下文为 ID 和默认列添加 `inserted.` 前缀。[受控驱动](../jimmer-reactive-r2dbc/src/test/java/io/github/flynndi/jimmer/reactive/r2dbc/R2dbcStatementTest.java) 验证零行、单行和多行只执行一次，未调用 `returnGeneratedValues`。真库覆盖别名更新、物理删除和插入触发器失败。
- [x] **RS01 命名绑定**（5 + 77 = 82 行） [DatabaseProduct](../jimmer-reactive-sql/src/main/java/io/github/flynndi/jimmer/reactive/runtime/DatabaseProduct.java) 同时识别工厂名和含版本、发行版的连接产品名。[SqlServerConnectionTest](../jimmer-reactive-r2dbc/src/test/java/io/github/flynndi/jimmer/reactive/r2dbc/sqlserver/SqlServerConnectionTest.java) 验证 `@P0`、重复 Unicode 值、有类型的 NULL、日期与时间。
- [x] **VS01 驱动标记**（5 + 83 = 88 行） [SqlServerDatabaseTest](../jimmer-reactive-vertx/src/test/java/io/github/flynndi/jimmer/reactive/vertx/sqlserver/SqlServerDatabaseTest.java) 通过显式 `MSSQLDriver` 和元数据推断执行相同的查询，校验 `@P1` 到 `@P10`、分页和表投影。
- [x] **RS02 结果消费**（2 + 127 = 129 行） 复用 R2DBC 的顺序消费逻辑。
  - **a 事务断言复用**（0 + 75 = 75 行） [SpringClientTestSupport](../jimmer-reactive-spring-boot/jimmer-reactive-spring-boot-starter/src/test/java/io/github/flynndi/jimmer/reactive/spring/support/SpringClientTestSupport.java) 复用 H2 的回滚断言和 MySQL 的独立表名策略。
  - **b 驱动与框架**（2 + 52 = 54 行） 混合消费 SELECT 行和更新计数，累加多条 DML 的影响行数。[SqlServerStarterTest](../jimmer-reactive-spring-boot/jimmer-reactive-spring-boot-starter/src/test/java/io/github/flynndi/jimmer/reactive/spring/sqlserver/SqlServerStarterTest.java) 在 Spring 事务内取键并由 `DatabaseClient` 回读，回滚后查不到新增行。
- [x] **VS02 结果消费**（8 + 110 = 118 行） Vert.x 校验 `OUTPUT` 返回行、更新、删除和重复删除计数。[SqlServerDataSourceTest](../quarkus-jimmer-reactive/integration-tests-java/src/test/java/io/github/flynndi/jimmer/reactive/quarkus/it/sqlserver/SqlServerDataSourceTest.java) 在同一 Quarkus 事务中用第二条 SQL 读取刚写入的行，触发唯一约束冲突 2627，回滚后表为空。

#### SQL Server 验收记录

2026 年 12 月 14 日，JDK 21、SQL Server 2022 Developer 16.0.4335.5，Linux amd64 镜像在本机 ARM Docker 上模拟运行。单独执行 R2DBC 6 项、Vert.x 2 项、Spring 1 项和 Quarkus 1 项，均通过。本次使用微软中国区仓库 `mcr.azure.cn/mssql/server:2022-latest`。两套驱动分别验证，未验证 SQL Server 默认保存、关联、Kotlin、Native Image、元数据校验及事务缓存。

[NativeDatabases](../jimmer-reactive-sql/src/testFixtures/java/io/github/flynndi/jimmer/reactive/testing/NativeDatabases.java) 指向本机 `sqlserver://sa:TestSql2026x@localhost:1433/test`，R2DBC 使用 `r2dbc:sqlserver://`。仅用于独立测试库，测试会建表和触发器。R2DBC 在事务内建表后回滚，Spring 使用随机表名并清理，Vert.x 和 Quarkus 使用单连接池中的会话临时表。

```sh
./gradlew sqlserverTest
./gradlew :quarkus-jimmer-reactive:integration-tests-java:sqlserverTest
```

第一条运行所有 SQL Server 套件，第二条仅运行 Quarkus Java。报告位于各模块的 `build/reports/tests/sqlserverTest/index.html`。

若需临时库，先阅读[微软容器说明](https://learn.microsoft.com/en-us/sql/linux/install-upgrade/quickstart-install-docker?view=sql-server-ver16)并接受许可，再运行下列命令。镜像可使用微软[中国区仓库](https://github.com/microsoft/containerregistry/blob/main/docs/mcr-endpoints-guidance.md) `mcr.azure.cn`。测试结束后运行 `docker stop "$ms"`，删除本次临时库。

```sh
ms=$(docker run -d --rm --platform linux/amd64 -p 127.0.0.1:1433:1433 \
  -e ACCEPT_EULA=Y -e MSSQL_PID=Developer -e MSSQL_SA_PASSWORD=TestSql2026x \
  mcr.microsoft.com/mssql/server:2022-latest)
for i in $(seq 1 60); do
  docker exec -e SQLCMDPASSWORD=TestSql2026x "$ms" /opt/mssql-tools18/bin/sqlcmd \
    -S localhost -U sa -C -l 2 -b -Q 'create database test' && break
  sleep 2
done
```

**查询语义**　[SqlServerDialect](../jimmer-reactive-sql/src/main/java/org/babyfish/jimmer/sql/dialect/SqlServerDialect.java) 沿用 `OFFSET … FETCH`。无排序的限行和 `exists()` 用 `order by (select null)`，无排序的 `distinct` 分页使用第一个投影列。稳定翻页仍需调用方显式指定能唯一确定顺序的排序条件。`forUpdate` 只给当前语句的主表加提示，位置在别名后、JOIN 和 WHERE 前。单列 `IN` 按 1,000 项拆分，同一条 SQL 的绑定参数总数并未减少。

**写入语义**　复用 `InsertReturningContext.appendReturning("inserted.")`，在插入列和 `VALUES` 之间生成 `OUTPUT`。执行器按返回行回填主键及投影，禁止在同一语句上再请求驱动生成键。SQL Server 的 [OUTPUT 约束](https://learn.microsoft.com/en-us/sql/t-sql/queries/output-clause-transact-sql?view=sql-server-ver16) 限制了启用 INSERT 触发器的目标表。当前实现不生成 `OUTPUT INTO`，真库验证此类表返回错误 334，未插入任何行，也未重试写入。未开启按返回顺序回填批量 ID 的能力。

本轮合跑时 Quarkus 同时加载 `reactive-pg-client`、`reactive-mysql-client` 和 `reactive-mssql-client`。SQL 427 项、Vert.x 364 项、R2DBC 55 项、Kotlin 消费模块 35 项、Spring 151 项、Quarkus 113 项（含 SQL Server 1 项）。另有 MySQL 52 项、MariaDB 18 项、H2 5 项、SQL Server 9 项。去除重复执行的 278 项 PostgreSQL 用例，共 1,229 项通过，零失败、零跳过。Spotless 和 21 组 Gradle 运行时依赖隔离检查通过。清理容器前，`test` 库的用户表及触发器数量均为零。

### Oracle · 两端先核对线程和依赖

相对 `ce78339` 增删 777 行，含生产代码 106 行、构建配置 23 行、测试与夹具 648 行。Spring 和 Quarkus 的生产代码、客户端接口以及 Java / Kotlin 模型均未改动。沿用 `QueryPlan`、`SequenceIdGenerator`、`StatementExecution.generatedId` 和框架事务。新增的生产类型 [OracleGeneratedKeys](../jimmer-reactive-vertx/src/main/java/io/github/flynndi/jimmer/reactive/vertx/OracleGeneratedKeys.java) 隔离 Vert.x 的可选 Oracle API。

- [x] **RO01 消费端验证**（3 + 130 = 133 行）
  - **a 参数与类型**（3 + 54 = 57 行）[OracleConnectionTest](../jimmer-reactive-r2dbc/src/test/java/io/github/flynndi/jimmer/reactive/r2dbc/oracle/OracleConnectionTest.java) 复用 `R2dbcDriver`，以 `:P0` 渲染、`P0` 绑定。覆盖精确小数、中文、空字符串转 NULL、有类型的 NULL 和微秒时间。
  - **b 首次订阅与取消**（0 + 76 = 76 行）[OracleSubscriptionTest](../jimmer-reactive-r2dbc/src/test/java/io/github/flynndi/jimmer/reactive/r2dbc/oracle/OracleSubscriptionTest.java) 在驱动回调尚未完成时确认订阅线程能继续执行，取消后等首条 SQL 完成再归还连接。
- [x] **VO01 消费端验证**（7 + 67 = 74 行）[OracleDatabaseTest](../jimmer-reactive-vertx/src/test/java/io/github/flynndi/jimmer/reactive/vertx/oracle/OracleDatabaseTest.java) 对照显式驱动和连接元数据，验证匿名参数 `?`、NUMBER 和查询回调所在的事件循环。驱动调度见[验收记录](#oracle-验收记录)。
- [x] **OR01 SQL 方言**（11 + 108 = 119 行）沿用 [OracleDialect](../jimmer-reactive-sql/src/main/java/org/babyfish/jimmer/sql/dialect/OracleDialect.java) 的 `rownum` 分页、序列和 1,000 项 IN 列表上限。只为结果列校验增加物理列名处理。[关联测试](../jimmer-reactive-sql/src/test/java/io/github/flynndi/jimmer/reactive/OracleAssociationTest.java) 验证 `isMultiInsertionSupported()` 为 false 时复用原有串行写入，第二条失败即停止，连接只归还一次。
- [x] **RO02 返回键**（31 + 120 = 151 行）
  - **a 驱动取键**（29 + 79 = 108 行）[R2dbcReactiveConnection](../jimmer-reactive-r2dbc/src/main/java/io/github/flynndi/jimmer/reactive/r2dbc/R2dbcReactiveConnection.java) 通过 `returnGeneratedValues(column)` 请求 ID，读取时校验列名和类型。覆盖缺键、错列、多列和 ROWID，失败不重发 INSERT。
  - **b Spring 回滚**（2 + 41 = 43 行）[OracleStarterTest](../jimmer-reactive-spring-boot/jimmer-reactive-spring-boot-starter/src/test/java/io/github/flynndi/jimmer/reactive/spring/oracle/OracleStarterTest.java) 复用 `SpringClientTestSupport`，在同一事务里通过 `DatabaseClient` 用生成的主键回读业务字段，回滚后确认表为空。
- [x] **VO02 返回键**（77 + 223 = 300 行）
  - **a 驱动取键**（66 + 62 = 128 行）[OracleGeneratedKeys](../jimmer-reactive-vertx/src/main/java/io/github/flynndi/jimmer/reactive/vertx/OracleGeneratedKeys.java) 使用 `OraclePrepareOptions.setAutoGeneratedKeysIndexes` 指定列名，从 `OracleClient.GENERATED_KEYS` 读取单行数字键。缺键、错列和多列按失败处理。
  - **b 外部事务**（0 + 66 = 66 行）同一连接写入带双引号的混合大小写主键和序列主键，按 ID 回查、分页、回滚，确认表为空。
  - **c Quarkus 回滚**（11 + 95 = 106 行）[OracleDataSourceTest](../quarkus-jimmer-reactive/integration-tests-java/src/test/java/io/github/flynndi/jimmer/reactive/quarkus/it/oracle/OracleDataSourceTest.java) 复用具名数据源和框架事务，在 `TransactionalContextPool` 中读取未提交的行，业务异常触发回滚。

#### Oracle 验收记录

2026 年 12 月 14 日，JDK 21、Oracle Database Free 23.26.4.0.0（Linux arm64）。Oracle 专项共 16 项通过，零失败、零跳过。7 项使用真库，含 R2DBC 3 项、Vert.x 2 项、Spring 1 项和 Quarkus 1 项。另有 SQL 6 项、R2DBC 1 项和 Vert.x 2 项使用 SQL 计划或受控连接。Spotless 检查通过。完成测试后检查 `DBA_OBJECTS`，`TEST` 用户下无残留对象。本轮仅执行 Oracle 相关用例。

**主键**　两端显式请求物理 ID 列，避免收到驱动默认返回的 `ROWID`。SQL 中的列名保留引号，核对结果元数据时将无引号列名转为大写，带引号列名保留大小写。两端均写入并回查自增主键 `9007199254740993`，通过既有的精确整数转换保留超过 2^53 的值。序列通过 `select …nextval from dual` 取值，再以显式键插入。R2DBC 真库查询的 1,001 个 ID 分落在两组 IN 列表中，首尾两个 ID 均命中。受控测试验证关联单条执行，真库关联、默认 UPSERT、批量、Kotlin、Native Image、元数据校验和事务缓存仍待 DA 验收。

[NativeDatabases](../jimmer-reactive-sql/src/testFixtures/java/io/github/flynndi/jimmer/reactive/testing/NativeDatabases.java) 使用 `localhost:1521/FREEPDB1`，应用用户为 `test`。Oracle 的 DDL 会隐式提交。用例在业务事务外创建随机命名的表和序列，结束时显式清理。仅在独立测试库运行。

```sh
./gradlew oracleTest
./gradlew :quarkus-jimmer-reactive:integration-tests-java:oracleTest
```

第一条运行所有 Oracle 套件，第二条仅运行 Quarkus Java。报告位于各模块的 `build/reports/tests/oracleTest/index.html`。

需要本机临时库时，先阅读并接受 [Oracle Free Use 条款](https://www.oracle.com/downloads/licenses/oracle-free-license.html)，按 [Oracle Database Free 说明](https://www.oracle.com/database/free/get-started/)启动容器。确认日志出现 `DATABASE IS READY TO USE` 后创建测试用户。验收结束运行 `docker stop "$ora"`，容器自动删除。

```sh
ora=$(docker run -d --rm -p 127.0.0.1:1521:1521 \
  -e ORACLE_PWD="TmpOra$(openssl rand -hex 9)" container-registry.oracle.com/database/free:latest-lite)
docker logs -f "$ora"
```

退出日志跟踪后，在同一终端中执行以下命令。此版 Lite 镜像未预建 `USERS` 表空间。下面在新容器中创建独立表空间，避免将测试表写入 `SYSTEM`。

```sh
docker exec -i "$ora" sqlplus -s / as sysdba <<'SQL'
whenever sqlerror exit failure
alter session set container=FREEPDB1;
create tablespace jr_test datafile '/opt/oracle/oradata/FREE/FREEPDB1/jr_test01.dbf' size 128M;
create user test identified by "TestOracle26" default tablespace jr_test quota 128M on jr_test;
grant create session, create table, create sequence to test;
exit
SQL
```

**依赖边界**　独立 R2DBC 使用 `ojdbc11:23.6.0.24.10`，Spring Boot 的 BOM 选择 `ojdbc11:23.26.4.0.0`，独立 Vert.x 使用 `ojdbc11:23.4.0.24.05`。Quarkus 4.0.1 的 `quarkus-reactive-oracle-client` 经 `quarkus-jdbc-oracle` 带入 `ojdbc17:23.26.3.0.0`，测试依赖排除 Vert.x 传递的 `ojdbc11`，避免类重复。24 组 Gradle 运行时类路径检查通过，普通运行、普通测试和其他数据库专项均未带入 Oracle 驱动。

**线程与连接**　[Oracle R2DBC 1.3.0](https://repo.maven.apache.org/maven2/com/oracle/database/r2dbc/oracle-r2dbc/1.3.0/oracle-r2dbc-1.3.0-sources.jar) 通过 Oracle JDBC Reactive Extensions 建连、执行。测试通过 `oracle.r2dbc.executor` 分别暂停建连和首条查询的异步回调，在 Reactor 单线程提交操作和取消。取消外层 future 后，已发送的查询仍可完成，连接在查询结束后才关闭。该断言不代表服务端取消 SQL。

[Vert.x Oracle 5.2.3](https://repo.maven.apache.org/maven2/io/vertx/vertx-oracle-client/5.2.3/vertx-oracle-client-5.2.3-sources.jar) 的 `OracleConnectionFactory` 将连接和元数据读取交给工作线程。执行预编译语句时，驱动在工作线程准备语句、调用 `executeAsyncOracle`、解码并关闭语句。取键前同步调用的 `supportsGetGeneratedKeys()` 在上述 Vert.x 组合中只读取本地能力。验收覆盖本次标量读写路径，未验证 LOB、数组或其他驱动版本。

## 逐库验收

2026 年 12 月 14 日。每个组合单独运行同一组行为测试，框架使用各自的连接与事务。[R2DBC 套件](../jimmer-reactive-r2dbc/src/test/java/io/github/flynndi/jimmer/reactive/r2dbc/R2dbcContractTestSupport.java)与 [Vert.x 套件](../jimmer-reactive-vertx/src/test/java/io/github/flynndi/jimmer/reactive/vertx/VertxContractTestSupport.java)只处理驱动差异。勾选表示目标组合的行为和限制已记录，具体结果见[交付记录](#交付记录)。

### 查询、写入和框架

以 [DatabaseItem](../jimmer-reactive-sql/src/testFixtures/java/org/babyfish/jimmer/sql/model/DatabaseItem.java) 的 APT 生成物为共同输入，复用 [DatabaseTests](../jimmer-reactive-sql/src/testFixtures/java/io/github/flynndi/jimmer/reactive/testing/DatabaseTests.java) 和随机命名的 [DatabaseTables](../jimmer-reactive-sql/src/testFixtures/java/io/github/flynndi/jimmer/reactive/testing/DatabaseTables.java)。以下每一项都可以用对应的测试方法单独 review。

- [x] **DA01 类型与读取**　`readsTheSameAptProjectionAndAssociationAcrossDrivers` 验证中文与问号、布尔、长整型上下界、超过 double 精度的十进制数、微秒时间、二进制和 NULL。用 `findById`、父级 Fetcher 和分页核对投影、总数与关联。JSONB 和数组仅计入既有 PG 回归。其他产品的 JSON、数组和所有产品的流式 LOB 未验收，二进制列不计为 LOB。驱动适配器不提供通用的字符串兜底转换。
- [x] **DA02 写入语义**　`commitsUpsertsAndRollsBackAnUpdateAndDelete` 覆盖显式 ID 默认保存、改值与同值更新、删除与空结果。`failedBatchDoesNotPersistTheSuccessfulPrefixAfterRollback` 验证成功批次的行数、实体顺序、唯一键冲突和外部回滚。自增或序列回填另见各库专项，未将显式 ID 批量结果外推到批量生成键。
- [x] **DA03 事务生命周期**　同一连接先写后读，由调用方提交或回滚。`cancellationDrainsTheCountWithoutStartingThePageQuery` 在真实 count 返回后暂停交付，取消时检查未提前归还、未发送第二条 SQL、最终仅归还一次并可继续查询。服务端中断 SQL 未测。
- [x] **DA04 异常恢复**　`distinguishesUniqueNotNullAndOrdinaryFailuresAndRecovers` 分别触发唯一键、非空和未知列错误。PG 用保存点恢复，只识别有结构化信息的唯一键异常。其余组合保留原驱动错误，验证这些语句失败后本次事务仍可查询并整体回滚。未承诺任意错误都能继续。
- [x] **DA05 关联与事件**　`cascadesChildrenAndLinksAndReportsDeletedIdsInOrder` 核对子表、中间表、删除顺序与回滚后的真实行。`firesOnlyIdentifiableLinkEventsBeforeRollback` 验证 PG、MySQL、MariaDB 指定两端 ID 的事件，对无法确认目标的操作验证拒绝。SQL Server、Oracle、H2 在要求生成该关联事件时拒绝。监听器在事务内收到事件，回滚不重复发送。`evictsAnObjectOnlyAfterTheCallerCommits` 由调用方提交后显式清理普通缓存。跨实例失效另测 DA09。
- [x] **DA06 框架与 Kotlin**　Spring 使用既有 Java 事务测试和 [ReactorKDatabaseTest](../jimmer-reactive-spring-boot/integration-tests-kotlin/src/test/kotlin/io/github/flynndi/jimmer/reactive/spring/support/ReactorKDatabaseTest.kt)。Quarkus 使用 Java 数据源用例、已有 PG 回归和 [KotlinDatabaseTest](../quarkus-jimmer-reactive/integration-tests-kotlin/src/test/kotlin/io/github/flynndi/jimmer/reactive/quarkus/it/support/KotlinDatabaseTest.kt)。复用 APT、KSP、Reactor 和 Mutiny API，在框架事务中保存、查询并验证回滚。每库仅替换连接参数、表结构及驱动。
- [x] **DA07 依赖与 Native**　[checkDatabaseDependencies](../buildSrc/src/main/kotlin/CheckDatabaseDependencies.kt) 复用发布清单与驱动注册，检查 7 个库的 POM、Gradle 变体、运行时依赖和各套件类路径。校验 `jimmer-sql-kotlin` 对同步 `jimmer-sql` 的排除，测试夹具不发版。Oracle 驱动自带的 JDBC 异步扩展仅允许出现在 Oracle 专项，详见 [Oracle 记录](#oracle-验收记录)。[VertxReactiveConnection](../jimmer-reactive-vertx/src/main/java/io/github/flynndi/jimmer/reactive/vertx/VertxReactiveConnection.java) 在调用厂商类前检查可选驱动，避免只有 MySQL 的原生应用链接 PG 异常或 Oracle 取键代码。构建和原生进程结果按组合记录。

### 校验与事务缓存

- [x] **DA08 元数据校验**　[ReactiveDatabaseValidator](../jimmer-reactive-sql/src/main/java/io/github/flynndi/jimmer/reactive/runtime/ReactiveDatabaseValidator.java) 共用实体表、中间表、可空性、主键与外键的比较逻辑。原 `PostgresDatabaseValidator` 委托该实现。PG 继续一次读取目录快照，其余组合由 [CatalogQuery](../jimmer-reactive-sql/src/main/java/io/github/flynndi/jimmer/reactive/runtime/CatalogQuery.java) 在同一连接上顺序查询，再按物理 schema 和表名匹配外键。映射名通过参数传入，SQL Server 拒绝跨库限定名。各库验证默认、显式和不存在的 schema，先查缺失的三条外键，再实际添加并复验。引号、转义和含点标识符另有 [受控测试](../jimmer-reactive-sql/src/test/java/io/github/flynndi/jimmer/reactive/runtime/CatalogQueryTest.java)。

上游 `DatabaseValidators` 用 JDBC `DatabaseMetaData` 读取实际表结构。R2DBC 和 Vert.x 的连接元数据接口没有相应的表、列、主键和外键查询。这里把数据库特有的 SQL 限定在系统目录读取层，映射比对仍共用 Jimmer 的实体元数据和校验规则。目录查询只在结构校验时执行，与事务缓存的读写无关。

> **DA09 历史记录（`6d91031`）**　下列事务 ID 校验与观测权限仅用于说明当时的实现和验收结果。当前版本使用[框架托管的事务缓存](#框架托管的事务缓存)，部署时无需开启事务采集。

- [x] **DA09 事务缓存**　继续使用 [ReactiveTransactionCacheOperator](../jimmer-reactive-sql/src/main/java/io/github/flynndi/jimmer/reactive/cache/ReactiveTransactionCacheOperator.java) 和框架持有的连接。独立应用使用新增的 `DatabaseProduct` 构造参数，旧构造器保留 PG 默认值。框架根据数据源选择产品，开关默认关闭。
  - [x] **DA09a 建表**　复用 `Dialect.transCacheOperatorTableDDL` 的方言分工，增加接收已校验表名的重载。保留数据源分区、整库标记、精确键和原因。在独立启动事务中初始化，避免 MySQL、MariaDB、Oracle、H2 的 DDL 隐式提交业务。PG 使用事务级 advisory lock，SQL Server 使用 `sp_getapplock`。覆盖重复启动、显式 schema 和双连接初始化。
  - [x] **DA09b 通用 SQL**　[TransactionCacheLog](../jimmer-reactive-sql/src/main/java/io/github/flynndi/jimmer/reactive/cache/TransactionCacheLog.java) 复用 `Dialect.paginate`、`getMaxInListSize`、驱动标记和原有取键路径。分区、批量和空结果由同一测试覆盖。按键写入无需绑定无类型的 NULL。
  - [x] **DA09c 事务身份**　先落保守标记，再执行命令。精确键写入、替换标记与消费确认在各自的 SQL 内校验事务身份。取消、编码失败或其他事务接手连接时保留原标记。验证过期回调不能在新事务中插入键、删除标记或确认旧批次。
  - [x] **DA09d 并发领取**　按 ID 排序并限量。日志查询直接通过响应式连接执行，`Dialect.renderForUpdate` 需要 ORM 的 `AbstractSqlBuilder` 且不能统一表达 SQL Server 表提示和 Oracle 外层锁。需要时使用下表的锁语法。失效完成后才按来源、ID 和事务身份确认。消费失败需回滚，重试可能重复投递，失效操作应幂等。
  - [x] **DA09e 框架接线**　SQL 核心核对产品、方言和物理连接。Spring 和 Quarkus 在对应配置项报告错误。Quarkus 先检查所有启用的数据源再建表。PG 既有回归外，增加 Spring MySQL 和 Quarkus 具名 MySQL 的回滚、提交和显式刷新用例。
  - [x] **DA09f 真库验收**　`cacheLogFollowsTheBusinessInsertAcrossRollbackAndCommit` 同时检查业务行和失效日志。[CacheLogTests](../jimmer-reactive-sql/src/testFixtures/java/io/github/flynndi/jimmer/reactive/testing/CacheLogTests.java) 用两个独立连接验证并发领取、回滚、失败重试、重复投递、取消和日志清空。R2DBC 另用可用的 JSON 编解码器验证精确键去重和原因。Vert.x 共用套件验证整库标记。

| 产品 | DA09 使用的事务标识 | DA09 领取方式与条件 |
| --- | --- | --- |
| PostgreSQL | `pg_current_xact_id()` | `FOR UPDATE SKIP LOCKED` |
| MySQL / MariaDB | 当前活动事务的 `THREAD_ID` 与 `EVENT_ID` | InnoDB 与 `SKIP LOCKED`。要求启用事务观测，版本及权限见下文 |
| SQL Server | `CURRENT_TRANSACTION_ID()` | `UPDLOCK, READPAST, READCOMMITTEDLOCK`。按本轮默认隔离级别验证 |
| Oracle Free | `DBMS_TRANSACTION.LOCAL_TRANSACTION_ID` | 首次使用申请事务 ID，子查询分页，外层按来源和 ID 锁行。键 JSON 限 4,000 字节，自动收集超长时保留整库标记，显式传入超长键报错 |
| H2 | `TRANSACTION_ID()` | 插入后通过 `FINAL TABLE` 取键和事务 ID，仅限内存测试 |

DA09 验收时，MySQL 8.4 和 MariaDB 11.4 的连接用户需可读 `performance_schema.threads` 和 `performance_schema.events_transactions_current`，并开启 `transaction` 采集及 `events_transactions_current` 消费。当时的 MariaDB 测试镜像默认关闭事务采集，验收时手动开启。无法取得活动事务标识时拒绝初始化，库不会修改服务器设置。普通读写和元数据校验无此要求。旧版数据库、其他隔离级别及跨版本 DDL 升级未测。

### 交付记录

**如何读表**　每行按实际驱动执行，共用套件数只计 `*ContractTest`。每个组合的 14 项包括 DA01–DA05、DA08 和 DA09。R2DBC 另有 1 项精确键与原因测试。表中“框架”包含 Java APT 与 Kotlin KSP 的事务内读写和回滚。Native 仅使用 Java 单驱动消费端，不外推到 Kotlin Native 或全套 ORM 功能。

| 数据库 | 驱动 | 共用套件 | 校验 / 事务缓存 | 框架 JVM | AOT 或构建期增强 | Native 构建 / 进程 | 分库测试 |
| --- | --- | ---: | --- | --- | --- | --- | --- |
| PostgreSQL 17.12 | `org.postgresql:r2dbc-postgresql:1.1.3.RELEASE` | 15 | 通过 / 通过 | Spring 通过 | 通过 | 通过 / 通过 | [`postgresTest`](#db-验收记录) |
| PostgreSQL 17.12 | `io.vertx:vertx-pg-client:5.2.3` | 14 | 通过 / 通过 | Quarkus 通过 | 通过 | 通过 / 通过 | [`postgresTest`](#db-验收记录) |
| MySQL 8.4.13 | `io.asyncer:r2dbc-mysql:1.4.3` | 15 | 通过 / 通过 | Spring 通过 | 通过 | 通过 / 通过 | [`mysqlTest`](#mysql-验收记录) |
| MySQL 8.4.13 | `io.vertx:vertx-mysql-client:5.2.3` | 14 | 通过 / 通过 | Quarkus 通过 | 通过 | 通过 / 通过 | [`mysqlTest`](#mysql-验收记录) |
| MariaDB 11.4.14 | `org.mariadb:r2dbc-mariadb:1.4.2` | 15 | 通过 / 通过 | Spring 通过 | 通过 | 通过 / 通过 | [`mariadbTest`](#mariadb-验收记录) |
| MariaDB 11.4.14 | `io.vertx:vertx-mysql-client:5.2.3` | 14 | 通过 / 通过 | Quarkus 通过 | 通过 | 通过 / 通过 | [`mariadbTest`](#mariadb-验收记录) |
| H2 2.4.240 / 2.5.252 内存库 | `io.r2dbc:r2dbc-h2:1.1.0.RELEASE` | 15 | 通过 / 通过 | Spring 通过 | 通过 | 通过 / 通过 | [`h2Test`](#h2-验收记录) |
| SQL Server 2022 16.0.4335.5 | `io.r2dbc:r2dbc-mssql:1.0.7.RELEASE` | 15 | 通过 / 通过 | Spring 通过 | 通过 | 通过 / 通过 | [`sqlserverTest`](#sql-server-验收记录) |
| SQL Server 2022 16.0.4335.5 | `io.vertx:vertx-mssql-client:5.2.3` | 14 | 通过 / 通过 | Quarkus 通过 | 通过 | 通过 / 通过 | [`sqlserverTest`](#sql-server-验收记录) |
| Oracle Free 23.26.4.0.0 | `com.oracle.database.r2dbc:oracle-r2dbc:1.3.0` | 15 | 通过 / 通过 | Spring 通过 | 通过 | 通过 / 通过 | [`oracleTest`](#oracle-验收记录) |
| Oracle Free 23.26.4.0.0 | `io.vertx:vertx-oracle-client:5.2.3` | 14 | 通过 / 通过 | Quarkus 通过 | 通过 | 通过 / 通过 | [`oracleTest`](#oracle-验收记录) |

单独运行驱动时使用 `./gradlew :jimmer-reactive-r2dbc:oracleTest` 或 `./gradlew :jimmer-reactive-vertx:oracleTest`，按表中任务名替换末段。只审查共用测试可追加 `--tests '*ContractTest'`。H2 仅 R2DBC。涉及中间表、外键与缓存日志的测试需要在专用测试库建表，测试会删除临时业务表，保留可复用的失效日志表。请勿指向业务数据库。

准备上述独立测试库，包括 [Quarkus 的 PostgreSQL 双库](QUARKUS-TASKS.md#postgresql-真库测试)，再运行完整 JVM 回归。

```sh
./gradlew test integrationTest checkDatabaseDependencies spotlessCheck
```

**历史基线**　DA 阶段 JDK 21 的全量 JVM 回归共 **1,423 项通过，零失败、零跳过**。其中共用套件 160 项。普通任务含 PG 回归，共 1,195 项。专项另计 MySQL 82 项、MariaDB 49 项、SQL Server 39 项、Oracle 37 项、H2 21 项。`checkDatabaseDependencies`、`spotlessCheck` 与 `git diff --check` 通过。报告位于各模块的 `build/reports/tests/<任务名>/index.html`。未向 Maven 仓库发布。

**DA 阶段的原生进程**　使用 GraalVM 25 构建单驱动应用。Quarkus 的 [native-smoke 模块](../quarkus-jimmer-reactive/native-smoke/build.gradle.kts) 用 `-PsmokeDbKind` 逐个选择驱动，通过独立连接验证回滚并清理对象。Spring 逐个选择 `-PnativeDatabase`，使用相应 `SPRING_R2DBC_URL`，使用当时的两列图书表检查 HTTP 查询不存在、提交写入、读取、触发回滚、再次查询不存在，状态依次为 404、200、200、409、404。外部数据库另核对只提交了一行，H2 仅在进程内验证。当前示例的运行命令见 [Quarkus](QUARKUS-TASKS.md) 与 [Spring](SPRING-BOOT-TASKS.md)。原生验收未启用事务缓存，缓存协议由 JVM 真库测试覆盖。

**构建条件**　Spring 的 SQL Server 示例单独启用 `-H:+AddAllCharsets`，解决默认排序规则在登录阶段使用 `Cp1252` 的问题。Oracle 示例首次使用 3,800 MB 构建堆时触发 GC 开销限制，本次用 `NATIVE_IMAGE_OPTIONS="-Ob -J-Xmx5700m -J-XX:ActiveProcessorCount=6"` 重建通过。该内存值仅用于本机编译。运行回归时避免在同一工作区同时切换单驱动构建，Gradle 任务会重写部分共享类文件。

**DA 阶段评审顺序**　先看 `DatabaseTests` 中的类型、写入与生命周期，再看事件、缓存及校验。`CacheLogTests` 可分为并发初始化与消费、过期回调两段。`ReactiveDatabaseValidator` 保留既有映射比较，建议与原 `PostgresDatabaseValidator` 对照，先审目录读取再审校验规则。最后看方言 DDL、`TransactionCacheLog` 中的事务身份与领取确认、两套框架配置、构建和消费测试。相对 `b2e377b` 共增删 2,998 行代码与配置，含新增文件和校验器迁移，不含文档。

## 框架托管的事务缓存

**TC01–TC09c 已完成**　以 `6d91031` 的 [DA09](#校验与事务缓存) 为基线。事务归属由框架和连接适配器保证。六种数据库的缓存 SQL 都已移除服务端事务 ID。MySQL 和 MariaDB 可关闭 `performance_schema`。

**范围**　只覆盖 [Spring Boot + Reactor/R2DBC](SPRING-BOOT-DESIGN.md#缓存与停机) 和 [Quarkus + Mutiny/Vert.x](QUARKUS-DESIGN.md#事务缓存失效) 托管的事务。调用方自行提前结束事务、复用裸连接的场景不纳入 TC。不为独立使用新增事务 SPI、配置、数据库探测或专项测试。事务缓存默认关闭，日志表按逻辑数据源分区。SQL 模块不依赖框架。

**复用原则**　沿用上游 `TransactionCacheOperator.save/flush` 的事务边界。业务写入和失效日志共用一个事务，消费者在另一个事务中锁行、合并键、执行失效并删除已处理的日志。提交后才能消费，回滚不留日志。消费者失败时回滚，下次可能重复投递，失效操作须幂等。保留现有定时与手动刷新。事务由框架管理，核心不负责提交、回滚或调度。

### 先验证框架的事务边界

以下六项用 PostgreSQL 验收。括号内为实际增删行数，按实现、测试与夹具分别统计，共 101 行实现、583 行测试与夹具。TC01 的两份夹具只计一次。

- [x] **TC01 固定跨事务回调的验收条件**（0 + 122 = 122 行） [CacheTrace](../jimmer-reactive-spring-boot/integration-tests-java/src/test/java/io/github/flynndi/jimmer/reactive/spring/postgres/cache/CacheTrace.java) 记录 R2DBC 驱动的 SQL 和归还时的物理连接，[TrackedPgPool](../quarkus-jimmer-reactive/integration-tests-java/src/test/java/io/github/flynndi/jimmer/reactive/quarkus/it/postgres/support/TrackedPgPool.java) 在 Quarkus 事务包装器下记录送往 Vert.x 的预编译 SQL、借用、关闭请求及关闭完成次数。缓存日志绕过 ORM 执行器，因此直接检查驱动收到的语句，避免旧的事务 ID 条件掩盖误发的 SQL。
- [x] **TC02 Vert.x 校验事务归属**（101 + 33 = 134 行） [VertxReactiveConnection](../jimmer-reactive-vertx/src/main/java/io/github/flynndi/jimmer/reactive/vertx/VertxReactiveConnection.java) 在 Vert.x Context 内包装活动事务时绑定该 Context 和事务对象。跨线程回调切回原 Context，在提交 SQL 的同一次回调内核对取消信号与事务引用。[PostgresSavepoint](../jimmer-reactive-vertx/src/main/java/io/github/flynndi/jimmer/reactive/vertx/PostgresSavepoint.java) 也走这条路径。[VertxTransactionTest](../jimmer-reactive-vertx/src/test/java/io/github/flynndi/jimmer/reactive/vertx/postgres/VertxTransactionTest.java) 验证同一连接开始新事务后，旧适配器的读、写、批量及保存点指令均被拒绝，新事务仍可提交。在事务开始前创建的适配器继续反映连接的活动状态。
- [x] **TC03 Spring 等待真实操作完成**（0 + 55 = 55 行） [TransactionCacheTest](../jimmer-reactive-spring-boot/integration-tests-java/src/test/java/io/github/flynndi/jimmer/reactive/spring/postgres/cache/TransactionCacheTest.java) 复用 [SpringConnectionManager](../jimmer-reactive-spring-boot/jimmer-reactive-spring-boot-starter/src/main/java/io/github/flynndi/jimmer/reactive/spring/transaction/SpringConnectionManager.java) 的 `ConnectionHolder` 参与检查和 `PendingOperation.beforeCompletion`。单连接池在业务写入后暂停回调并取消订阅。恢复前没有回滚或归还，恢复后只有先前的整库标记 INSERT，没有精确键 INSERT 或标记 DELETE。第二笔事务复用原连接，业务行和日志均为空，两笔事务各归还一次。
- [x] **TC04 Quarkus 覆盖提交、回滚和取消**（0 + 178 = 178 行） 复用 [JimmerTransactionalPool](../quarkus-jimmer-reactive/runtime/src/main/java/io/github/flynndi/jimmer/reactive/quarkus/runtime/JimmerTransactionalPool.java) 的数据源和连接归属校验。`JimmerReactiveResource.afterCommit` 仍只清理上下文。建议分两段评审。
  - [TransactionCancellationTest](../quarkus-jimmer-reactive/integration-tests-java/src/test/java/io/github/flynndi/jimmer/reactive/quarkus/it/postgres/transaction/TransactionCancellationTest.java)（46 行）在同一事件循环的两个 Context 之间排队并取消，驱动未收到 INSERT。另一用例用表锁阻塞已提交的 INSERT。框架可以提前请求关闭，Vert.x 在语句结束后才完成归还，原会话只归还一次。
  - [TransactionCacheCancellationTest](../quarkus-jimmer-reactive/integration-tests-java/src/test/java/io/github/flynndi/jimmer/reactive/quarkus/it/postgres/cache/TransactionCacheCancellationTest.java)（132 行）在事务 B 复用原会话后恢复事务 A 的写入回调。恢复时驱动没有收到新 SQL。日志表只收到 A、B 各一条标记 INSERT，随后是 B 的精确键 INSERT 和标记 DELETE。最终只保留 B 的对象键 `[1]`。
- [x] **TC05a Spring 消费事务**（0 + 55 = 55 行） [CacheFlusherTest](../jimmer-reactive-spring-boot/integration-tests-java/src/test/java/io/github/flynndi/jimmer/reactive/spring/postgres/cache/CacheFlusherTest.java) 验证 `ReactorCacheFlusher` 的 `REQUIRES_NEW` 共享批次。取消一个等待者后，另一消费者领取零行。投递失败时回滚，驱动未收到 DELETE，日志保留一行。重试只执行一次 DELETE，日志清空。原有手动刷新测试继续验证调用方事务绑定。
- [x] **TC05b Quarkus 消费事务**（0 + 140 = 140 行） [ConcurrentCacheFlushTest](../quarkus-jimmer-reactive/integration-tests-java/src/test/java/io/github/flynndi/jimmer/reactive/quarkus/it/postgres/cache/ConcurrentCacheFlushTest.java) 使用随机 schema 让两条连接访问同一张日志表。定时和手动刷新分别通过 [ReactiveCacheFlusherImpl](../quarkus-jimmer-reactive/runtime/src/main/java/io/github/flynndi/jimmer/reactive/quarkus/runtime/cache/ReactiveCacheFlusherImpl.java) 的 `pool.withTransaction` 锁住一行。手动等待者取消后，定时任务确认自己的记录并跳过仍被锁住的第二条。第二条投递失败回滚后重试一次，两条记录共收到两次 DELETE，最后日志为空。

**历史验收（2026 年 12 月 15 日）**　按[本机测试库配置](QUARKUS-TASKS.md#postgresql-真库测试)准备 PostgreSQL 17.12 的 `test` 和 `inventory` 两个库，执行 `./gradlew test --rerun -PrequirePostgres checkDatabaseDependencies spotlessCheck`。全项目 JVM 测试共 1,191 项通过，零失败、零跳过。数据库依赖检查、格式检查与 `git diff --check` 通过。两端已在 PostgreSQL 上验证驱动调用和日志结果。该轮在修改缓存 SQL 前完成，对应提交 `9973381`。

### 收敛缓存日志与启动检查

本轮复用已有连接、分页和取键实现。日志表结构与默认开关不变。含缓存数据源命名调整，相对 `9973381` 增删共 168 行实现和 202 行测试，建议按写入、消费、启动和命名四组评审。

- [x] **TC06a 精确键写入**　复用 [ReactiveTransactionCacheOperator](../jimmer-reactive-sql/src/main/java/io/github/flynndi/jimmer/reactive/cache/ReactiveTransactionCacheOperator.java) 的变更收集、编码和去重。自动收集和显式按键失效共用 [TransactionCacheLog](../jimmer-reactive-sql/src/main/java/io/github/flynndi/jimmer/reactive/cache/TransactionCacheLog.java) 的参数化 `INSERT ... VALUES`。[ParameterBindingTest](../jimmer-reactive-spring-boot/jimmer-reactive-spring-boot-starter/src/test/java/io/github/flynndi/jimmer/reactive/spring/transaction/ParameterBindingTest.java) 逐条核对 SQL、参数顺序和 SQL NULL。
- [x] **TC06b 标记取键与替换**　业务 DML 前先写整库标记。MySQL、MariaDB 和 Oracle 复用驱动取键，PG、SQL Server 和 H2 分别通过 `RETURNING`、`OUTPUT` 和 `FINAL TABLE` 只取日志主键。确认零行或精确键全部写入后才删除本条标记。[CacheLogTests](../jimmer-reactive-sql/src/testFixtures/java/io/github/flynndi/jimmer/reactive/testing/CacheLogTests.java) 核对同一事务内其他标记的 ID，验证取消、监听失败和键不完整时保留整库标记。
- [x] **TC07a 确认批次**　标记替换与消费确认共用按来源和日志 ID 删除的 SQL。消费成功后才确认。批量上限取配置值和方言 `getMaxInListSize()` 的较小值，一批只需一次删除。[PostgresTransactionCacheOperatorTest](../jimmer-reactive-vertx/src/test/java/io/github/flynndi/jimmer/reactive/vertx/postgres/PostgresTransactionCacheOperatorTest.java) 在消费事务中故意删去两条记录中的一条，确认行数不符触发整批回滚，再次领取两条并消费成功。框架管理的取消和连接复用由 TC02–TC05b 覆盖。
- [x] **TC07b 领取批次**　`claim` 只返回日志 ID 和四个失效字段。沿用 `Dialect.paginate`、按 ID 排序和数据源分区。SQL Server 使用 `UPDLOCK, READPAST, READCOMMITTEDLOCK`，Oracle 在分页子查询外锁行，其他产品沿用 `FOR UPDATE SKIP LOCKED`。共用测试覆盖双连接互斥领取、回滚重试和跨数据源隔离。
- [x] **TC08 启动校验与权限**　MySQL 和 MariaDB 需要 InnoDB 及 `SKIP LOCKED`，建表前只用 `select 1 from dual for update skip locked` 检查语法。应用需要日志表建表和读写权限，无需读取事务监控表。保留活动事务、物理连接产品和方言校验、并发建表保护、Quarkus 各数据源预检及配置项定位。[PostgresFeatureTest](../jimmer-reactive-sql/src/test/java/io/github/flynndi/jimmer/reactive/PostgresFeatureTest.java) 验证无活动事务、连接产品不匹配或锁语法不支持时提前失败。

**事务缓存 SQL 验收（2026 年 12 月 15 日）**　使用迁移前的全量回归任务，`test` 添加了 `--rerun`。JDK 21 下共 **1,432 项通过，零失败、零跳过**。含 PostgreSQL 的常规任务 1,204 项，专项 MySQL 82 项、MariaDB 49 项、SQL Server 39 项、Oracle 37 项、H2 21 项。11 个驱动组合共用 160 项测试，其中 61 项为 `cacheLog*`。依赖、格式和 `git diff --check` 检查通过。

MySQL 8.4.13 和 MariaDB 11.4.14 临时实例均以 `--performance-schema=OFF` 启动，`SELECT @@performance_schema` 均返回 `0`。TC06a–TC08 使用本机测试库的 `root` 账号。[TC09](#框架与数据库验收) 改用仅有 `test` 库权限的应用账号。

**缓存数据源命名验收**　核心与 [Spring Boot](SPRING-BOOT-DESIGN.md#缓存与停机) 共用 `ReactiveCaches.DEFAULT_DATA_SOURCE`（`default`）。[Quarkus](QUARKUS-DESIGN.md#查询缓存) 传入默认库的 `<default>` 或实际的具名库名称。命名调整后运行核心、Spring 和 Quarkus 专项测试，34 项通过，零失败、零跳过。PostgreSQL 17.12 验证了 Spring 写入的日志分区及 Quarkus 默认库与 `inventory` 的缓存和消费隔离。

### 框架与数据库验收

- [x] **TC09a Spring Boot 4.2.0**（86 行测试） 六个 starter 测试复用 [SpringClientTestSupport](../jimmer-reactive-spring-boot/jimmer-reactive-spring-boot-starter/src/test/java/io/github/flynndi/jimmer/reactive/spring/support/SpringClientTestSupport.java) 的独立业务表。由自动配置提供客户端、事务管理器和 `ReactorCacheFlusher`。事务内可见一条失效日志，回滚后业务与日志均为零。再次订阅同一保存操作并提交，业务和日志各一条。手动刷新返回 1，日志清空，再次刷新返回 0，失效回调总计一次。
- [x] **TC09b Quarkus 4.0.1**（163 行测试） 在安全 Vert.x Context 中调用已有的 `@Transactional` CDI 方法。复用 [TransactionTestSupport](../quarkus-jimmer-reactive/integration-tests-java/src/test/java/io/github/flynndi/jimmer/reactive/quarkus/it/support/TransactionTestSupport.java) 和 [TestCache](../quarkus-jimmer-reactive/integration-tests-java/src/test/java/io/github/flynndi/jimmer/reactive/quarkus/it/support/TestCache.java) 检查业务行、分区内的日志数和实际清理次数。建议分两组评审。
  - **共用断言和 PostgreSQL**（69 行）[QueryCacheTest.Profile](../quarkus-jimmer-reactive/integration-tests-java/src/test/java/io/github/flynndi/jimmer/reactive/quarkus/it/postgres/cache/QueryCacheTest.java) 让两个池共享物理日志表。默认库写入后，`inventory` 池能查到该行，自己的刷新返回 0。反方向由 [QueryCacheTest](../quarkus-jimmer-reactive/integration-tests-java/src/test/java/io/github/flynndi/jimmer/reactive/quarkus/it/postgres/cache/QueryCacheTest.java) 的 `committedKeysAreRetriedAndOnlyTheWritingSourceIsEvicted` 验证，另覆盖失败重试。
  - **四个具名库**（94 行）保留 MySQL 的框架连接、MariaDB 的自增主键、SQL Server 的唯一冲突和 Oracle 的取键断言。回滚后业务和日志均为空，提交后验证业务行，按分区领取一条日志。首次刷新使缓存清理次数加一，再刷返回零，计数保持不变。
- [x] **TC09c 关闭事务观测**　[NativeDatabases](../jimmer-reactive-sql/src/testFixtures/java/io/github/flynndi/jimmer/reactive/testing/NativeDatabases.java) 中的 MySQL 和 MariaDB 测试共用受限账号 `test`。两库均以 `--performance-schema=OFF` 启动，`SELECT @@performance_schema` 都返回 0。核对 `test@%` 的全局权限仅为 `USAGE`，授权范围为 `test.*`。两套框架分别从空库建表。临时实例的服务端查询日志中均可见该账号的建表、两次日志写入、锁行和一次确认删除。两个应用的执行记录中均未查询 `performance_schema` 或服务端事务 ID。已有 MySQL 用例通过 `connection_id()` 对照物理连接。

#### 启用事务缓存的 11 个组合

2026 年 12 月 15 日，JDK 21。每格只计一个 `transactionCacheFollowsBusinessCommitAndRollback`，仅纳入明确开启事务缓存的 Java 框架用例。额外的反向隔离用例单独验证。驱动契约测试、普通应用测试、Kotlin 和 Native 不计入本表。

| 数据库 | Spring Boot + R2DBC | Quarkus + Vert.x |
| --- | --- | --- |
| PostgreSQL 17.12 | [通过](../jimmer-reactive-spring-boot/jimmer-reactive-spring-boot-starter/src/test/java/io/github/flynndi/jimmer/reactive/spring/postgres/PostgresStarterTest.java) | [通过](../quarkus-jimmer-reactive/integration-tests-java/src/test/java/io/github/flynndi/jimmer/reactive/quarkus/it/postgres/cache/QueryCacheTest.java) |
| MySQL 8.4.13 | [通过](../jimmer-reactive-spring-boot/jimmer-reactive-spring-boot-starter/src/test/java/io/github/flynndi/jimmer/reactive/spring/mysql/MySqlStarterTest.java) | [通过](../quarkus-jimmer-reactive/integration-tests-java/src/test/java/io/github/flynndi/jimmer/reactive/quarkus/it/postgresmysql/MySqlDataSourceTest.java) |
| MariaDB 11.4.14 | [通过](../jimmer-reactive-spring-boot/jimmer-reactive-spring-boot-starter/src/test/java/io/github/flynndi/jimmer/reactive/spring/mariadb/MariaDbStarterTest.java) | [通过](../quarkus-jimmer-reactive/integration-tests-java/src/test/java/io/github/flynndi/jimmer/reactive/quarkus/it/mysqlmariadb/MariaDbDataSourceTest.java) |
| SQL Server 2022 16.0.4335.5 | [通过](../jimmer-reactive-spring-boot/jimmer-reactive-spring-boot-starter/src/test/java/io/github/flynndi/jimmer/reactive/spring/sqlserver/SqlServerStarterTest.java) | [通过](../quarkus-jimmer-reactive/integration-tests-java/src/test/java/io/github/flynndi/jimmer/reactive/quarkus/it/sqlserver/SqlServerDataSourceTest.java) |
| Oracle Free 23.26.4.0.0 | [通过](../jimmer-reactive-spring-boot/jimmer-reactive-spring-boot-starter/src/test/java/io/github/flynndi/jimmer/reactive/spring/oracle/OracleStarterTest.java) | [通过](../quarkus-jimmer-reactive/integration-tests-java/src/test/java/io/github/flynndi/jimmer/reactive/quarkus/it/oracle/OracleDataSourceTest.java) |
| H2 2.5.252 内存库 | [通过](../jimmer-reactive-spring-boot/jimmer-reactive-spring-boot-starter/src/test/java/io/github/flynndi/jimmer/reactive/spring/h2/H2StarterTest.java) | 不适用 |
| 通过 / 失败 / 跳过 | 6 / 0 / 0 | 5 / 0 / 0 |

#### 复现 TC09

使用独立测试库，确认相关分区没有待消费记录。测试会创建和删除业务表，并消费真实日志。准备 [PostgreSQL 双库](QUARKUS-TASKS.md#postgresql-真库测试)、[MySQL](#dr-验收记录)、[MariaDB](#mariadb-验收记录)、[SQL Server](#sql-server-验收记录) 和 [Oracle](#oracle-验收记录)。H2 由测试创建。MySQL 和 MariaDB 的本机测试账号是 `test`，密码 `123456`，启动示例已包含账号配置。需要核对 SQL 时，仅在临时实例额外启用 `--general-log=ON --log-output=TABLE`，用管理账号检查 `mysql.general_log` 中应用会话的语句。无需给应用授予日志读取权限。

```sh
(
  set -e
  spring=:jimmer-reactive-spring-boot:jimmer-reactive-spring-boot-starter
  caseName='*.transactionCacheFollowsBusinessCommitAndRollback'
  quarkus=:quarkus-jimmer-reactive:integration-tests-java
  for task in postgresTest mysqlTest mariadbTest h2Test sqlserverTest oracleTest; do
    ./gradlew "${spring}:$task" --tests "$caseName"
  done
  ./gradlew "${quarkus}:postgresTest" --tests "$caseName" \
    --tests '*QueryCacheTest.committedKeysAreRetriedAndOnlyTheWritingSourceIsEvicted'
  for task in postgresMysqlTest mysqlMariadbTest sqlserverTest oracleTest; do
    ./gradlew "${quarkus}:$task" --tests "$caseName"
  done
)
```

**全量回归（2026 年 12 月 15 日）**　使用迁移前的全量回归任务，`test` 添加了 `--rerun`。JDK 21 下共 **1,443 项通过，零失败、零跳过**。常规任务 1,210 项，专项 MySQL 83 项、MariaDB 50 项、H2 22 项、SQL Server 40 项、Oracle 38 项。上表 11 项已计入该总数。数据库依赖、Spotless 和 `git diff --check` 均通过。本轮未运行 Native Image。
