# 响应式测试收敛任务清单

[设计约束](QUARKUS-DESIGN.md#设计约束--优先复用-jimmer-的类与接口) · [Spring 复用约束](SPRING-BOOT-DESIGN.md#首要约束--最大限度复用已有基础设施) · [评审预算](QUARKUS-TASKS.md#如何控制每次-review-的大小) · [数据库基线](DATABASE-TASKS.md#框架与数据库验收)

**目标**　移除 `jimmer-reactive-sql-test` 及其三个子项目。只为响应式行为、模型生成与实际消费、驱动和框架集成保留测试。共用断言写一次，数据库之间只分开驱动、建表差异和专有行为。生产 API、依赖和发布坐标保持不变。

## 哪些用例值得保留

判断标准是 **上游测试全通过时，本项目的哪种改动仍可能让这条断言失败**。能指到具体差异就保留最小回归。仅复测上游生成器或工具本身的行为交给上游。按断言判断，包名、文件名或是否访问真库都不能单独决定去留。

| 现有位置 | 核查结果与处理 |
| --- | --- |
| [SQL 测试](../jimmer-reactive-sql/src/test) | `2b095c9` 下 107 个 Java 源文件，与本地 Jimmer `7f8aec13a` 的 `project/jimmer-sql/src/test/java` 对照，73 个同路径，其中 55 个去掉导入和空白后相同。这些数字包括辅助类，只用于筛选。优先清理 DTO 文档、生成器及通用工具的重复断言。 |
| SQL 中已经分叉的用例 | 保留 `BinLogTest` 的响应式事件与失败原子性、`ReaderCacheTest` 的客户端隔离、查询计划、关联抓取、写入、行读取、取消和连接归还。即使同名，也要检查本地 ASM、JDK 21 和 Kotlin DSL 实际调用路径。 |
| Java 模型项目 | `model-base` 只提供 `DocumentedBase`。`model` 提供 262 个 Java 源文件、39 个 DTO 文件及 2 个 bundle 文件。两者都没有测试方法。先清用例，再按保留用例实际需要的关联、继承和生成物精简模型。 |
| Kotlin 消费项目 | 4 个 Kotlin 主源文件、`Book.dto`、18 个测试源文件。Quarkus 的 `KotlinNativeSmoke` 在主源码引用生成模型，Spring Kotlin 测试也引用它。保留独立消费、编译反例、协程与真库执行。 |
| [SQL 共用夹具](../jimmer-reactive-sql/src/testFixtures) | 保留 `DatabaseTests`、`CacheLogTests`、`MySqlBookTests`、`ReactiveApiParity`、`TestCache` 等已有消费者的代码。模型随使用范围放置，只有单个模块使用的留在该模块。 |

## 构建和运行方式

选用 Gradle 自动识别的 [buildSrc](https://docs.gradle.org/current/userguide/sharing_build_logic_between_subprojects.html)，本仓库只需共享少量测试约定。无需再通过 `includeBuild` 引入 `build-logic`。数据库与驱动配对由使用方声明，版本取自 [libs.versions.toml](../gradle/libs.versions.toml)。优先由模块传入依赖，如构建逻辑自身需要版本目录才[显式导入同一份目录](https://docs.gradle.org/current/userguide/version_catalogs.html)。

优先用 [JVM Test Suite](https://docs.gradle.org/current/userguide/jvm_test_suite_plugin.html) 隔离源码和类路径。`src/test` 放不需要外部数据库的测试，`src/testFixtures` 放共用夹具，`src/mysqlTest` 等目录放对应的数据库套件。每个套件显式依赖被测项目、所需夹具和目标驱动，不继承带 PostgreSQL 的整套 `testRuntimeClasspath`。不按数据库新建 Gradle 子项目，不把现有注册、排除和过滤逻辑整段搬入 `buildSrc`。

以下为**完成后的目标命令**。迁移中仍按[现行命令](DATABASE-TASKS.md#交付记录)和已切换的套件逐项核对。

| 命令 | 应执行的范围 |
| --- | --- |
| `./gradlew test` | 无外部数据库即可运行的回归。含连接替身、计划、API 对齐、模型生成与编译探针。 |
| `./gradlew :jimmer-reactive-vertx:mysqlTest` | 只跑 Vert.x 的 MySQL 套件。 |
| `./gradlew mysqlTest` | 各模块只依赖 MySQL 的套件。同理有 `postgresTest`、`mariadbTest`、`sqlserverTest`、`oracleTest` 和内存 `h2Test`。H2 仅走 R2DBC。 |
| `./gradlew integrationTest` | 聚合所有数据库套件、框架集成和跨库场景，同一用例在同一组合上只执行一次。Native 单独验收。 |

## 拆分任务

按顺序推进，每项可独立编译和验收。括号为每次 review 预计增删总行数，含测试、夹具、配置与移动。标有“分批”的条目在动手前按文件或方法拆为 `a/b/…` 并列出清单，单批超过 180 行继续拆。每批记录移除理由或迁移去向，以及对应的测试结果。移除项目时同步更新其构建引用、IDE 配置和文档链接。只在所有子项通过后勾选。

### TR · 删除重复上游测试

- [ ] **TR01 记录现有覆盖**（40–70 行） 核对 `2b095c9` 的 JUnit XML、源码与任务归属，区分未发现、跳过、已执行。按模块、任务、类和方法比对，参数化用例保留各组输入和执行次数。评审只列变化项及理由。缺失报告按原任务补跑。
- [ ] **TR02 移除文档继承样例**（105–130 行） 删除 `DtoDocumentationTest`、`DocumentedEntity.dto`、`DocumentedEntity` 和 `DocumentedBase`。`model` 改为直接依赖 SQL，移除 `model-base` 项目与 IDE 引用。干净构建 APT 模型并跑 SQL 测试。
- [ ] **TR03 精简 DTO 与工具测试**（分批，每批 80–140 行） 分开处理 DTO 生成、序列化、元数据与集合工具。逐项对照上游测试和本地实现。纯上游断言与仅供其使用的输入一起清理。保留实际用于响应式 View、Input、Fetcher 或 JSON 转换的调用。
- [ ] **TR04 收敛混合用例**（分批，每批 60–120 行） 先处理 `ReaderCacheTest`，再看 BinLog、事件、继承查询和弱连接。相同断言已有响应式路径覆盖时合并，保留不同的异常、冷启动和类路径条件。复跑对应的客户端测试。

### TF · 移出必要的模型与响应式回归

- [ ] **TF01 验证 Java 生成路径**（70–110 行） 用一个独立实体和一个实际使用的 DTO 验证 SQL 的 `testFixturesAnnotationProcessor`、生成物消费和仅改 DTO 后的增量编译。上游 `JimmerProcessor` 根据输出目录识别 `test`，`jimmer.dto.dirs` 要求 `src/main/` 前缀。先验证仓库锁定的 APT 版本，不能假定 `src/testFixtures/dto` 会自动生效。必要时只给夹具编译任务指定合法的 DTO 输入目录，生产 JAR 不含这些文件。
- [ ] **TF02 清理无消费者的模型**（分批，每批 80–140 行） 从保留的 Java、Kotlin 和框架调用反查 Table、Fetcher、Draft、DTO 及其依赖。分组清理未使用实体、DTO、bundle 和对应处理器依赖。用干净构建检查隐式关联与 `META-INF/jimmer/entities`，避免旧生成文件掩盖缺失。
- [ ] **TF03 迁移共享 Java 模型**（分批，每批 80–140 行） 先迁 `DatabaseItem` 与 MySQL 的 `Book`，再迁关联模型和 DTO。共用的放入 SQL 现有夹具，私有的留在使用模块。核对 `DatabaseTests`、`CacheLogTests`、`KotlinJavaClientTest`、`EmployeeView` 和 `FlatTreeNode` 的实际消费。每次移动后检查生成类只有一个来源。
- [ ] **TF04 移除 Java 模型工程**（40–80 行） SQL、Vert.x、R2DBC 和 Spring 去掉对 `model` 的直接依赖，移除 SQL 的 `testFixturesCompileOnly(model)`。不让夹具反向依赖 `test`。核对 Quarkus 实体扫描、Spring 无 Databind 启动和发布物中没有测试模型。
- [ ] **TF05 验证 Kotlin 独立消费**（80–120 行） 先在 `jimmer-reactive-sql-kotlin` 验证用测试夹具共享 `Book` 和 `Book.dto`。实测 KSP、单改 DTO 重生成、Quarkus 测试应用主源码与 Spring 测试的可见性。复用独立的 Spring Kotlin 应用验证外部 KSP 编译。编译探针不得借助同模块 `internal` 可见性通过。若需复制模型或破坏独立编译，先保留原消费者并单列评审，不新增同用途空壳项目。
- [ ] **TF06 迁移 Kotlin 回归**（分批，每批 70–130 行） 依次迁移模型消费与编译反例、DSL 和协程、PostgreSQL 测试。保留 `verifySqlClasspaths` 的编译与运行检查，确保 `AbstractTypedTable` 只由响应式 SQL 提供。切换两个框架的依赖，跑外部编译、Kotlin 真库和 Quarkus `kotlin-smoke`。
- [ ] **TF07 移除旧目录**（50–100 行） TF05、TF06 通过后，删除剩余 Kotlin 项目和聚合目录。同步 `settings.gradle.kts`、构建脚本、`.idea/gradle.xml`、设计说明、任务链接和命令。核对 `./gradlew projects`、干净编译、类路径与发布检查。

### TB · 收敛 Gradle 测试配置

- [ ] **TB01 试点一个套件**（80–130 行） 在 `buildSrc` 建立最小的测试约定。先切换无需外部服务的 R2DBC H2，抽出 `R2dbcContractTestSupport` 中的 H2 入口，共享基类只编译一次。用 `./gradlew :jimmer-reactive-r2dbc:h2Test` 验证无 PostgreSQL 驱动、能发现继承的测试、`--tests` 可筛选。切换时同时取消该组合的旧注册，避免任务重名。
- [ ] **TB02 移出依赖检查**（分批，每批 80–140 行） 保留 `checkDatabaseDependencies` 入口。分开验证套件运行类路径、生产运行依赖和 POM / Gradle Module Metadata。沿用同一份驱动声明、Kotlin 对上游 SQL 的排除、测试夹具不发布及 Oracle 驱动的 JDBC 例外。用错误驱动和缺失驱动各做一次本地失败验证。保持 `publishLibrary` 的发布职责。
- [ ] **TB03 切换 R2DBC**（分批，每库 60–120 行） 依次切换 MySQL、MariaDB、SQL Server、Oracle 和 PostgreSQL。各套件只声明所需的 R2DBC 驱动。按库核对契约、绑定、连接释放与错误转换。确认 PG 不再由所有测试隐式继承。
- [ ] **TB04 切换 Vert.x**（分批，每批 80–140 行） 先将 `VertxContractTestSupport` 中各驱动的建池代码移给对应套件，再逐库迁移，验证 APT 和测试资源。MySQL 与 MariaDB 共用驱动，分开连接和验收。`MySqlGeneratedKeysTest`、`PostgresParameterMarkersTest` 无需连接服务器，保留离线运行能力。若必须加载具体驱动，用对应套件的类路径单独验证，避免按类名前缀误筛。

### TI · 框架与全量验收

- [ ] **TI01 Spring Java**（分批，每批 70–130 行） 将 `R2dbcStarterTest` 的离线自动配置与 PG 真库方法拆开，各库复用 `SpringClientTestSupport`。保留无 PG、无 Databind、仅 Jackson 2 或 3 的独立启动条件。Java 和 Kotlin 示例应用共用的 WebFlux HTTP 测试独立执行，保留 Native 的单驱动选择。
- [ ] **TI02 Spring Kotlin 与核心 Kotlin**（分批，每批 60–120 行） 将 `ReactorKDatabaseTest` 的具体实现分到对应套件，保留共享逻辑、Kotlin BOM 和 KSP 模型。核心挂起查询、保存与取消的 PG 真库用例归入 `postgresTest`，编译反例可离线执行。
- [ ] **TI03 Quarkus**（分批，每批 80–140 行） 先用一个 `@QuarkusTest` 验证自定义套件能否完成增强、加载配置与 CDI 注入，再迁 Java 和 Kotlin。保留 `@TestProfile`、原生构建和数据源限定符。PG + MySQL、MySQL + MariaDB 的跨库测试独立运行，PG 双池仍验证缓存分区。若插件只支持原有测试任务，优先保留框架入口，单列差异，避免仿写 Quarkus 启动过程。
- [ ] **TI04 清理根脚本**（70–120 行） 删除 `registerDatabaseTest`、`registerIsolatedDatabaseTest`、全局 `testDrivers`、按前缀排除类和重复的数据库标签。根项目只聚合任务，模块声明使用的套件。真库任务不复用旧结果，离线任务保留正常增量检查。用 `--dry-run` 和实际报告分别核对任务图及发现结果。
- [ ] **TI05 汇总命令**（50–90 行） 汇总各套件和跨库测试，确认不启动无关数据库。继续使用 `NativeDatabases` 的本地测试库约定，显式指定的数据库不可用时测试应失败。接入新命令后再去掉已替代的 `-Prequire*` 开关。更新文档中当前可执行的命令，历史验收结果注明对应基线。
- [ ] **TI06 最终验收**（40–80 行记录） JDK 21 干净构建，先在无外部数据库的环境跑 `test`，再逐库和聚合跑集成。执行 `checkDatabaseDependencies`、`spotlessCheck` 和 `git diff --check`。检查生产 JAR 与发布元数据。受影响的 Native 示例单独记录构建和启动结果。

## 完成条件

1. 清理前以 [TC09 的 1,443 项](DATABASE-TASKS.md#框架与数据库验收) 为对照。只统计本轮实际执行的任务，不叠加旧的 `postgresTest` 报告。删除与合并需列明上游对应行为或保留用例。纯移动不得出现未解释的减少、重复、跳过或空套件。
2. 逐项核对 R2DBC 六库、Vert.x 五库的共用契约（基线 160 项，其中 61 项 `cacheLog*`）。Spring 六库与 Quarkus 五库各自验证提交、回滚和刷新。保留 MySQL、MariaDB 关闭 `performance_schema` 时的受限账号验收。
3. 生产依赖与发布物不包含测试模型、夹具或测试驱动。新增一个数据库只需声明驱动、提供该库的测试入口与专属断言，根脚本不再识别测试类名。
