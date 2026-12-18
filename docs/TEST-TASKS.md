# 响应式测试收敛任务清单

[设计约束](QUARKUS-DESIGN.md#设计约束--优先复用-jimmer-的类与接口) · [Spring 复用约束](SPRING-BOOT-DESIGN.md#首要约束--最大限度复用已有基础设施) · [评审预算](QUARKUS-TASKS.md#如何控制每次-review-的大小) · [数据库基线](DATABASE-TASKS.md#框架与数据库验收)

**进度**　[TR01–TR04](#tr-验收记录)、[TF01–TF07](#tf-验收记录)、[TB01–TB04](#tb-验收记录)、[TI01–TI06](#ti-验收记录) 和 [按包组织测试](#按包组织测试) 已完成。

**目标**　移除 `jimmer-reactive-sql-test` 及其三个子项目。只为响应式行为、模型生成与实际消费、驱动和框架集成保留测试。共用断言写一次，数据库之间只分开驱动、建表差异和专有行为。生产 API、依赖和发布坐标保持不变。

## 哪些用例值得保留

判断标准是 **上游测试全通过时，本项目的哪种改动仍可能让这条断言失败**。能指到具体差异就保留最小回归。仅复测上游生成器或工具本身的行为交给上游。按断言判断，包名、文件名或是否访问真库都不能单独决定去留。

| 基线位置 | 核查结果与处理 |
| --- | --- |
| [SQL 测试](../jimmer-reactive-sql/src/test) | `2b095c9` 下 107 个 Java 源文件，与本地 Jimmer `7f8aec13a` 的 `project/jimmer-sql/src/test/java` 对照，73 个同路径，其中 55 个去掉导入和空白后相同。这些数字包括辅助类，只用于筛选。优先清理 DTO 文档、生成器及通用工具的重复断言。 |
| SQL 中已经分叉的用例 | 保留 `BinLogTest` 的响应式事件与失败原子性、`ReaderCacheTest` 的客户端隔离、查询计划、关联抓取、写入、行读取、取消和连接归还。即使同名，也要检查本地 ASM、JDK 21 和 Kotlin DSL 实际调用路径。 |
| Java 模型项目 | 原 `model-base` 只提供 `DocumentedBase`，已在 TR02 移除。`model` 从 262 个 Java 源文件、39 份 DTO、2 个 bundle 文件收敛到 241 个 Java 源文件和 5 份 DTO。TF02 继续清理没有消费者的关联实体和继承链，保留 87 个 Java 源文件。 |
| Kotlin 消费项目 | 原有 4 个 Kotlin 主源文件、`Book.dto`、18 个测试源文件分别迁到 Kotlin 适配模块的 `testFixtures` 与 `test`。Quarkus 和 Spring 的 Kotlin 测试复用生成模型。Quarkus 示例使用独立的 KSP 实体与 DTO。保留独立消费、编译反例、协程与真库执行。 |
| [SQL 共用夹具](../jimmer-reactive-sql/src/testFixtures) | 保留 `DatabaseTests`、`CacheLogTests`、`MySqlBookTests`、`ReactiveApiParity`、`TestCache` 等已有消费者的代码。模型随使用范围放置，只有单个模块使用的留在该模块。 |

## 构建和运行方式

选用 Gradle 自动识别的 [buildSrc](https://docs.gradle.org/current/userguide/sharing_build_logic_between_subprojects.html)，本仓库只需共享少量测试约定。无需再通过 `includeBuild` 引入 `build-logic`。数据库与驱动配对由使用方声明，版本取自 [libs.versions.toml](../gradle/libs.versions.toml)。优先由模块传入依赖，如构建逻辑自身需要版本目录才[显式导入同一份目录](https://docs.gradle.org/current/userguide/version_catalogs.html)。

### 按包组织测试

每个模块的 Java 和 Kotlin 测试分别放在 `src/test/java` 与 `src/test/kotlin`。例如 [R2DBC](../jimmer-reactive-r2dbc/src/test/java/io/github/flynndi/jimmer/reactive/r2dbc) 下，`postgres`、`mysql`、`mariadb`、`h2`、`sqlserver` 和 `oracle` 是同级包。模块内共享的基类和模型也放在 `src/test`。SQL、SQL Kotlin、Spring starter 和 Quarkus runtime 的跨模块夹具放在 `src/testFixtures`。

[Gradle 测试约定](../buildSrc/src/main/kotlin/DatabaseTests.kt) 从任务名去掉末尾的 `Test`，转为小写后匹配整个包名段。新用例放入现有包即可。比如 `mysqlTest` 运行 `mysql` 包，`mysqlDriverTest` 运行无需服务的 `mysqldriver` 包，`mysqlMariadbTest` 只运行 `mysqlmariadb` 包。默认 `test` 排除这些专用包，并依赖离线的驱动、Jackson 任务。每个任务使用同一份编译输出，分别生成报告。

驱动模块和 Spring 的测试编译时可以引用各自支持的驱动。执行时单库任务只加载目标驱动，Jackson 2 和 3 各自验证独立启动。Quarkus 沿用插件生成的共享测试应用，通过 `@TestProfile` 选择连接池。[依赖检查](../buildSrc/src/main/kotlin/CheckDatabaseDependencies.kt) 核对驱动隔离、生产依赖与发布元数据。

从仓库根目录运行。数据库使用 [NativeDatabases](../jimmer-reactive-sql/src/testFixtures/java/io/github/flynndi/jimmer/reactive/testing/NativeDatabases.java) 约定的本机端口和测试账号，Quarkus 的 [PG 双池](QUARKUS-TASKS.md#postgresql-真库测试) 还需要 `inventory` 库。测试会建表和清理数据，请使用专用测试库。显式指定的库不可用时直接失败。

下方 TR、TF、TB 验收记录保留各阶段当时的命令和计数。TI 起删除了 `-Prequire*` 开关，当前命令如下。

| 命令 | 应执行的范围 |
| --- | --- |
| `./gradlew test` | 无外部数据库即可运行的回归。含连接替身、计划、API 对齐、模型生成与编译探针。 |
| `./gradlew :jimmer-reactive-vertx:mysqlTest` | 只跑 Vert.x 的 MySQL 套件。 |
| `./gradlew mysqlTest` | 各模块只依赖 MySQL 的套件。同理有 `postgresTest`、`mariadbTest`、`sqlserverTest`、`oracleTest` 和内存 `h2Test`。H2 仅走 R2DBC。 |
| `./gradlew postgresMysqlTest` | 仅运行 Quarkus Java 的 PostgreSQL + MySQL 组合。 |
| `./gradlew mysqlMariadbTest` | 仅运行 Quarkus Java 的 MySQL + MariaDB 组合。 |
| `./gradlew integrationTest` | 聚合所有数据库套件、框架集成和跨库场景，同一用例在同一组合上只执行一次。Native 单独验收。 |

## 拆分任务

按顺序推进，每项可独立编译和验收。括号为每次 review 预计增删总行数，含测试、夹具、配置与移动。标有“分批”的条目在动手前按文件或方法拆为 `a/b/…` 并列出清单，单批超过 180 行继续拆。每批记录移除理由或迁移去向，以及对应的测试结果。移除项目时同步更新其构建引用、IDE 配置和文档链接。只在所有子项通过后勾选。

### TR · 删除重复上游测试

- [x] **TR01 记录现有覆盖**（40–70 行） 核对 `2b095c9` 的 JUnit XML、源码与任务归属，区分未发现、跳过、已执行。按模块、任务、类和方法比对，参数化用例保留各组输入和执行次数。评审只列变化项及理由。缺失报告按原任务补跑。
- [x] **TR02 移除文档继承样例**（105–130 行） 删除 `DtoDocumentationTest`、`DocumentedEntity.dto`、`DocumentedEntity` 和 `DocumentedBase`。`model` 改为直接依赖 SQL，移除 `model-base` 项目与 IDE 引用。干净构建 APT 模型并跑 SQL 测试。
- [x] **TR03 精简 DTO 与工具测试**（分批，每批 80–140 行） 分开处理 DTO 生成、序列化、元数据与集合工具。逐项对照上游测试和本地实现。纯上游断言与仅供其使用的输入一起清理。保留实际用于响应式 View、Input、Fetcher 或 JSON 转换的调用。
- [x] **TR04 收敛混合用例**（分批，每批 60–120 行） 先处理 `ReaderCacheTest`，再看 BinLog、事件、继承查询和弱连接。相同断言已有响应式路径覆盖时合并，保留不同的异常、冷启动和类路径条件。复跑对应的客户端测试。

#### TR 验收记录

**TR01 基线**　代码 `2b095c9`，计划 `9a71115`，对照本地 Jimmer `7f8aec13a`。以[上次全量命令](DATABASE-TASKS.md#框架与数据库验收)实际执行的任务为准。JUnit XML 共 1,443 项，零失败、零跳过。另有旧 `postgresTest` 的 23 项未计入。按模块、任务、类、方法或参数显示名和出现次数比对，未发现缺失报告。`DatabaseTests`、`CacheLogTests` 和 `MySqlBookTests` 的默认方法分别计入各具体测试类。

| 模块 | test | mysqlTest | mariadbTest | h2Test | sqlserverTest | oracleTest |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| SQL / 独立 Kotlin 消费端 | 438 / 35 | — | — | — | — | — |
| Vert.x | 380 | 48 | 22 | — | 16 | 17 |
| R2DBC | 77 | 28 | 24 | 19 | 21 | 18 |
| Spring starter Java / Kotlin | 130 / 23 | 6 / 1 | 3 / 1 | 2 / 1 | 2 / 1 | 2 / 1 |
| Spring 应用 Java / Kotlin | 1 / 1 | — | — | — | — | — |
| Quarkus deployment / Java / Kotlin | 16 / 82 / 27 | — | — | — | — | — |
| 合计 | 1,210 | 83 | 50 | 22 | 40 | 38 |

SQL 基线有 103 个测试类，399 个普通方法和 8 个参数化方法。后者实际执行 39 次。例如 `InListPaddingTest` 的两种查询各有 `false` 和 `true`，XML 显示名相同也按四次计。`InstantEnhancementDemo` 的两项也在基线内。

**TR02–TR04 变化**　下表只统计 SQL 模块的执行项。上游对应文件在 `project/jimmer-sql/src/test/java/org/babyfish/jimmer/sql` 下，沿用同包同名。测试输入随最后一个消费者移除。

| 批次 | 减少 | 上游覆盖与本项目保留的行为 |
| --- | ---: | --- |
| TR02 | 1 | `DtoDocumentationTest` 只验证跨模块属性文档。移除 `model-base` 后，模型工程直接依赖 SQL，干净重建通过 437 项。 |
| TR03a | 142 | `dto` 的 26 个类覆盖生成器、注解和 DTO 自身行为。含 `EmbeddedInputTest` 的 24 组参数。改由 [InsertColumnsTest](../jimmer-reactive-sql/src/test/java/org/babyfish/jimmer/sql/ast/impl/mutation/InsertColumnsTest.java) 验证动态输入未赋值时省略外键列、显式 null 时写入该列。 |
| TR03b | 9 | `json`、`RectTest`、`FlatTest` 的独立序列化与属性访问交给上游。保留响应式 View、嵌套抓取、元组和扁平投影的实际查询。至此通过 286 项。 |
| TR03c | 62 | 清理 `api`、`association/meta`、`model` 的独立测试，以及表达式、`InsertFromSelectRendererTest`、Fetcher 编译与元数据、`CoalesceTest`、`PrettySqlAppenderTest`。保留 MariaDB 锁语法、参数标记、查询计划、实际关联加载和保存失败转换。 |
| TR03d | 66 | `util` 的 17 个类复测生成、转换、集合、元数据和逻辑删除工具。保留客户端元数据策略、全局过滤和逻辑删除的响应式执行。干净重建通过 158 项。 |
| TR04a | 2 | [ReaderCacheTest](../jimmer-reactive-sql/src/test/java/org/babyfish/jimmer/sql/runtime/ReaderCacheTest.java) 移除旧生成器兼容和元数据自身检查。保留同客户端复用，验证不同客户端及同一实体的两个 View 彼此隔离。 |
| TR04b | 11 | `EntityEventTest` 手工构造事件的组合交给上游。在 [BinLogTest](../jimmer-reactive-sql/src/test/java/org/babyfish/jimmer/sql/binlog/BinLogTest.java) 的真实派发中检查未变值、改变值与缺列后显式置空。其余三项 BinLog 回归全部保留。 |
| TR04c | 5 | 清理 `cache` 的草稿反序列化、缓存模式和方法覆写判断。保留 `EntityRowsTest`、`PostgresDraftInterceptorTest` 和 `ReactiveCacheTest` 的草稿生命周期、缓存命中及取消回归。 |
| TR04d | 6 | 两个继承查询类只检查上游 Table 和 Fetcher。弱连接的字节码比较交给上游，JDK 21 下用 `PostgresBaseQueryTest` 和 `PostgresReactorSetTest` 验证递归连接的 Lambda 执行和重复订阅。最终通过 134 项。 |

**评审顺序**　先看以上三个改写用例和五份保留的 `.dto`，再按表中批次看纯删除。大文件可按 `9a71115` 的原始行号分段核对，每个数字为该段末行，最后一段读到文件结尾。

- TR03a　`InputModifierPropTest` 116、216，`NullityTest` 126、230，`PolymorphicDtoInputTest` 124、222，`Book.dto` 126、235、346。
- TR03b–TR03d　`FlatTest` 123，`InsertFromSelectRendererTest` 123、245、330，`MetadataTest` 107、205，`EntityManagerTest` 121，`MapsIdMetadataTest` 96。
- TR04b　`EntityEventTest` 102。

**复跑范围**　JDK 21 和临时 PostgreSQL 17.12，使用 [Quarkus 双库设置](QUARKUS-TASKS.md#postgresql-真库测试)。清空 Java 模型输出，执行 `./gradlew test --rerun -PrequirePostgres h2Test checkDatabaseDependencies spotlessCheck --no-build-cache --continue`。共 917 项通过，零失败、零跳过。`test` 895 项，`h2Test` 22 项。发布依赖和格式检查通过。

比基线减少 304 项 SQL 测试。MySQL、MariaDB、SQL Server、Oracle 四套专项共 211 项及 Quarkus 对应的 11 项本轮未启用。按各模块实际执行的任务核对，其他用例和参数组均无增减。未构建 Native Image。

### TF · 移出必要的模型与响应式回归

- [x] **TF01 验证 Java 生成路径**（70–110 行） 用一个独立实体和一个实际使用的 DTO 验证 SQL 的 `testFixturesAnnotationProcessor`、生成物消费和仅改 DTO 后的增量编译。上游 `JimmerProcessor` 根据输出目录识别 `test`，`jimmer.dto.dirs` 要求 `src/main/` 前缀。先验证仓库锁定的 APT 版本，不能假定 `src/testFixtures/dto` 会自动生效。必要时只给夹具编译任务指定合法的 DTO 输入目录，生产 JAR 不含这些文件。
- [x] **TF02 清理无消费者的模型**（分批，每批 80–140 行） 从保留的 Java、Kotlin 和框架调用反查 Table、Fetcher、Draft、DTO 及其依赖。分组清理未使用实体、DTO、bundle 和对应处理器依赖。用干净构建检查隐式关联与 `META-INF/jimmer/entities`，避免旧生成文件掩盖缺失。
- [x] **TF03 迁移共享 Java 模型**（分批，每批 80–140 行） 先迁 `DatabaseItem` 与 MySQL 的 `Book`，再迁关联模型和 DTO。共用的放入 SQL 现有夹具，私有的留在使用模块。核对 `DatabaseTests`、`CacheLogTests`、`KotlinJavaClientTest`、`EmployeeView` 和 `FlatTreeNode` 的实际消费。每次移动后检查生成类只有一个来源。
- [x] **TF04 移除 Java 模型工程**（40–80 行） SQL、Vert.x、R2DBC 和 Spring 去掉对 `model` 的直接依赖，移除 SQL 的 `testFixturesCompileOnly(model)`。不让夹具反向依赖 `test`。核对 Quarkus 实体扫描、Spring 无 Databind 启动和发布物中没有测试模型。
- [x] **TF05 验证 Kotlin 独立消费**（80–120 行） 先在 `jimmer-reactive-sql-kotlin` 验证用测试夹具共享 `Book` 和 `Book.dto`。实测 KSP、单改 DTO 重生成、Quarkus 测试应用主源码与 Spring 测试的可见性。复用独立的 Spring Kotlin 应用验证外部 KSP 编译。编译探针不得借助同模块 `internal` 可见性通过。若需复制模型或破坏独立编译，先保留原消费者并单列评审，不新增同用途空壳项目。
- [x] **TF06 迁移 Kotlin 回归**（分批，每批 70–130 行） 依次迁移模型消费与编译反例、DSL 和协程、PostgreSQL 测试。保留 `verifySqlClasspaths` 的编译与运行检查，确保 `AbstractTypedTable` 只由响应式 SQL 提供。切换两个框架的依赖，跑外部编译、Kotlin 真库和 Quarkus Kotlin 的 `quarkusIntTest`、`testNative`。
- [x] **TF07 移除旧目录**（50–100 行） TF05、TF06 通过后，删除剩余 Kotlin 项目和聚合目录。同步 `settings.gradle.kts`、构建脚本、`.idea/gradle.xml`、设计说明、任务链接和命令。核对 `./gradlew projects`、干净编译、类路径与发布检查。

#### TF 验收记录

**TF01、TF05 生成路径**　沿用官方 APT 和 KSP 0.12.6 的 DTO bundle 机制。两份 `META-INF/jimmer/dto-bundle.properties` 都放在夹具的 DTO 目录中。通过 [testFixturesAnnotationProcessor](../jimmer-reactive-sql/build.gradle.kts) 和 [kspTestFixtures](../jimmer-reactive-sql-kotlin/build.gradle.kts) 直接提供目录，生产源码不需要 DTO 占位目录。单独改 `TreeNode.dto` 和 `Book.dto`、生成临时投影再撤销，全程不执行 `clean`，两次增量编译分别验证新增和移除。

**TF02–TF04 Java**　按生成类引用、关联、继承和 DTO 依赖反查。241 个 Java 源文件留下 87 个，5 份 DTO 全部保留。共享模型沿用原包名。私有模型放在模块自己的包中，避免 APT 为同一包重复生成入口类。

| 批次 | 文件与评审要点 |
| --- | --- |
| TF02a–c | 移除无消费者的继承模型 64 个、`mapsid` 模型 17 个，其余 73 个包括旧元组、注解和已移除的测试输入。清理 Lombok 和 Bean Validation 依赖。 |
| TF03a–b | [共享 Java 模型](../jimmer-reactive-sql/src/testFixtures/java/org/babyfish/jimmer/sql/model) 46 个。先看 `DatabaseItem`、`mysql/Book` 和五份 [DTO](../jimmer-reactive-sql/src/testFixtures/dto)，再看 `Book`、`BookStore`、`filter/User` 解除校验和样例注解依赖。其他共享 Java 文件原样移动。 |
| TF03c–f | [SQL](../jimmer-reactive-sql/src/test/java/io/github/flynndi/jimmer/reactive/model) 4 个，[Vert.x](../jimmer-reactive-vertx/src/test/java/io/github/flynndi/jimmer/reactive/vertx/model) 30 个，[R2DBC](../jimmer-reactive-r2dbc/src/test/java/io/github/flynndi/jimmer/reactive/r2dbc/model) 2 个，[Spring](../jimmer-reactive-spring-boot/jimmer-reactive-spring-boot-starter/src/test/java/io/github/flynndi/jimmer/reactive/spring/model) 5 个。各模块仅在测试编译时使用 APT。 |
| TF04 | [Quarkus 扫描断言](../quarkus-jimmer-reactive/integration-tests-java/src/test/java/io/github/flynndi/jimmer/reactive/quarkus/it/config/DisabledExtensionTest.java) 确认应用能发现自己的 `Book`，不会发现共享的 `DatabaseItem`。Spring H2 套件启动成功，`dependencyInsight` 确认 `h2TestRuntimeClasspath` 不含 `jackson-databind`。 |

Quarkus 的 [TxEntry 和 ReadingMember](../quarkus-jimmer-reactive/runtime/src/testFixtures/java/io/github/flynndi/jimmer/reactive/quarkus/it/fixture) 由 Java 回归测试和 [单驱动命令行应用](../quarkus-jimmer-reactive/native-smoke) 共用。夹具 JAR 保留 APT 实体索引，供 Quarkus 发现模型。它不随扩展发布，也不进入 H2 示例的运行时类路径。其余七个回归模型保留在 [Java 测试源码](../quarkus-jimmer-reactive/integration-tests-java/src/test/java/io/github/flynndi/jimmer/reactive/quarkus/it/model)。

SQL 模块的 Java 夹具单独设置 `jimmer.buddy.ignoreResourceGeneration=true`，防止向应用注册测试实体。Jimmer 0.12.6 读取了这个参数，但未在 `@SupportedOptions` 声明，javac 会报告未识别选项。核对编译目录、夹具 JAR 和扫描结果均未引入共享实体索引。

**TF06a–c Kotlin**　4 个 Kotlin 源文件和 `Book.dto` 进入 [Kotlin 夹具](../jimmer-reactive-sql-kotlin/src/testFixtures)，18 个测试源文件进入 [Kotlin 测试](../jimmer-reactive-sql-kotlin/src/test)。先看 [外部编译反例](../jimmer-reactive-sql-kotlin/src/test/kotlin/io/github/flynndi/jimmer/reactive/kt/KotlinQueryCompilationTest.kt)，再看 DSL、协程与 PostgreSQL 测试。新增反例确认外部调用方不能使用 `internal` 构造器。TF 的干净构建由 `kspTest` 单独处理 `ReadingList`。后续重复构建发现索引会串入夹具，修复见 [TB 验收记录](#tb-验收记录)。Spring 独立应用仍自行运行 KSP。`verifySqlClasspaths` 检查三个源集的六条编译及运行类路径，`AbstractTypedTable` 只由响应式 SQL 提供。

**评审拆分**　纯移动可按原包名逐个文件比对。将删除与新增一起计数时，`Book.java`、`Medicine.java` 分别按前 50、40 行和余下部分评审。Kotlin 按每 60 行一段核对原文件和目标文件，除上述编译反例外内容相同。

**TF07 干净构建**　从 Gradle 和 IDEA 移除旧聚合工程和全部子项目。JDK 21 和临时 PostgreSQL 17.12，沿用 [Quarkus 双库设置](QUARKUS-TASKS.md#postgresql-真库测试)。首次全量构建遇到 Gradle 守护进程耗尽默认的 384 MiB 元空间，以下参数仅用于本次重跑。

```sh
./gradlew projects clean test --rerun -PrequirePostgres h2Test checkDatabaseDependencies spotlessCheck \
  --continue --no-build-cache --no-daemon --max-workers=4 \
  '-Dorg.gradle.jvmargs=-Xmx1536m -XX:MaxMetaspaceSize=1024m'
```

- `test` 896 项，`h2Test` 22 项，零失败、零跳过。将原 Kotlin 项目映射到 Kotlin 适配模块后，按任务、类、方法、参数组和次数比对，TR 的 917 项全部保留，新增 1 项编译反例。
- 7 个生产 JAR 和发布元数据均未带入夹具。两份 SQL 夹具的类与各模块测试输出没有重名。类路径、格式和 `git diff --check` 通过。
- 清空 Quarkus 构建输出后，用本机 GraalVM 25 重建 [Kotlin Native 冒烟程序](QUARKUS-TASKS.md#quarkus-native-image-冒烟)。确认打包输入仅含新的 Kotlin 夹具和生产 SQL 库，旧模型 JAR 已移除。`inventory` 上的 Mutiny、协程 KSP 查询通过，退出码为 0。
- 本轮未跑 MySQL、MariaDB、SQL Server、Oracle 专项和 Java Native 程序。

### TB · 收敛 Gradle 测试配置

- [x] **TB01 试点一个套件**（80–130 行） 在 `buildSrc` 建立最小的测试约定。先切换无需外部服务的 R2DBC H2，抽出 `R2dbcContractTestSupport` 中的 H2 入口，共享基类只编译一次。用 `./gradlew :jimmer-reactive-r2dbc:h2Test` 验证无 PostgreSQL 驱动、能发现继承的测试、`--tests` 可筛选。切换时同时取消该组合的旧注册，避免任务重名。
- [x] **TB02 移出依赖检查**（分批，每批 80–140 行） 保留 `checkDatabaseDependencies` 入口。分开验证套件运行类路径、生产运行依赖和 POM / Gradle Module Metadata。沿用同一份驱动声明、Kotlin 对上游 SQL 的排除、测试夹具不发布及 Oracle 驱动的 JDBC 例外。用错误驱动和缺失驱动各做一次本地失败验证。保持 `publishLibrary` 的发布职责。
- [x] **TB03 切换 R2DBC**（分批，每库 60–120 行） 依次切换 MySQL、MariaDB、SQL Server、Oracle 和 PostgreSQL。各套件只声明所需的 R2DBC 驱动。按库核对契约、绑定、连接释放与错误转换。确认 PG 不再由所有测试隐式继承。
- [x] **TB04 切换 Vert.x**（分批，每批 80–140 行） 先将 `VertxContractTestSupport` 中各驱动的建池代码移给对应套件，再逐库迁移，验证 APT 和测试资源。MySQL 与 MariaDB 共用驱动，分开连接和验收。`MySqlGeneratedKeysTest`、`PostgresParameterMarkersTest` 无需连接服务器，保留离线运行能力。若必须加载具体驱动，用对应套件的类路径单独验证，避免按类名前缀误筛。

#### TB 验收记录

**评审顺序**　先看 [测试套件约定](../buildSrc/src/main/kotlin/DatabaseTests.kt) 与两个模块的驱动声明，再看 [依赖检查](../buildSrc/src/main/kotlin/CheckDatabaseDependencies.kt)。两端的普通 `testRuntimeClasspath` 均无数据库驱动。TB 当时按库拆分 JVM Test Suite，现已[合并到标准测试目录](#按包组织测试)。真库任务关闭结果复用。根脚本从 288 行减到 180 行，保留 Spring 的过渡注册，TI04 再删除。

| 批次 | 变更与验证 |
| --- | --- |
| TB01 | [H2 入口](../jimmer-reactive-r2dbc/src/test/java/io/github/flynndi/jimmer/reactive/r2dbc/h2) 运行 19 项。用 `--tests '*H2ContractTest'` 单独选中全部 15 项继承契约。`dependencyInsight` 确认没有 `r2dbc-postgresql`。 |
| TB02a–b | `checkDatabaseDependencies` 检查 28 条测试运行类路径和 7 个生产库的运行依赖、POM、Gradle Module Metadata。用临时 init 脚本分别从 H2 套件排除驱动、改为只带 PG，两次都按预期失败，实际驱动分别为 `[]` 和 `[r2dbc-postgresql]`。恢复后通过。 |
| TB03a–e | [R2DBC](../jimmer-reactive-r2dbc/build.gradle.kts) 按 MySQL、MariaDB、SQL Server、Oracle、PostgreSQL 分批查看。保留 SPI 的建连和事务支持，`DocumentStorage` 供 H2 与 PG 共享，`PgArrayModel` 仅供 PG 用例使用。 |
| TB04a–e | [Vert.x](../jimmer-reactive-vertx/build.gradle.kts) 按建池、PG、MySQL 与 MariaDB、SQL Server、Oracle 分批查看。两个 MySQL 协议套件复用夹具，各自选库。共享、离线与 PG 的 APT 模型分包，生成的 `Tables` 等入口没有重名。 |
| TB04f | [可选驱动测试](../jimmer-reactive-vertx/src/test/java/io/github/flynndi/jimmer/reactive/vertx/OptionalPostgresDriverTest.java) 直接在缺少 PG 的类路径上运行。`test` 同时触发 `postgresDriverTest` 5 项、`mysqlDriverTest` 2 项、`oracleDriverTest` 1 项。三组只用驱动类型，无需服务器。 |

**增量构建回归**　同一模块有 `kspTest` 和 `kspTestFixtures` 时，Jimmer KSP 0.12.6 在重新生成夹具索引时会读取现有 `build/generated/ksp/test/resources/META-INF/jimmer/entities`。TF 首轮干净构建通过，第二轮把 `ReadingList` 写入夹具索引，Quarkus 启动时找不到这个仅在测试目录的类型。[Kotlin 构建](../jimmer-reactive-sql-kotlin/build.gradle.kts) 只对 `kspTestKotlin` 关闭索引生成，私有模型仍生成 Draft 和属性引用，`kspTestFixturesKotlin` 保留三个应用实体的索引。已构建过 TF 的工作区先执行一次 `./gradlew :jimmer-reactive-sql-kotlin:clean` 清理旧索引。

**按任务核对**　JDK 21。离线列包含上述 8 项。契约列是各库合计的子集。MySQL 8.4.13 和 MariaDB 11.4.14 关闭 `performance_schema`，使用普通 `test` 账号。其余使用 PostgreSQL 17.12、内存 H2、SQL Server 2022 Developer 和 Oracle 26ai Free。

| 模块 | 离线 | PG | MySQL | MariaDB | H2 | SQL Server | Oracle | 合计 | 其中共享契约 |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| R2DBC | 30 | 47 | 28 | 24 | 19 | 21 | 18 | 187 | 90 |
| Vert.x | 122 | 261 | 46 | 22 | — | 16 | 16 | 483 | 70 |

驱动模块共 670 项通过。原 Vert.x 的 MySQL 和 Oracle 专项各有 2 项和 1 项转入离线，按测试类和方法核对，没有跨套件重复。普通 `test` 不再因 `-PrequirePostgres` 加跑这两个模块的 PG 用例。在 TB 基线，Kotlin 与 Spring 的 PG 测试仍需该开关，Quarkus 使用[双库设置](QUARKUS-TASKS.md#postgresql-真库测试)。

```sh
./gradlew :jimmer-reactive-r2dbc:test :jimmer-reactive-vertx:test
./gradlew :jimmer-reactive-r2dbc:h2Test --tests '*H2ContractTest'
./gradlew :jimmer-reactive-vertx:mysqlDriverTest --tests '*MySqlGeneratedKeysTest'
./gradlew test --rerun -PrequirePostgres postgresTest h2Test checkDatabaseDependencies spotlessCheck
```

**复跑结果**　以 `170fcc5` 的 918 项为基线，按模块、任务、类、方法和参数组比对，PG 用例按新任务归属映射。原 918 项全部保留，新增 1 项 [Kotlin 实体扫描回归](../jimmer-reactive-sql-kotlin/src/test/kotlin/io/github/flynndi/jimmer/reactive/kt/model/KotlinBookModelTest.kt)。补跑两端 MySQL、MariaDB、SQL Server、Oracle 的 194 项，共 **1,113 项通过，零失败、零跳过**，其中 61 项是共享的 `cacheLog*` 契约。重复执行只计一次。未启用 Spring 和 Quarkus 的这四种外部数据库专项。

强制重跑 `kspTestFixturesKotlin` 后，编译输出与 Kotlin 夹具 JAR 的索引都仅含 `Book`、`BookStore`、`TreeNode`，私有 `ReadingListDraft` 仍能生成。用 GraalVM 25 重新构建 [Kotlin Native 程序](QUARKUS-TASKS.md#quarkus-native-image-冒烟)，在 `inventory` 上执行 Mutiny 和协程查询，退出码为 0。全仓 `spotlessCheck`、`checkDatabaseDependencies`、`git diff --check` 通过。

### TI · 框架与全量验收

- [x] **TI01 Spring Java**（分批，每批 70–130 行） 将 `R2dbcStarterTest` 的离线自动配置与 PG 真库方法拆开，各库复用 `SpringClientTestSupport`。保留无 PG、无 Databind、仅 Jackson 2 或 3 的独立启动条件。Java 和 Kotlin 示例应用共用的 WebFlux HTTP 测试独立执行，保留 Native 的单驱动选择。
- [x] **TI02 Spring Kotlin 与核心 Kotlin**（分批，每批 60–120 行） 将 `ReactorKDatabaseTest` 的具体实现分到对应套件，保留共享逻辑和 KSP 模型，沿用 Spring Boot BOM。核心挂起查询、保存与取消的 PG 真库用例归入 `postgresTest`，编译反例可离线执行。
- [x] **TI03 Quarkus**（分批，每批 80–140 行） 先用一个 `@QuarkusTest` 验证自定义套件能否完成增强、加载配置与 CDI 注入，再迁 Java 和 Kotlin。保留 `@TestProfile`、原生构建和数据源限定符。PG + MySQL、MySQL + MariaDB 的跨库测试独立运行，PG 双池仍验证缓存分区。若插件只支持原有测试任务，优先保留框架入口，单列差异，避免仿写 Quarkus 启动过程。
- [x] **TI04 清理根脚本**（70–120 行） 删除 Spring 过渡期的 `registerDatabaseTest`、`registerIsolatedDatabaseTest`、按前缀排除类和重复的数据库标签。全局 `testDrivers` 已在 TB02 移除。根项目只聚合任务，模块声明使用的套件。真库任务不复用旧结果，离线任务保留正常增量检查。用 `--dry-run` 和实际报告分别核对任务图及发现结果。
- [x] **TI05 汇总命令**（50–90 行） 汇总各套件和跨库测试，确认不启动无关数据库。继续使用 `NativeDatabases` 的本地测试库约定，显式指定的数据库不可用时测试应失败。接入新命令后再去掉已替代的 `-Prequire*` 开关。更新文档中当前可执行的命令，历史验收结果注明对应基线。
- [x] **TI06 最终验收**（40–80 行记录） JDK 21 干净构建，先在无外部数据库的环境跑 `test`，再逐库和聚合跑集成。执行 `checkDatabaseDependencies`、`spotlessCheck` 和 `git diff --check`。检查生产 JAR 与发布元数据。受影响的 Native 示例单独记录构建和启动结果。

#### TI 验收记录

**评审顺序**　以 `1524298` 为起点。98 个同名迁移的 Java 和 Kotlin 文件中，82 个内容未变。重点查看拆开的方法、共享夹具和运行类路径。

| 批次 | 迁移去向与验证重点 |
| --- | --- |
| TI01a | [离线自动配置](../jimmer-reactive-spring-boot/jimmer-reactive-spring-boot-starter/src/test/java/io/github/flynndi/jimmer/reactive/spring/autoconfigure/JimmerReactiveAutoConfigurationTest.java) 使用连接替身，保留空批次零借用。带 PG 驱动的两项 Boot 启动检查移入 [postgresDriverTest](../jimmer-reactive-spring-boot/jimmer-reactive-spring-boot-starter/src/test/java/io/github/flynndi/jimmer/reactive/spring/postgresdriver)，其余三个原 `R2dbcStarterTest` 真库方法在 `PostgresStarterTest`。 |
| TI01b | [Spring 夹具](../jimmer-reactive-spring-boot/jimmer-reactive-spring-boot-starter/src/testFixtures) 复用连接探针、上下文和缓存断言。按 [六库配置](../jimmer-reactive-spring-boot/build.gradle.kts) 分别核对 Java 与 Kotlin 套件。starter 的 H2 和 MySQL 启动不带 PG 和 Databind。 |
| TI01c | [Jackson 2](../jimmer-reactive-spring-boot/jimmer-reactive-spring-boot-starter/src/test/java/io/github/flynndi/jimmer/reactive/spring/jackson2) 和 [Jackson 3](../jimmer-reactive-spring-boot/jimmer-reactive-spring-boot-starter/src/test/java/io/github/flynndi/jimmer/reactive/spring/jackson3) 各自启动，断言另一代缺席。注册应用 Mapper 后验证属性命名、往返转换与零借用。默认测试中 APT 生成的逻辑删除默认值和缓存日志序列化仍需要 Databind。 |
| TI01d | starter 的 `testFixtures` 提供 [H2 WebFlux 断言](../jimmer-reactive-spring-boot/jimmer-reactive-spring-boot-starter/src/testFixtures/java/io/github/flynndi/jimmer/reactive/spring/AbstractBookWebFluxTest.java) 和 [PostgreSQL 事务断言](../jimmer-reactive-spring-boot/jimmer-reactive-spring-boot-starter/src/testFixtures/java/io/github/flynndi/jimmer/reactive/spring/AbstractPostgresWebFluxTest.java)。Java 和 Kotlin 应用在各自 `src/test` 的 `spring.h2` 和 `spring.postgres.controller` 包中继承对应夹具。示例应用驱动与测试套件隔离。 |
| TI02a | [ReactorKDatabaseTest](../jimmer-reactive-spring-boot/integration-tests-kotlin/src/test/kotlin/io/github/flynndi/jimmer/reactive/spring/support/ReactorKDatabaseTest.kt) 用一份事务回滚断言覆盖六个库，使用 Spring Boot BOM 与 KSP 模型。 |
| TI02b | [核心 Kotlin](../jimmer-reactive-sql-kotlin/build.gradle.kts) 把 15 项真库测试分到 PG，22 项离线检查保留编译反例。`verifySqlClasspaths` 检查统一的测试编译类路径和独立的 PG 运行类路径。 |
| TI03a | 先以 `DefaultDialectTest` 验证 PG 任务能增强、注入并执行分页查询。再用 `ClientCallbacksTest` 和 `MultipleDataSourcesTest` 核查配置覆盖、CDI 生产方法和两个真实库。 |
| TI03b–c | [Java](../quarkus-jimmer-reactive/integration-tests-java/src) 和 [Kotlin](../quarkus-jimmer-reactive/integration-tests-kotlin/src) 各自复用 Quarkus 插件从 `testRuntimeClasspath` 增强的一份应用模型。驱动扩展在测试应用中共存，`@TestProfile` 指定本轮使用的池。共享 CDI 类型留在 `test` 输出中。Kotlin 类路径断言移入 `KotlinClasspathTest`，避免仅检查依赖也执行删表。 |
| TI04–05 | [根脚本](../build.gradle.kts) 从 180 行减到 113 行。由 [套件约定](../buildSrc/src/main/kotlin/DatabaseTests.kt) 接入离线或集成入口。移除按测试类前缀筛选和数据库标签。 |

**TI06 · JDK 21 验收**

1. 未启动外部数据库时执行 `./gradlew clean test --no-build-cache checkDatabaseDependencies spotlessCheck`。普通 `test` 392 项，独立离线套件 12 项。H2 另跑。PG 关闭时点名 `PostgresContractTest.cacheLogRemovesOnlyTheNoOpMarkerAndKeepsIncompleteChanges`，得到 5432 端口拒绝连接，Gradle 失败。启动 PG 后同一用例通过。
2. `--dry-run` 核对 `test`、`mysqlTest` 和 `integrationTest`。`test` 不调真库，`mysqlTest` 只选中五个单库任务。`integrationTest` 包含 34 个单库与 2 个跨库任务。每次执行真库任务都重新运行，保留离线任务的增量检查。
3. 单库分别执行，再用 `./gradlew integrationTest` 核对聚合发现结果。MySQL 8.4.13 与 MariaDB 11.4.14 的 `@@performance_schema` 均为 0，应用使用普通 `test` 账号。Quarkus Java 单列两组跨库用例，避免计入某个单库。H2 仅使用 R2DBC。
4. 检查七个生产库的 JAR、POM 与 Gradle Module Metadata。生产 JAR 含项目 LICENSE 和 NOTICE，无测试模型或测试夹具。运行依赖和发布元数据通过 `checkDatabaseDependencies`。另以 `-Pnative -PnativeDatabase=mysql` 重跑依赖检查，WebFlux 的 PG 套件使用单一 PG 驱动。

| 模块 | 离线 | PG | MySQL | MariaDB | H2 | SQL Server | Oracle | 跨库 | 合计 |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| SQL | 134 | — | — | — | — | — | — | — | 134 |
| SQL Kotlin | 22 | 15 | — | — | — | — | — | — | 37 |
| R2DBC | 30 | 47 | 28 | 24 | 19 | 21 | 18 | — | 187 |
| Vert.x | 122 | 261 | 46 | 22 | — | 16 | 16 | — | 483 |
| Spring Java | 59 | 73 | 6 | 3 | 2 | 2 | 2 | — | 147 |
| Spring Kotlin | 2 | 21 | 1 | 1 | 1 | 1 | 1 | — | 28 |
| WebFlux 两个示例 | — | 2 | — | — | — | — | — | — | 2 |
| Quarkus deployment | 16 | — | — | — | — | — | — | — | 16 |
| Quarkus Java | 11 | 64 | — | — | — | 1 | 1 | 5 | 82 |
| Quarkus Kotlin | 8 | 15 | 1 | 1 | — | 1 | 1 | — | 27 |
| 合计 | 404 | 498 | 82 | 51 | 22 | 42 | 39 | 5 | 1,143 |

**与 TC09 对照**　逐项比较模块、测试类、方法或参数组显示名及出现次数。对 Kotlin 模块和拆分后的方法按迁移去向映射。原 1,443 项减去 [TR 的 304 项](#tr-验收记录)，增加 TF 的外部编译反例、TB 的 KSP 扫描回归和 TI 的两项 Jackson 独立启动，合计 **1,143 项通过，零失败、零跳过**。其中 404 项离线，739 项集成。

- 单库合计 734 项。聚合只增加 PG + MySQL 的 3 项和 MySQL + MariaDB 的 2 项。实际执行的 36 个集成任务与任务图一致，全部重新执行。无跨套件重复。TI 验收时，两个 WebFlux 示例与 Quarkus runtime 的普通 `test` 无源码，前两者由 PG 套件验证，后者由 deployment 与两个消费模块验证。
- R2DBC 六库和 Vert.x 五库保留 160 项共享契约，含 61 项 `cacheLog*`。Spring 六库、Quarkus 五库的事务缓存用例各执行一次，验证提交、回滚和刷新。以上均已包含在总数内。
- `checkDatabaseDependencies`、`spotlessCheck` 和 `git diff --check` 通过。根脚本减少 67 行，计入 `buildSrc` 与各模块脚本后构建代码合计减少 33 行。

**TI 阶段的 Native 示例**　使用 GraalVM 25 在 macOS arm64 重新构建并启动四个程序。此次执行使用 PostgreSQL 17.12，其他数据库的逐库 Native 结果保留在 [DA 历史记录](DATABASE-TASKS.md#逐库验收)。

| 入口 | 启动与执行结果 |
| --- | --- |
| [Quarkus Java](QUARKUS-TASKS.md#quarkus-native-image-冒烟) | 仅加载 PG 客户端。APT 查询、实体与关联回滚通过，退出码 0。 |
| [Quarkus Kotlin](QUARKUS-TASKS.md#quarkus-native-image-冒烟) | 仅加载 PG 客户端。Mutiny 和协程在 `inventory` 读取 KSP 实体与投影，退出码 0。 |
| [Spring Java 和 Kotlin](SPRING-BOOT-DESIGN.md#原生验收) | 分别使用空表运行 WebFlux。两轮 HTTP 状态均为 404、200、200、409、404，查库均只保留 ID 1、书名 Jimmer。 |

## 完成条件

1. 清理前以 [TC09 的 1,443 项](DATABASE-TASKS.md#框架与数据库验收) 为对照。只统计本轮实际执行的任务，不叠加旧的 `postgresTest` 报告。删除与合并需列明上游对应行为或保留用例。纯移动不得出现未解释的减少、重复、跳过或空套件。
2. 逐项核对 R2DBC 六库、Vert.x 五库的共用契约（基线 160 项，其中 61 项 `cacheLog*`）。Spring 六库与 Quarkus 五库各自验证提交、回滚和刷新。保留 MySQL、MariaDB 关闭 `performance_schema` 时的受限账号验收。
3. 生产依赖与发布物不包含测试模型、夹具或测试驱动。新增一个数据库只需声明驱动、提供该库的测试入口与专属断言，根脚本不再识别测试类名。

### 按包迁移验收

以 `96f489c` 为基线，9 个模块合并 42 个自定义测试源集，移回 3 个仅限模块内部使用的夹具源集。IDEA 导入模块数从 98 减到 53。原有的按库任务继续可用。

- [x] 在未启动测试库时执行 `./gradlew clean test checkDatabaseDependencies spotlessCheck --no-build-cache`。404 项离线测试全部通过。当时 WebFlux 两个示例仅有 PostgreSQL 测试，默认 `test` 显示 `NO-SOURCE`。
- [x] 执行 `./gradlew integrationTest`，34 个单库任务与 2 个跨库任务共通过 739 项。按包名迁移规则逐项对比 JUnit XML，模块、任务、类、方法或参数显示名和出现次数均与上表一致。无遗漏、新增重复或跳过。
- [x] 通过 `./gradlew :jimmer-reactive-r2dbc:h2Test --tests '*H2ContractTest'` 单选 15 项继承契约。`mysqlTest --dry-run` 只选中 5 个 MySQL 任务。`-Pnative -PnativeDatabase=mysql checkDatabaseDependencies` 验证 WebFlux 的 PG 测试类路径保持隔离。
