# Jimmer Reactive 核心与 Quarkus 架构设计

2026 年 12 月 9 日 · 设计基线 · Jimmer 0.12.6 / Quarkus 4.0.1

**本项目只提供响应式 Jimmer。** Java 应用从 `ReactiveJSqlClient` 进入，使用框架提供的连接池和事务。需要阻塞式 JDBC 的应用继续使用官方 `org.babyfish.jimmer:jimmer-sql` 和 `JSqlClient`。查询与保存的验收以响应式 API 和数据库中的可观察结果为准。

[设计决策](#设计决策) · [模块与发布](#模块与发布) · [Kotlin 兼容计划](#kotlin-兼容计划) · [独立客户端与执行边界](#独立客户端与执行边界) · [查询与保存](#查询与保存) · [事务契约](#事务契约) · [Quarkus 接入](#quarkus-接入) · [实验记录](#实验记录) · [实施与验收](#实施与验收)

开发从 [核心与 Quarkus 任务清单](QUARKUS-TASKS.md) 开始。每项列出预计变更行数、改动范围和可验证的结果。Spring 路线单列 [WebFlux 任务清单](SPRING-BOOT-TASKS.md) 和 [Spring Boot 接入设计](SPRING-BOOT-DESIGN.md)。

## 设计决策

| 事项 | 采用的方案 | 实现约束 |
| --- | --- | --- |
| 上游复用 | 保留官方生成模型所依赖的包与签名，优先复用 Table、Fetcher、AST、方言、映射与保存规则 | Java APT 和 Kotlin KSP 消费端分别检查模型与 SQL 类的来源。Kotlin 查询 DSL 按场景验收 |
| API | `ReactiveJSqlClient`、`ReactiveEntities` 和响应式命令提供用户入口，单结果操作返回 `CompletionStage`，流式查询返回 `Flow.Publisher` | 客户端的构建、查询、关联加载及保存路径只通过响应式连接访问数据库 |
| 执行与驱动 | 核心只依赖 JDK 异步类型，驱动由 Vert.x 与 R2DBC 模块接入 | PostgreSQL 优先。核心不依赖 Vert.x、Mutiny、Reactor、Quarkus 或 Spring |
| 事务 | 框架控制事务边界。写入是否要求事务沿用 Jimmer 配置 | 一次操作复用同一连接，级联保存不自动开启事务 |
| 框架集成 | 现有 `quarkus-jimmer` 继续负责 JDBC。独立的 `quarkus-jimmer-reactive` 负责按库注入、框架事务、Mutiny 客户端和协程接入 | 两条扩展依赖路径分别验收。首版暂不承诺两个扩展可以同时安装 |
| 验证顺序 | 用 APT 生成模型，从 Java 响应式入口验证基础查询，再验证 Fetcher 和级联保存 | 先确认跨多条 SQL 的状态和事务语义，再扩展 API 覆盖面 |

这一决策从第一条查询起生效。`executeAsync(executor)` 已完成[对照实验](#executeasync-入口验证)，仅保留为设计取舍的证据，不作为公开 API 或后续开发路线。

### 设计约束 · 优先复用 Jimmer 的类与接口

为了让已有 Jimmer 用户沿用熟悉的类型、DSL 写法和查询行为，每项新功能都应先检查上游是否已有语义相符的类、接口或扩展点。公共 API 优先接收原生 Table、Predicate、Fetcher、View 等类型。只构造查询的接口可以直接继承，例如响应式根查询继承 `MutableQuery`，已有接收该接口的业务方法即可用于两种客户端。链式方法保留响应式返回类型。

**每轮任务都要核对上游实现。** 从公开入口追到实际执行，先确认能直接复用的类型、接口和方法。需要适配时，优先沿用上游的职责划分、方法名和内部类归属。只有一处使用的私有实现留在所属类内。遇到契约不兼容时，在该轮评审说明中写明具体原因、保留的上游行为及验证用例。[每轮设计检查](QUARKUS-TASKS.md#每轮设计检查)

**项目自身的 API 以当前设计为准。** 新项目开发期间，调整接口或默认值时同步更新调用方和测试，删除仅用于兼容早期设计的别名、过渡逻辑和升级说明。

**上游兼容的默认范围是模型生成。** 官方 Java APT 覆盖实体、Draft、Table、Fetcher 和使用到的 DTO。官方 KSP 在独立 Kotlin 消费模块中生成实体的 Draft、属性表达式和 Fetcher DSL。生成物依赖的包名、类型及方法签名需要保留。复用官方预编译 Kotlin DSL 时，也需要保留已接入的查询与表达式实际调用的 JVM 签名。上游 JDBC 测试可以帮助理解预期行为；本项目将相关断言写到响应式用例中，独立决定内部类、方法签名和执行流程。

复用以行为和类型契约兼容为前提。遇到同步返回值、显式 JDBC 连接、依赖当前线程的草稿上下文，或必须等待上一条 SQL 才能安排下一步的操作，可以采用独立的响应式接口与实现。连接借还、取消和外部事务都按响应式连接的真实生命周期处理。

**Kotlin 业务 API 以 JDBC 版 Jimmer 的调用体验为设计目标。** 以同一段 Kotlin 业务代码能否复用查询条件、投影、命令配置和结果访问方式作为验收标准。异步执行通过协程、Quarkus 的 Uni 或 [Spring 的 Mono](SPRING-BOOT-DESIGN.md#kotlin-客户端与协程) 表达。[Kotlin 调用体验的设计约束](#kotlin-调用体验的设计约束)

### 命名与源码边界

从上游同步类型派生出响应式接口或实现时，使用 `Reactive` 加**完整上游类型名**。对应实现保留 `Impl` 后缀。例如 `JSqlClient → ReactiveJSqlClient`、`Entities → ReactiveEntities → ReactiveEntitiesImpl`、`SimpleEntitySaveCommand → ReactiveSimpleEntitySaveCommand`。内部运行时接口 `ReactiveJSqlClientImplementor` 继承本项目的 `ReactiveJSqlClient`。旧名 `JSqlClientImplementor` 仅用于链接官方预编译 Kotlin DSL。Kotlin 协程入口名为 `ReactiveKSqlClient`。原生 Table、Fetcher、保存结果、枚举及只做 SQL 准备的辅助类保留原名。[Kotlin DSL 的二进制兼容性](#kotlin-dsl-的二进制兼容性)

| Review 时跟踪的路径 | 可以复用的部分 | 此项目负责的部分 |
| --- | --- | --- |
| [Client](../jimmer-reactive-sql/src/main/java/io/github/flynndi/jimmer/reactive/ReactiveJSqlClient.java) → [实体入口](../jimmer-reactive-sql/src/main/java/io/github/flynndi/jimmer/reactive/ReactiveEntities.java) | 实体、View、Fetcher、ID 规则及根过滤语义 | `getEntities()` 返回当前连接作用域的实体操作。客户端的按 ID 查询、`saveCommand` 和显式模式 `save` 委托给它 |
| [内部运行时契约](../jimmer-reactive-sql/src/main/java/org/babyfish/jimmer/sql/runtime/ReactiveJSqlClientImplementor.java) → [Client 实现](../jimmer-reactive-sql/src/main/java/io/github/flynndi/jimmer/reactive/impl/ReactiveJSqlClientImpl.java) | 实体元数据、方言、过滤器、标量转换与 AST 构造 | 内部接口继承公开的 `ReactiveJSqlClient`，同一个实现同时提供业务入口和 SQL 运行时服务 |
| [按 ID 加载](../jimmer-reactive-sql/src/main/java/io/github/flynndi/jimmer/reactive/impl/ReactiveEntitiesImpl.java) | ID 类型、去重、View 投影和查询构造 | 实体入口负责作用域检查、空输入、根过滤规则和结果基数 |
| [单实体保存](../jimmer-reactive-sql/src/main/java/io/github/flynndi/jimmer/reactive/impl/ReactiveSimpleEntitySaveCommandImpl.java) → `InsertPlan` | `SaveMode`、`AssociatedSaveMode`、`SimpleSaveResult`、字段元数据和 SQL 计划 | 命令持有自己的配置快照，使用同一条响应式连接检查事务、等待生成主键、串行写入 |
| [关联表写入](../jimmer-reactive-sql/src/main/java/io/github/flynndi/jimmer/reactive/impl/ReactiveMiddleTableOperator.java) | `AssociationType`、`ValueGetter`、`ComparisonPredicates`、`JoinTableFilters` 和 `Dialect.UpsertContext` | 沿用 `MiddleTableOperator` 的 `connect`、`connectIfNecessary`、`disconnect` 和 `disconnectExcept` 分工。私有 `UpsertContextImpl` 向方言提供多行参数，执行交给当前响应式连接 |
| Reader、Dialect、Filter 和回调 | 已取回的行可用内存 `ResultSet` 适配器交给原生 Reader。可继续使用不访问数据库的值转换 | 需要 JDBC Connection 的钩子、可取回同步 Client 的回调及依赖 JDBC 缓存加载的功能，各自在开放前验证。静态行适配器按索引读取已物化的值，访问 JDBC Statement 会明确失败 |

公开入口 `ReactiveJSqlClient` 供应用注入。内部 AST、Fetcher 和 Reader 通过它的子接口 `ReactiveJSqlClientImplementor` 访问方言、实体映射和过滤规则。Builder 创建一个 `ReactiveJSqlClientImpl`。内部查询计划由 `MutableRootQueryImpl.forTable(client, table)` 构造，公开的 `createQuery(table)` 始终返回响应式 DSL。绑定外部连接时，回调获得该实现的另一个实例。两个实例复用同一份私有 `Metadata`、连接管理器和执行器。每个实例有自己的实体入口，回调实例另外持有本次回调的连接绑定。

上游 JDBC 运行时、其回归套件和独立 JDBC 对照进程均在本项目的维护范围之外。每个执行抽象都应有响应式生产调用方。例如，Vert.x 返回一批行后，Jimmer 的 Reader 直接读取内存视图。关联加载和 DTO 转换完成后才调用自定义 Tuple 映射器。[行读取](../jimmer-reactive-sql/src/main/java/org/babyfish/jimmer/sql/runtime/Readers.java) · [结果映射](../jimmer-reactive-sql/src/main/java/io/github/flynndi/jimmer/reactive/impl/QueryRows.java)

普通全局过滤器与可缓存过滤器的查询谓词都参与 SQL 渲染。框架负责初始化自定义过滤器依赖的应用状态。

从查询准备到保存，改动涉及运行时类型、实体与命令的归属、测试类路径和发布产物。仅替换底层 `execute` 会漏掉建 Client、发第二条 SQL 及回调泄漏这三条路径。[分组检查和验收命令](QUARKUS-TASKS.md#验收方法)

## 模块与发布

### 模块边界和命名

`jimmer-reactive-sql` 提供 Java 响应式客户端和 ORM 实现，`jimmer-reactive-vertx` 提供驱动适配。可选的 `jimmer-reactive-sql-kotlin` 提供 Kotlin 查询 DSL 和协程入口。官方 `org.babyfish.jimmer:jimmer-core` 是 SQL 模块的外部依赖，负责不可变模型、Draft 和元数据基础设施。根项目统一设置 `io.github.flynndi` 与 `0.1.0-preview`，外部依赖由版本目录管理。[项目定义](../settings.gradle.kts) · [根构建](../build.gradle.kts) · [版本目录](../gradle/libs.versions.toml)

迁移基线取自本地 Jimmer 的 `7f8aec13a`，另从 `540f1cfbd` 引入 `MariaDbDialect` 和对应测试。迁入时的生产 Java、Kotlin 源码已与官方 0.12.6 源码包逐文件核对。ANTLR 解析器在构建时生成。

JDK 21 兼容性改动位于 [AbstractWeakJoinLambdaFactory](../jimmer-reactive-sql/src/main/java/org/babyfish/jimmer/sql/ast/impl/table/AbstractWeakJoinLambdaFactory.java)。读取弱连接 Lambda 所在类时，使用 Jimmer 内置的 ASM 9 访问接口处理 `NestMembers` 等属性。同步上游时保留此改动，直到上游提供等效支持。

根目录 `jimmer-reactive/` 是 Gradle 聚合项目（路径 `:`）。公开的 `io.github.flynndi.jimmer.reactive` API、其实现和生成模型使用的 `org.babyfish.jimmer.sql` 类型，都随 `jimmer-reactive-sql` 发布。现有 Java import 可沿用。

所有主模块和测试辅助模块统一使用 JDK 21 工具链。运行 `./gradlew build` 构建工程，`./gradlew :jimmer-reactive-sql:test` 验证 SQL 规则、客户端与连接作用域，`./gradlew :jimmer-reactive-vertx:test` 验证适配器。需要使用 PostgreSQL 的测试见[真库运行方式](QUARKUS-TASKS.md#postgresql-真库测试)。

| Gradle 子项目 | 发布 artifactId | Java 包前缀 | 职责 |
| --- | --- | --- | --- |
| `jimmer-reactive-sql` | `jimmer-reactive-sql` | `io.github.flynndi.jimmer.reactive`、`org.babyfish.jimmer.sql` | Java 客户端、实体与命令、异步调度、连接作用域、查询准备、映射和生成模型所需的类型 |
| `jimmer-reactive-sql-kotlin` | `jimmer-reactive-sql-kotlin` | `io.github.flynndi.jimmer.reactive.kt` | 用 KSP 模型、官方 Kotlin 表达式和协程执行响应式查询 |
| `jimmer-reactive-vertx` | `jimmer-reactive-vertx` | `io.github.flynndi.jimmer.reactive.vertx` | 适配 Vert.x SQL Client 的连接、参数、结果行、批处理和数据库错误 |
| `jimmer-reactive-r2dbc` | `jimmer-reactive-r2dbc` | `io.github.flynndi.jimmer.reactive.r2dbc` | 已接通 PostgreSQL 单连接查询、写入和返回主键，见 [R2DBC 适配](SPRING-BOOT-DESIGN.md#r2dbc-驱动适配) |
| `:jimmer-reactive-spring-boot:jimmer-reactive-spring-boot-starter` | `jimmer-reactive-spring-boot-starter` | `io.github.flynndi.jimmer.reactive.spring` | 提供 Reactor Java 与 Kotlin 客户端、Spring 事务和自动配置，见 [Spring 模块结构](SPRING-BOOT-DESIGN.md#模块和命名) |
| `:quarkus-jimmer-reactive:runtime` | `quarkus-jimmer-reactive` | `io.github.flynndi.jimmer.reactive.quarkus` | 应用直接引入的扩展，提供 Mutiny 客户端与 CDI 集成 |
| `:quarkus-jimmer-reactive:deployment` | `quarkus-jimmer-reactive-deployment` | `io.github.flynndi.jimmer.reactive.quarkus.deployment` | Quarkus 按扩展描述符自动解析的构建期处理器 |

驱动模块沿用短名，具体数据库驱动由应用或框架选择。同仓的 `quarkus-jimmer-reactive` 扩展发布 runtime 和 deployment。Java 示例 `integration-tests-java`、Kotlin 消费端 `integration-tests-kotlin` 和单驱动验收程序 [native-smoke](../quarkus-jimmer-reactive/native-smoke) 仅用于本地开发与测试。扩展在 runtime 模块的 `io.github.flynndi.jimmer.reactive.quarkus` 包公开 Mutiny 客户端、DSL 和协程扩展函数 `ReactiveKSqlClient.uni`，`.quarkus.runtime` 子包负责配置、CDI 客户端创建和事务接入。下图箭头从使用方指向依赖项。

```mermaid
flowchart BT
    sql["jimmer-reactive-sql"] --> core["官方 jimmer-core"]
    kt["jimmer-reactive-sql-kotlin"] --> sql
    kt --> ksql["官方 jimmer-sql-kotlin（排除 jimmer-sql）"]
    adapter["jimmer-reactive-vertx"] --> sql
    adapter --> vertx["Vert.x SQL Client"]
    ext["Quarkus 扩展 quarkus-jimmer-reactive"] --> adapter
    ext -. Kotlin 模式由应用提供 .-> kt
    ext --> tx["Quarkus Reactive Transactions"]
    ext --> ds["Quarkus Reactive DataSource"]
    starter["jimmer-reactive-spring-boot-starter"] --> r2dbc["jimmer-reactive-r2dbc"]
    starter --> bootds["Spring Boot R2DBC Starter"]
    starter --> reactor["Reactor Core"]
    r2dbc --> sql
    r2dbc --> spi["R2DBC SPI"]
    r2dbc --> reactor
    jdbc["现有项目 quarkus-jimmer"] --> official["官方 jimmer-sql"]
    official --> core
```

### 格式化与发布

根目录使用 JDK 21。`./gradlew spotlessApply` 统一格式化 Java、Kotlin 和 Gradle Kotlin DSL，`./gradlew spotlessCheck` 只检查。Java 采用 [Eclipse 配置](../gradle/formatting/eclipse-format.xml)，Kotlin 采用 ktfmt Kotlinlang 风格，统一使用四个空格缩进和 128 列行宽。生成目录不参与格式化。

[根构建脚本](../build.gradle.kts) 只为上表七个模块配置 Vanniktech。聚合项目、测试模型和示例应用都不单独发布。[项目属性](../gradle.properties) 定义 `GROUP_ID`、`VERSION` 和公共 POM 元数据。发布插件版本由[版本目录](../gradle/libs.versions.toml)管理。构建使用本机 `~/.gradle/gradle.properties` 中的 `signing.keyId`、`signing.password` 和 `signing.secretKeyRingFile` 签名。远端凭据 `mavenCentralUsername`、`mavenCentralPassword` 也放在用户级配置或 CI 密钥中。

在临时本地仓库验证二进制、源码、Javadoc、POM、Gradle 模块元数据和签名，可在根目录运行以下命令。

```sh
repo=$(mktemp -d)
./gradlew -Dmaven.repo.local="$repo" publishToMavenLocal
ls "$repo/io/github/flynndi"
```

`./gradlew publishToMavenCentral` 会上传到 Central Portal，默认保留手动发布步骤。上传前核对版本，可通过 `-PVERSION=...` 覆盖默认值。普通 `build`、`check`、本地发布和 Git 推送都不会上传到 Central。

### SQL 模块的依赖边界

`jimmer-reactive-sql` 的生产代码、测试代码和测试模型不依赖应用框架。Quarkus、Spring、Hibernate 和 Vert.x 的集成留在 SQL 模块外。SQL 模块提供[查询缓存](#查询缓存)的异步接口，存储后端由应用通过工厂提供。同步上游时检查新增的框架引用，尤其是 `compileOnly` 及注解处理器的传递依赖。

动态字符串解析入口 [FetcherCompiler](../jimmer-reactive-sql/src/main/java/org/babyfish/jimmer/sql/fetcher/compiler/FetcherCompiler.java) 需要 `org.antlr:antlr4-runtime`。SQL 模块通过 `compileOnly` 引用运行库，解析器生成工具留在 `antlr` 配置中。使用动态解析的应用应显式添加与 [ANTLR 工具版本](../gradle/libs.versions.toml) 一致的运行库。APT/KSP 生成的强类型 Fetcher 无需这项依赖。

SQL 模块用官方 APT 的生成物验证响应式查询计划、写入、事件和连接生命周期。DTO 生成器和通用工具自身的行为由上游覆盖。驱动和框架测试负责验证实际读写与事务。详见[测试范围与验收记录](TEST-TASKS.md#tr-验收记录)。数据库用例在各模块的 `src/test` 下[按包组织](TEST-TASKS.md#按包组织测试)。Quarkus 测试应用通过 `@TestProfile` 选择连接池，跨库场景单独运行。

跨模块模型复用 Gradle 测试夹具，只有单个模块使用的模型随测试保留在该模块的 `src/test` 下。两份 `src/testFixtures/dto` 都用 Jimmer 的 `META-INF/jimmer/dto-bundle.properties` 声明 DTO 输入。目录仅加入相应夹具的处理器路径，单改 DTO 也会触发生成。发布时排除夹具变体。

| 来源 | 使用范围 |
| --- | --- |
| [Java 夹具](../jimmer-reactive-sql/src/testFixtures) | 官方 APT 生成 Table、Fetcher、Draft 和投影，供 SQL、驱动和框架的测试使用。共享实体不写入应用扫描的实体索引。 |
| [Kotlin 夹具](../jimmer-reactive-sql-kotlin/src/testFixtures) | 官方 KSP 生成 `Book`、`BookStore` 和 `TreeNode` 相关类型。Spring Kotlin 测试和 Quarkus Kotlin 测试应用直接消费夹具，后者在原生程序中也需要实体索引。 |
| [Kotlin 回归](../jimmer-reactive-sql-kotlin/src/test) | 只在测试源集生成 `ReadingList`，检查 DSL、协程和 PostgreSQL 执行。私有模型不生成供应用扫描的实体索引。编译反例使用独立编译器，不能访问适配模块的 `internal` 成员。 |

### 应用与测试的两条依赖路径

响应式应用使用 `jimmer-reactive-sql` 的客户端与 `jimmer-reactive-vertx` 的驱动适配器。JDBC 应用使用官方 SQL 库，现有 `quarkus-jimmer` 仍走官方 JDBC 路径。两个 SQL artifact 有同名模型基类。单个应用类加载器只能有一个提供方。首版的消费端验收以独立依赖路径为范围。

真实 PostgreSQL 用例通过 Vert.x 建表、准备数据并调用响应式客户端，直接断言 SQL、绑定参数、返回对象、字段加载状态和事务后的库内记录。[验收命令](QUARKUS-TASKS.md#验收方法)

### 为什么保留上游包名

官方 APT 生成的 Table、Fetcher 引用固定包下的 `AbstractTypedTable`、`AbstractTypedFetcher` 和 `FetcherImpl`。KSP 也引用 SQL 类型，`jimmer-sql-kotlin` 还会传递引入官方 `jimmer-sql`。整体改包会改变 JVM 类型身份，已有生成类无法直接传给新接口。[APT 类型引用](https://github.com/babyfish-ct/jimmer/blob/v0.12.6/project/jimmer-apt/src/main/java/org/babyfish/jimmer/apt/immutable/generator/Constants.java#L214) · [KSP 类型引用](https://github.com/babyfish-ct/jimmer/blob/v0.12.6/project/jimmer-ksp/src/main/kotlin/org/babyfish/jimmer/ksp/immutable/generator/Constants.kt#L180) · [Kotlin 模块依赖](https://github.com/babyfish-ct/jimmer/blob/v0.12.6/project/jimmer-sql-kotlin/build.gradle.kts#L10)

改 Maven 坐标只改变依赖解析，无法改变 JVM 类名。Gradle 消费方可使用模块替换或 capability 冲突规则，Maven 消费方需排除传递引入的官方 `org.babyfish.jimmer:jimmer-sql`，尤其要检查 Kotlin 依赖链。现有测试检查 APT 生成模型和 SQL 类路径唯一性。KSP 消费端和纯 Kotlin 查询的验收见下文。

早期原型直接依赖官方 SQL JAR，通过 `stream(Connection)` 提取过单条查询。后续加载和保存仍需访问 ORM 内部状态，这也是保留生成代码所用包名并迁入查询准备代码的原因。[原型记录](#独立查询原型)

### 生成代码与消费端依赖

APT 和 KSP 根据模型声明生成对具体 Java 或 Kotlin 类型的引用。编译器和 JVM 通过类路径解析这些类型，生成器无需感知本项目的 artifactId。前提是保留生成代码使用的类、方法签名和行为，并在类路径上只保留一份 SQL 实现。升级时将复制的 SQL 源码、官方 `jimmer-core` 和处理器作为一组验证。

以下 Gradle Kotlin DSL 片段用于通过 `includeBuild` 接入本地工程的消费端，坐标尚未发布。Java 项目在编译实体的模块中声明 APT。

```kotlin
dependencies {
    implementation("io.github.flynndi:jimmer-reactive-vertx:0.1.0-preview")
    annotationProcessor("org.babyfish.jimmer:jimmer-apt:0.12.6")
}
```

SQL 模块通过 `api` 提供 `jackson-annotations`，供生成的 Draft 编译。消费端测试加载 APT 生成的 Draft、Table、Fetcher，检查 `AbstractTypedTable` 来源唯一，并检查阻塞客户端及实体实现的类路径边界。[生成代码回归测试](../jimmer-reactive-vertx/src/test/java/io/github/flynndi/jimmer/reactive/vertx/GeneratedModelTest.java)

普通查询可以在没有 Jackson Databind 与 PostgreSQL JDBC 驱动时构建。实体扫描会为 `@Serialized` 属性建立标量映射，读写器延迟到首次转换值时创建。未配置应用编解码器时，只查询普通列无需加载 Databind。实际读写 JSON 需要 Jackson 或自定义编解码器。[Builder](../jimmer-reactive-sql/src/main/java/io/github/flynndi/jimmer/reactive/impl/ReactiveJSqlClientBuilder.java) · [DeferredJsonCodec](../jimmer-reactive-sql/src/main/java/io/github/flynndi/jimmer/reactive/impl/DeferredJsonCodec.java)

使用 KSP 实体和 Kotlin 客户端时，应用声明 `jimmer-reactive-sql-kotlin` 即可取得响应式 SQL 和官方 Kotlin DSL。适配模块已排除官方的 Java `jimmer-sql`。桥接接口 `JSqlClientImplementor` 保留 Kotlin 字节码调用的元数据签名，`KNonNullTable`、`KSpecificationArgs` 和 `eq` 仍来自官方 `jimmer-sql-kotlin`。[适配模块依赖](../jimmer-reactive-sql-kotlin/build.gradle.kts)

```kotlin
dependencies {
    implementation("io.github.flynndi:jimmer-reactive-sql-kotlin:0.1.0-preview")
    ksp("org.babyfish.jimmer:jimmer-ksp:0.12.6")
}
```

只生成模型、独立于客户端的模块也可直接声明响应式 SQL 和官方 Kotlin DSL，并由该模块排除官方 Java SQL。示例使用 Kotlin 2.4.21 与 KSP 2.3.16。[独立应用的 KSP 配置](../jimmer-reactive-spring-boot/integration-tests-kotlin/build.gradle.kts)

### Kotlin 兼容计划

Kotlin 可以使用 Java APT 模型调用 `ReactiveJSqlClient`。使用 KSP 实体时，应用依赖 `jimmer-reactive-sql-kotlin`，将由 Builder 或框架提供的 Java 客户端传给 `ReactiveKSqlClient(javaClient)`。构造参数须实现内部查询接口 `ReactiveJSqlClientImplementor`，适配器通过它沿用原客户端的连接作用域。[Kotlin 客户端](../jimmer-reactive-sql-kotlin/src/main/kotlin/io/github/flynndi/jimmer/reactive/kt/ReactiveKSqlClient.kt)

| 使用方式 | 入口与执行结果 | 当前状态 |
| --- | --- | --- |
| Java，或 Kotlin 调用 Java API | `ReactiveJSqlClient`，`execute()` 返回 `CompletionStage<List<R>>`，`stream()` 返回 `Flow.Publisher<R>` | Java APT 与 Kotlin 调用 Java Table 的异步查询已验证 |
| Quarkus 的 Java DSL | `MutinyJSqlClient`，`execute()` 返回 `Uni<List<R>>`，`stream()` 返回 `Multi<R>` | 已提供，可通过 CDI 注入 |
| Quarkus 的 Kotlin DSL | `MutinyKSqlClient`，`execute()` 返回 `Uni<List<R>>`，`stream()` 返回 `Multi<R & Any>` | 按库注入，支持分页、组合查询、实体读写、直接更新与删除、绑定连接 |
| Kotlin 原生 DSL | `ReactiveKSqlClient`，挂起查询返回 `List<R>`，`stream()` 返回冷 `Flow<R & Any>`，按 ID 查询返回 `E?`，保存返回 `KSimpleSaveResult<E>` | 支持独立构造和 Quarkus 按库注入，已验证投影、子查询、递归 Fetcher、实体读写和外部事务 |

Kotlin 入口从 `Book::class` 取得 `ImmutableType`，以实体元数据创建根查询。DSL 复用官方 `KNonNullTable`、`KMutableQuery` 和 `subQueries`，将选定的标量或 Fetcher 投影交给与 Java 查询相同的 `QueryExecution`。协程通过 `await()` 等待驱动完成。业务代码按以下方式调用，KSP 生成的属性扩展和官方 `eq` 运算符需导入当前作用域。[DSL](../jimmer-reactive-sql-kotlin/src/main/kotlin/io/github/flynndi/jimmer/reactive/kt/ReactiveKMutableRootQuery.kt) · [协程回归](../jimmer-reactive-sql-kotlin/src/test/kotlin/io/github/flynndi/jimmer/reactive/kt/KotlinCoroutineQueryTest.kt)

```kotlin
suspend fun names(client: ReactiveKSqlClient): List<String> =
    client.executeQuery(Book::class) {
        where(table.name eq "Jimmer")
        select(table.name)
    }
```

按 ID 查询和保存直接复用 Java 实体入口。普通 `findById` 接受实体类型或 Fetcher，在根实体和关联集合上应用相应的用户过滤器，缺失或被根过滤器排除时返回 `null`。`save` 返回 Jimmer 的 `KSimpleSaveResult<E>`，数据库生成的主键在 `modifiedEntity` 上读取。[PostgreSQL 实体读写测试](../jimmer-reactive-sql-kotlin/src/test/kotlin/io/github/flynndi/jimmer/reactive/kt/postgres/PostgresKotlinEntitiesTest.kt)

```kotlin
suspend fun saveAndRead(
    client: ReactiveKSqlClient,
    connection: ReactiveConnection,
    book: Book
): Book? = client.withConnection(connection) { bound ->
    val saved = bound.save(book)
    bound.findById(Book::class, saved.modifiedEntity.id)
}
```

示例中的事务由提供连接的一方开启和收尾。`withConnection` 将客户端绑定到该连接，直到挂起回调及其作用域内启动的子协程结束。回调接收 `CoroutineScope`，协程依赖由 Kotlin 适配模块提供。回调成功或抛错后，连接都交回调用方继续使用。普通查询自借连接时，取消协程会停止后续关联批次，在途 SQL 完成后才归还连接。流式查询要在回调内收集。`take` 提前结束或取消收集的子协程时，`withConnection` 会等待游标清理。回调结束后收集此前创建的冷流会失败。见[Kotlin 流式验收](BACKPRESSURE-TASKS.md#bk-验收记录)。[外部事务测试](../jimmer-reactive-sql-kotlin/src/test/kotlin/io/github/flynndi/jimmer/reactive/kt/postgres/KotlinExternalTransactionTest.kt) · [批次取消测试](../jimmer-reactive-sql-kotlin/src/test/kotlin/io/github/flynndi/jimmer/reactive/kt/KotlinFetchCancellationTest.kt)

#### Kotlin 调用体验的设计约束

以 Jimmer 0.12.6 的 `KSqlClient` 为 Kotlin 调用方式的基准。迁移常见的业务查询时，尽量让用户只改注入类型、函数的返回类型或 `suspend` 修饰符。保留 `Book::class`、属性引用、具名参数、默认值、尾随 lambda、空安全推断、Fetcher 和 DTO 投影。已有的 Kotlin 查询辅助函数也应能继续使用。[开发与验收任务](QUARKUS-TASKS.md#kd-kotlin-查询与命令-dsl)

**Quarkus 调用示例。** 在 Quarkus 中将 `quarkus.jimmer-reactive.language` 设为 `kotlin`，由扩展为每个数据源注入对应的 Kotlin 客户端。默认库使用下面的构造器，具名库在参数上加 `@ReactiveDataSource("inventory")`。示例沿用本项目 KSP 生成的 Book 模型和官方 Kotlin 表达式扩展。

```kotlin
@ApplicationScoped
class BookService @Inject constructor(private val sql: MutinyKSqlClient) {
    fun search(keyword: String?, page: Int): Uni<Page<Book>> =
        sql.createQuery(Book::class) {
            where(table.name `ilike?` keyword)
            orderBy(table.name.asc(), table.id.asc())
            select(table.fetchBy {
                name()
                subtitle()
            })
        }.fetchPage(page, 20)

    fun subtitles(): Uni<List<String?>> =
        sql.executeQuery(Book::class) { select(table.subtitle) }

    fun get(id: Long): Uni<Book?> = sql.findById(Book::class, id)

    @Transactional
    fun save(book: Book): Uni<Book> =
        sql.save(book) { setMode(SaveMode.UPSERT) }
            .map { it.modifiedEntity }
}
```

`createQuery` 产生可继续组合的查询，`executeQuery` 是列表查询的快捷入口。`select` 之后仍能调用 `distinct`、`limit` 等方法。三种客户端的查询体都沿用 `where`、`orderBy`、`select` 和 `fetchBy`。

| 业务调用 | 上游 `KSqlClient` | 协程 `ReactiveKSqlClient` | Quarkus `MutinyKSqlClient` |
| --- | --- | --- | --- |
| `createQuery(…) { … }.fetchPage(0, 20)` | `Page<Book>` | 挂起后得到 `Page<Book>` | `Uni<Page<Book>>` |
| `executeQuery(Book::class) { select(table.subtitle) }` | `List<String?>` | 挂起后得到 `List<String?>` | `Uni<List<String?>>` |
| `findById(Book::class, id)` | `Book?` | 挂起后得到 `Book?` | `Uni<Book?>` |
| `save(book) { … }` | 从 `modifiedEntity` 取结果 | 挂起后从 `modifiedEntity` 取结果 | 在 `map` 或 `chain` 中访问 `modifiedEntity` |

**共用查询 DSL。** 查询接收者通过委托实现官方 `KMutableQuery<KNonNullTable<E>>`，已有的 `KMutableQuery<KNonNullTable<Book>>.byName(...)` 扩展函数就能在两种客户端的查询块中复用。`KMutableRootQuery` 带有 `jdbc { … }`，其父接口 `KRootSelectable.select` 返回的查询暴露同步 `execute(Connection)`。因此在 `select` 这一层保留类型化的投影与查询配置，由外层客户端提供各自的终结方法。现有 `executeQuery(Book::class) { select(…) }` 写法继续可用。对直接声明上游可执行查询类型的业务函数，需要调整类型声明。[现有 Kotlin 接收者](../jimmer-reactive-sql-kotlin/src/main/kotlin/io/github/flynndi/jimmer/reactive/kt/ReactiveKMutableRootQuery.kt) · [现有分页执行](../jimmer-reactive-sql/src/main/java/io/github/flynndi/jimmer/reactive/impl/ReactiveConfigurableRootQueryImpl.java)

**流式查询。** 注入 `MutinyKSqlClient` 后可以在返回 `Uni` 的事务方法中消费 `Multi`。下面沿用 KSP 属性和 Fetcher 语法。业务只需要固定数量的行时，优先用查询的 `limit`。

```kotlin
@Transactional
fun firstBooks(): Uni<List<Book>> =
    sql.createQuery(Book::class) {
        orderBy(table.id)
        select(table.fetchBy { name() })
    }.stream(64).select().first(3).collect().asList()
```

**执行与事务。** Kotlin 模块共享查询构造和核心异步执行。协程的 `execute()` 挂起等待，`stream()` 在收集时执行。Quarkus 扩展在每次 `Uni` 或 `Multi` 订阅时重建 Kotlin 查询，各次订阅独立应用当前上下文中的过滤器。声明式事务沿用返回 Uni 的 CDI 方法，在安全的 Vert.x duplicated context 上调用。事务拦截器包装返回的 Uni，订阅后由 Quarkus 处理提交、回滚和取消。协程调用方可继续使用 `withConnection` 加入外部事务。Quarkus 4.0.1 的响应式事务拦截器要求方法返回 `Uni`。在事务方法里用 [`sql.uni { … }`](#在-quarkus-注入-kotlin-客户端) 调用挂起函数。[Quarkus 事务约束](#资源策略和限制)

**保存默认值也属于兼容范围。** 无模式的 `save(entity)` 沿用命令默认值。给已有两本书的书店只传其中一本，上游 Kotlin 的 `save(entity, mode)` 默认使用 `AssociatedSaveMode.MERGE`，会保留另一本。`saveCommand(entity, mode).execute()` 默认使用 `REPLACE`，会按解关联策略处理未传入的书。`saveEntities` 和 `saveInputs` 及各自的命令重载沿用这两组默认值。无模式调用沿用 `UPSERT` 与 `REPLACE`，可用尾随 lambda 覆盖。显式传 `mode` 后，配置块与上游的 `KSaveCommandPartialDsl` 一样只开放其他策略，避免在块内重复指定保存或关联模式。两个 Kotlin 客户端都接受 `block = null`。[集合保存实现](../jimmer-reactive-sql/src/main/java/io/github/flynndi/jimmer/reactive/impl/ChildSaves.java)

**查询与写命令。** 两个客户端共用 `byName` 等业务扩展函数、查询投影和 [ReactiveKSaveCommandDsl](../jimmer-reactive-sql-kotlin/src/main/kotlin/io/github/flynndi/jimmer/reactive/kt/ReactiveKSaveCommandDsl.kt)。支持分页、切片、单行、可空列、Tuple2–Tuple9、TupleMapper、DTO、`union`、`unionAll` 和行锁。`sql.entities` 提供按 ID 查询和 `forUpdate()`，`findMapByIds` 接受包含空值的 ID 集合并跳过空值。查不到时 `findById` 返回空值，`findOneById` 抛出异常。`createUpdate` 和 `createDelete` 在执行时通过实体元数据构造当前语句，`executeUpdate` 和 `executeDelete` 直接取得受影响行数。Uni 在每次订阅时重建查询、转换 Input、应用命令配置。`filters { … }` 仍通过官方 `KFilterDsl` 派生客户端。

**结果与升级。** Kotlin 使用官方 `KSimpleSaveResult`、`KBatchSaveResult`，保留 `modifiedEntity`、`isAccepted` 与 `items`。实体表用 `affectedRowCount(Book::class)`，中间表用对应的多对多属性引用。一对多外键更新计入子实体。原来显式声明 Java `SimpleSaveResult` 的 Kotlin 代码需要改用 Kotlin 结果类型。保存配置块采用上游的无泛型接收者形式，使 `save(input) { … }` 可以区分 KSP Input 和实体。KSP 生成的 Input 若引用 Jackson 构建器注解，模型编译类路径需提供相应注解。

[协程与事务](../jimmer-reactive-sql-kotlin/src/test/kotlin/io/github/flynndi/jimmer/reactive/kt/postgres/PostgresKotlinEntitiesTest.kt) · [Uni 订阅与投影](../quarkus-jimmer-reactive/integration-tests-kotlin/src/test/kotlin/io/github/flynndi/jimmer/reactive/quarkus/it/postgres/client/KotlinClientTest.kt) · [Kotlin 过滤器](../quarkus-jimmer-reactive/integration-tests-kotlin/src/test/kotlin/io/github/flynndi/jimmer/reactive/quarkus/it/postgres/filter/KotlinFilterTest.kt)

#### Kotlin DSL 的二进制兼容性

KT03 已用 `jimmer-ksp:0.12.6` 处理标量实体，Kotlin 编译器成功编译生成代码。官方 `jimmer-sql-kotlin:0.12.6` 的预编译查询 DSL 与响应式 SQL 的链接由 KT04 起逐项验证。排除官方 `jimmer-sql` 可以避免同名类重复。用 `javap` 检查发布的 Kotlin JAR 可以看到，`table.books { … }` 触发的 `KImplicitSubQueryTableImpl` 在构造时就初始化 `subQueries` 和 `wildSubQueries`，即使回调只比较书名，也会解析下面两个签名。[上游隐式子查询](https://github.com/babyfish-ct/jimmer/blob/v0.12.6/project/jimmer-sql-kotlin/src/main/kotlin/org/babyfish/jimmer/sql/kt/ast/table/impl/KImplicitSubQueryTableImpl.kt)

```text
AbstractMutableStatementImpl.getSqlClient:()Lorg/babyfish/jimmer/sql/runtime/JSqlClientImplementor;
MutableSubQueryImpl.<init>:(Lorg/babyfish/jimmer/sql/runtime/JSqlClientImplementor;Lorg/babyfish/jimmer/meta/ImmutableType;)V
```

内部 AST、SQL 生成器和 Kotlin 适配器使用 `ReactiveJSqlClientImplementor`。它继承 `ReactiveJSqlClient` 和用于字节码兼容的密封接口 `JSqlClientImplementor`。后者只声明官方 Kotlin 表达式会调用的元数据方法 `getDialect()`、`getMetadataStrategy()` 和 `getScalarProvider(ImmutableProp)`。[旧名接口](../jimmer-reactive-sql/src/main/java/org/babyfish/jimmer/sql/runtime/JSqlClientImplementor.java)

`AbstractMutableStatementImpl.getSqlClient()` 和 `AbstractSqlBuilder.sqlClient()` 使用协变返回类型。Java 编译器生成返回旧类型的桥接方法，供官方 Kotlin 字节码调用。参数类型也属于 JVM 描述符，因此 `MutableSubQueryImpl` 和 `Variables.process(Object, Class, JSqlClientImplementor)` 保留接收旧类型的重载，委托给响应式实现。[子查询构造器](../jimmer-reactive-sql/src/main/java/org/babyfish/jimmer/sql/ast/impl/query/MutableSubQueryImpl.java) · [变量绑定](../jimmer-reactive-sql/src/main/java/org/babyfish/jimmer/sql/ast/impl/Variables.java)

KT04a 用 `javap -s` 核对了响应式 JAR 中的两个描述符，并通过 KSP 生成的 `table.books { … }` 运行了相关 `exists` 查询。KT04b 用 `subQueries` 取得工厂，用 `parentTable.id` 关联外层书店。这条路径的根查询已有 `StatementContext`，因此官方 `KSubQueriesImpl.forEntity` 调用接收父语句的构造器。公开 DSL 只暴露查询构造接口。升级官方 Kotlin JAR 时，还要核对 `KMutableRootQueryImpl.ForEntityImpl` 与 `KSimpleSaveResultImpl`、`KBatchSaveResultImpl` 的构造签名。A10 对可暴露 `applier.query` 的任意 Specification 回调仍有限制。[上游子查询工厂](https://github.com/babyfish-ct/jimmer/blob/v0.12.6/project/jimmer-sql-kotlin/src/main/kotlin/org/babyfish/jimmer/sql/kt/impl/KSubQueriesImpl.kt) · [SQL 与绑定值断言](../jimmer-reactive-sql-kotlin/src/test/kotlin/io/github/flynndi/jimmer/reactive/kt/KotlinSubQueryTest.kt) · [PostgreSQL 查询结果](../jimmer-reactive-sql-kotlin/src/test/kotlin/io/github/flynndi/jimmer/reactive/kt/postgres/PostgresKotlinQueryTest.kt)

KSP Fetcher 的字段 `filter { orderBy(...) }` 在每批关联查询上生效。响应式加载器复用 Jimmer 的 `FieldFilterArgsImpl`，把当前查询、绑定表和该批父键传给官方 `JavaFieldFilter`。例如两层递归 Fetcher 的两个子批次都能覆盖模型默认排序。字段回调目前只支持排序，其中的 `where`（包括相关子查询谓词）在发送关联 SQL 前抛出 `UnsupportedOperationException`。根查询的相关子查询仍可正常执行。[关联查询实现](../jimmer-reactive-sql/src/main/java/org/babyfish/jimmer/sql/fetcher/impl/AssociationQueries.java) · [PostgreSQL 排序测试](../jimmer-reactive-sql-kotlin/src/test/kotlin/io/github/flynndi/jimmer/reactive/kt/postgres/PostgresKotlinTreeFetchTest.kt) · [字段谓词测试](../jimmer-reactive-sql-kotlin/src/test/kotlin/io/github/flynndi/jimmer/reactive/kt/KotlinFieldFilterTest.kt)

### 上游维护成本

按 Git 比较 `project/jimmer-sql/src/main`，0.12.0 到 0.12.5 共变动 103 个文件，其中 29 个在 `ast/impl/mutation`，13 个在 `ast/impl/query`。同一时段 `fetcher` 和 `loader` 目录没有文件差异。0.12.4 到 0.12.5 变动 10 个文件，0.12.5 到 0.12.6 只新增了 MariaDB 方言。近期变动较少，长期维护预算仍应优先覆盖保存语义和 SQL 生成。[0.12.0 至 0.12.5](https://github.com/babyfish-ct/jimmer/compare/v0.12.0...v0.12.5) · [0.12.5 至 0.12.6](https://github.com/babyfish-ct/jimmer/compare/v0.12.5...v0.12.6)

记录对应上游版本，将源码导入、共享逻辑提取、异步实现分开提交。原有测试用于核对语义，回归用例在响应式路径运行。同步新版本时，先比较 SQL、参数和对象图，再合并改动。上游维护者此前提到的主要负担正是复杂查询与保存规则的重复维护。[讨论 #265](https://github.com/babyfish-ct/jimmer/issues/265#issuecomment-1732265747) · [讨论 #771](https://github.com/babyfish-ct/jimmer/issues/771#issuecomment-2468542986)

分发复制或修改的上游源码时，保留适用的版权和归属声明，附带许可证和相关 NOTICE 内容，在改动文件中显著标明修改。[根构建脚本](../build.gradle.kts) 统一将 `META-INF/LICENSE` 和 `META-INF/NOTICE` 写入各 Java 子项目的主 JAR。[上游 NOTICE](https://github.com/babyfish-ct/jimmer/blob/v0.12.6/NOTICE) · [Apache License 2.0 第 4 条](https://www.apache.org/licenses/LICENSE-2.0)

## 独立客户端与执行边界

### 为什么在 Client 层区分执行方式

调用者注入 `ReactiveJSqlClient` 后，沿着 `createQuery → where → select → limit → execute` 得到 `CompletionStage<List<R>>`。同一条链不提供同步 `execute()`、JDBC `stream(Connection)` 或同步 `findById()`。这样，纯响应式应用无需等到运行时才发现缺少 JDBC 数据源，编译器也能在查询链上拦住 JDBC 误调用。

这项保证覆盖响应式 API 暴露的类型。业务代码自行注入 JDBC Client、在回调中访问阻塞服务或调用 `join()`，仍会阻塞事件循环。实现层须保证没有隐式 JDBC 回退，尤其要审查关联加载、过滤器、自定义转换和异常处理。

现有 [JSqlClient](https://github.com/babyfish-ct/jimmer/blob/v0.12.6/project/jimmer-sql/src/main/java/org/babyfish/jimmer/sql/JSqlClient.java#L273) 提供同步 `transaction(Propagation, Supplier<R>)`，[Entities](https://github.com/babyfish-ct/jimmer/blob/v0.12.6/project/jimmer-sql/src/main/java/org/babyfish/jimmer/sql/Entities.java#L29) 暴露 `forConnection(Connection)`，[Executable](https://github.com/babyfish-ct/jimmer/blob/v0.12.6/project/jimmer-sql/src/main/java/org/babyfish/jimmer/sql/ast/Executable.java) 和 [SelectionExecutable](https://github.com/babyfish-ct/jimmer/blob/v0.12.6/project/jimmer-sql/src/main/java/org/babyfish/jimmer/sql/ast/SelectionExecutable.java) 接受 JDBC 连接。响应式 Client 不继承这些接口，显式连接只使用 `ReactiveConnection`。两种 Client 各有独立的 CDI 类型。只有多个 Bean 匹配同一注入点且无法消歧时，Arc 才会报错。多个同类型数据源仍需限定符。[Arc 注入解析](https://github.com/quarkusio/quarkus/blob/fbbb8ea583bf8eb0bf82b336f6db49db47c55a57/independent-projects/arc/processor/src/main/java/io/quarkus/arc/processor/Beans.java#L704)

### 如何复用 DSL

查询、保存和直接 DML 沿用 Jimmer 的模型类型和表达式。各入口按支持的操作公开响应式终结方法。

| 公开接口 | 内部复用 | 对外约束 |
| --- | --- | --- |
| `ReactiveMutableRootQuery<T>` | 继承原生 `MutableQuery`，复用条件、排序、分组和聚合过滤 | 链式方法返回响应式类型。`select` 转入 `ReactiveConfigurableRootQuery`，`exists()` 返回 `CompletionStage<Boolean>` |
| `ReactiveRootSelectable` | 单列、二至九列和 `selectCount()` | `reselect` 回调只收到这个投影视图，普通根查询额外提供 `select(TupleMapper)` |
| `ReactiveConfigurableRootQuery<R>` | 复用投影、排序、分页和锁选项 | `fetchPage`、`fetchSlice` 返回异步的 Jimmer `Page`、`Slice`，`forUpdate` 返回新的可配置查询 |
| `ReactiveTypedRootQuery<R>` | 可配置查询和合并查询共用的终结操作 | `execute()` 返回 `CompletionStage<List<R>>`，单结果方法返回 `CompletionStage<R>`，`stream()` 和 `stream(int)` 返回 `Flow.Publisher<R>` |
| `ReactiveSimpleEntitySaveCommand<E>` | 复用保存模式、关联策略和事务检查配置 | `execute()` 返回 `CompletionStage<SimpleSaveResult<E>>`，串行写入并回填主键 |
| `ReactiveMutableUpdate<T>`、`ReactiveMutableDelete<T>` | 继承 `Filterable`，接受 APT 生成的表、原生 `PropExpression` 和 `Predicate` | 单表直接 DML 的 `execute()` 返回 `CompletionStage<Integer>`，值为数据库报告的影响行数 |

[RootSelectable](https://github.com/babyfish-ct/jimmer/blob/v0.12.6/project/jimmer-sql/src/main/java/org/babyfish/jimmer/sql/ast/query/selectable/RootSelectable.java#L12) 声明了 10 个 `select` 重载，覆盖单列、2 至 9 列和 `TupleMapper`，另有 `selectCount()`。这些重载只需保持泛型和包装返回值，全部共用查询准备与执行逻辑。

有三处容易绕过类型隔离，评审时要逐项检查。

1. [MutableRootQuery](https://github.com/babyfish-ct/jimmer/blob/v0.12.6/project/jimmer-sql/src/main/java/org/babyfish/jimmer/sql/ast/query/MutableRootQuery.java#L154) 虽然没有继承 `Executable`，却自行声明了同步 `exists()` 和 `exists(Connection)`，并继承了 `JdbcConfigurable`。[其实现](https://github.com/babyfish-ct/jimmer/blob/v0.12.6/project/jimmer-sql/src/main/java/org/babyfish/jimmer/sql/ast/impl/query/MutableRootQueryImpl.java#L521) 会执行 `select(1).limit(1).execute()`。响应式包装只复用构建步骤。相比之下，[MutableSubQuery.exists()](https://github.com/babyfish-ct/jimmer/blob/v0.12.6/project/jimmer-sql/src/main/java/org/babyfish/jimmer/sql/ast/query/MutableSubQuery.java#L139) 返回 `Predicate`，可以复用。
2. [reselect](https://github.com/babyfish-ct/jimmer/blob/v0.12.6/project/jimmer-sql/src/main/java/org/babyfish/jimmer/sql/ast/query/ConfigurableRootQuery.java#L86) 会把原始根查询传给回调，[PageSource.getSqlClient()](https://github.com/babyfish-ct/jimmer/blob/v0.12.6/project/jimmer-sql/src/main/java/org/babyfish/jimmer/sql/ast/impl/query/PageSource.java#L17) 可以取回同步 Client。响应式 `reselect` 只传投影视图，自定义页工厂接收结果行、总行数和只含页码与页大小的 `ReactivePageSource`。
3. [preExecute](https://github.com/babyfish-ct/jimmer/blob/v0.12.6/project/jimmer-sql/src/main/java/org/babyfish/jimmer/sql/ast/impl/query/ConfigurableRootQueryImpl.java#L488) 是私有方法，[AbstractEntitySaveCommandImpl](https://github.com/babyfish-ct/jimmer/blob/v0.12.6/project/jimmer-sql/src/main/java/org/babyfish/jimmer/sql/ast/impl/mutation/AbstractEntitySaveCommandImpl.java#L21) 是包私有抽象类。应在复制的 SQL 模块内提取共享的查询计划和保存配置读取接口，由响应式执行层消费。该接口只表达 SQL、参数、选择列和保存决策，避免依赖上层响应式类型。

### 为什么不扩展上游的同步接口

列表查询原型只需要在现有查询接口上加一个默认方法。完整 ORM 还涉及单行、分页、批量保存、结果回读和关联操作。按 Jimmer 0.12.6 源码逐接口统计，以下 7 个接口直接声明了 **79 个同步执行相关方法及重载**。

| 接口 | 统计范围 | 声明数 |
| --- | --- | ---: |
| [TypedRootQuery](https://github.com/babyfish-ct/jimmer/blob/v0.12.6/project/jimmer-sql/src/main/java/org/babyfish/jimmer/sql/ast/query/TypedRootQuery.java#L71) | `fetchOne*`、`fetchFirst*`、`fetchOptional`、`map`、`forEach` | 16 |
| [ConfigurableRootQuery](https://github.com/babyfish-ct/jimmer/blob/v0.12.6/project/jimmer-sql/src/main/java/org/babyfish/jimmer/sql/ast/query/ConfigurableRootQuery.java#L28) | `fetchUnlimitedCount`、`exists`、`fetchPage`、`fetchSlice` | 10 |
| [SimpleEntitySaveCommand](https://github.com/babyfish-ct/jimmer/blob/v0.12.6/project/jimmer-sql/src/main/java/org/babyfish/jimmer/sql/ast/mutation/SimpleEntitySaveCommand.java#L401) 和 [BatchEntitySaveCommand](https://github.com/babyfish-ct/jimmer/blob/v0.12.6/project/jimmer-sql/src/main/java/org/babyfish/jimmer/sql/ast/mutation/BatchEntitySaveCommand.java#L404) | `execute`，包括连接、Fetcher 和 View 重载 | 6 + 6 |
| [SaveOperations](https://github.com/babyfish-ct/jimmer/blob/v0.12.6/project/jimmer-sql/src/main/java/org/babyfish/jimmer/sql/ast/mutation/SaveOperations.java) | `save`、`saveEntities`、`saveInputs` | 8 |
| [Entities](https://github.com/babyfish-ct/jimmer/blob/v0.12.6/project/jimmer-sql/src/main/java/org/babyfish/jimmer/sql/Entities.java) | `find*`、`delete`、`deleteAll` | 18 |
| [Associations](https://github.com/babyfish-ct/jimmer/blob/v0.12.6/project/jimmer-sql/src/main/java/org/babyfish/jimmer/sql/Associations.java#L43) | 直接执行的插入、替换、保存和删除方法 | 15 |

统计包含默认方法和带 JDBC 连接的重载，排除继承方法、配置和命令工厂。79 衡量的是逐项对齐时需要审查的范围，实际异步签名可以通过绑定连接、共用默认实现等方式合并。把异步入口分散到原接口会扩大上游同步时的审查范围。生成代码依赖的签名随上游版本核对。Java APT 与 Kotlin/KSP 消费端分别验证。

## 查询与保存

### Hibernate Reactive 的可借鉴实现

Hibernate Reactive 继承 ORM 的查询计划，把可能触发数据库访问的步骤改成异步调用。它还为加载、持久化和刷新注册专门的事件监听器。Jimmer 需要对应改造的部分是查询执行、关联加载和保存调度。[查询计划](https://github.com/hibernate/hibernate-reactive/blob/5.1.0.CR3/hibernate-reactive-core/src/main/java/org/hibernate/reactive/query/sqm/internal/ReactiveConcreteSqmSelectQueryPlan.java#L45) · [事件监听器注册](https://github.com/hibernate/hibernate-reactive/blob/5.1.0.CR3/hibernate-reactive-core/src/main/java/org/hibernate/reactive/provider/internal/ReactiveIntegrator.java#L49)

| 环节 | Hibernate Reactive 的做法 | Jimmer Reactive 的落点 |
| --- | --- | --- |
| 参数绑定 | 用内存 `PreparedStatementAdaptor` 收集 ORM 绑定的参数 | 复用变量处理和 ScalarProvider，将需要真实 JDBC 连接的分支改为驱动适配 |
| 数据库访问 | 将参数交给 Vert.x 异步执行 | 由执行器使用当前 `ReactiveConnection` |
| 读行 | 用 `ResultSetAdaptor` 包装已返回的 `RowSet` | 第一版自行实现内存适配器，复用 Jimmer Reader 和 DTO 转换 |
| 多步操作 | 将有依赖关系的工作串联到同一会话 | 显式传递本次命令的连接、草稿和任务队列 |

参数收集和读行都可以在内存中完成。生产模块应自行维护适配逻辑，避免依赖 Hibernate Reactive 的内部类。[参数收集](https://github.com/hibernate/hibernate-reactive/blob/5.1.0.CR3/hibernate-reactive-core/src/main/java/org/hibernate/reactive/sql/results/internal/ReactiveDeferredResultSetAccess.java#L144) · [Vert.x 执行](https://github.com/hibernate/hibernate-reactive/blob/5.1.0.CR3/hibernate-reactive-core/src/main/java/org/hibernate/reactive/pool/internal/SqlClientConnection.java#L168) · [结果适配](https://github.com/hibernate/hibernate-reactive/blob/5.1.0.CR3/hibernate-reactive-core/src/main/java/org/hibernate/reactive/adaptor/internal/ResultSetAdaptor.java#L133)

### 查询接口与执行顺序

响应式查询沿用上游的实体、Draft、DTO、Table、Expression、Predicate、Selection、Fetcher 和元数据。方言渲染、纯标量转换、保存模式和保存结果也优先复用。客户端复用查询准备步骤。命令的异步调度与外部事务在响应式执行层实现。

根查询的 `exists()` 忽略外层排序，保留影响行数的 JOIN、子查询内部排序与分页，并由方言限制为一行。

`fetchPage(pageIndex, pageSize)` 的页码从 0 开始。普通页在同一连接上先计数，再读取本页，越界页只计数。独立调用 `fetchUnlimitedCount()` 会忽略根查询的排序、分页和锁，保留分组、去重和过滤语义。开启 `setReverseSortOptimizationEnabled(true)` 后，有排序的后半段页面可从尾部反向读取，再恢复调用方指定的顺序。`fetchSlice(limit, offset)` 多取一行判断是否到尾页，省去计数 SQL。[查询接口](../jimmer-reactive-sql/src/main/java/io/github/flynndi/jimmer/reactive/ReactiveConfigurableRootQuery.java)

需要跨语句持锁时，在框架开启的写事务内通过 `withConnection` 执行 `forUpdate()`。同一页的计数与取数沿用这条连接，行锁由取数 SQL 获取，持有到外层事务提交或回滚。普通分页同样沿用调用方的事务隔离级别。[PostgreSQL 行锁测试](../jimmer-reactive-vertx/src/test/java/io/github/flynndi/jimmer/reactive/vertx/postgres/PostgresLockTest.java)

以下示例使用测试模型 [Book](../jimmer-reactive-vertx/src/test/java/io/github/flynndi/jimmer/reactive/vertx/model/Book.java) 和应用提供的 Vert.x PostgreSQL 连接池。Vert.x 项目使用 `VertxPostgresDialect` 即可接入 PostgreSQL 的 JSONB 编解码。支持的关联加载范围见[下节](#fetcher-和-save-command)。

```java
ReactiveJSqlClient reactiveClient = ReactiveJSqlClient.newBuilder()
    .setDialect(new VertxPostgresDialect())
    .setEntityManager(new EntityManager(Book.class))
    .setConnectionManager(VertxReactiveConnection.manager(pool, PgDriver.INSTANCE))
    .build();

BookTable book = BookTable.$;
CompletionStage<List<Book>> result = reactiveClient
    .createQuery(book)
    .where(book.name().like("Java"))
    .orderBy(book.id().asc())
    .select(book.fetch(BookFetcher.$.name()))
    .limit(20)
    .execute();
```

1. [QueryPlan.prepare](../jimmer-reactive-sql/src/main/java/org/babyfish/jimmer/sql/ast/impl/query/QueryPlan.java) 复用 `ConfigurableRootQueryImpl.prepareSql`，按原顺序处理虚拟谓词、全局过滤、JOIN 分析和渲染。合并查询先逐分支应用虚拟谓词与全局过滤，再用同一个 SQL 构建器渲染，参数编号跨分支连续。准备时不借连接。计划保留 SQL、参数与位置、选择列、Tuple 构造器、执行目的与锁定信息。[查询准备](https://github.com/babyfish-ct/jimmer/blob/v0.12.6/project/jimmer-sql/src/main/java/org/babyfish/jimmer/sql/ast/impl/query/ConfigurableRootQueryImpl.java#L492)
2. 由连接管理器取得连接。执行器完成异步 I/O 后，Reader 从内存读取结果。对 `limit(0)` 直接返回空列表。[AssociationFetch](../jimmer-reactive-sql/src/main/java/org/babyfish/jimmer/sql/fetcher/impl/AssociationFetch.java) 在借连接前识别待加载的字段，并拒绝暂未支持的关联形态。[选择与映射](https://github.com/babyfish-ct/jimmer/blob/v0.12.6/project/jimmer-sql/src/main/java/org/babyfish/jimmer/sql/runtime/Selectors.java#L61) · [后续加载判断](https://github.com/babyfish-ct/jimmer/blob/v0.12.6/project/jimmer-sql/src/main/java/org/babyfish/jimmer/sql/fetcher/impl/FetcherUtil.java#L60)
3. 完整对象图加载完毕后再转换 DTO、构造最终结果并释放作用域。`CompletionStage<List<R>>` 会物化整批结果。按需拉取的大结果集见[流式查询与背压任务清单](BACKPRESSURE-TASKS.md)。[单条只读查询的连接占用优化](QUERY-OPTIMIZATION.md)暂缓。

PostgreSQL 使用 `$1`、`$2` 等占位符。Jimmer 0.12.6 的 `variablePositions` 受 SQL 格式化配置影响，查询计划通过 `SqlBuilder.withVariablePositions` 独立开启记录，Vert.x 与 R2DBC 共用 SQL 模块的 [ParameterMarkers](../jimmer-reactive-sql/src/main/java/io/github/flynndi/jimmer/reactive/runtime/ParameterMarkers.java) 定位绑定符。Vert.x 显式传入 Driver 时，由 `Driver.appendQueryPlaceholder` 生成每个参数标记。位置指向整个参数片段的末尾，按原 SQL 的相邻偏移区间逆向定位绑定符，保留 `?::jsonb` 的类型后缀，也保留字符串、注释及 JSON 运算符中的问号。

### 派生表、CTE 与集合写入

`ReactiveJSqlClient` 和 `MutinyJSqlClient` 可以从实体、`AssociationTable` 或 `BaseTable` 发起查询。`createBaseQuery` 的普通重载和接收 `RecursiveRef` 的重载复用上游查询构造器，CTE 依赖顺序、递归引用和 WeakJoin 由 Jimmer 处理。同一语句的子查询、派生表、递归分支和 UNION 操作数须由同一个客户端创建。绑定连接或切换过滤器后，请通过当前客户端构造所有分支。跨客户端拼接在借连接前失败。执行时返回 Stage 或 Uni。[聚合与递归查询](../jimmer-reactive-vertx/src/test/java/io/github/flynndi/jimmer/reactive/vertx/postgres/PostgresBaseQueryTest.java)

以下片段从来源表选出两列。`game` 是同一张表的 APT Table，`sql` 是 Java 响应式客户端。`key` 确定冲突目标，`merge` 同时指定插入和更新的列值。

```java
var source = sql.createBaseQuery(game)
        .where(game.appId().le(2))
        .addSelect(game.id().concat("-copy"))
        .addSelect(game.appId().plus(10))
        .asBaseTable();
var affected = sql.createUpsert(game, source)
        .key(game.id(), source.get_1())
        .merge(game.appId(), source.get_2())
        .execute();
```

`createInsert` 支持指定冲突键、忽略该键的冲突及写中间表。需要返回生成列时调用 `returning(…).execute()`，结果只包含实际写入的行。执行复用方言的 `InsertFromSelectRenderer`、响应式连接和 Reader。逐行主键生成、事务监听器、逻辑删除或受过滤约束的中间表，以及方言无法用单条语句实现的组合都会在写前拒绝。[PostgreSQL 写入](../jimmer-reactive-vertx/src/test/java/io/github/flynndi/jimmer/reactive/vertx/postgres/PostgresInsertFromSelectTest.java) · [写前检查](../jimmer-reactive-vertx/src/test/java/io/github/flynndi/jimmer/reactive/vertx/InsertFromSelectValidationTest.java)

### PostgreSQL 类型和读行

- **类型与参数。** PostgreSQL 方言沿用 Jimmer 的类型元数据，给无法从上下文推断的显式 NULL 生成带类型的参数，例如 `pg_typeof($1::uuid)`。按列保存时，未加载属性可使用数据库默认值，显式 NULL 和空字符串各自绑定。UUID 主键、可空外键直接读写 UUID。`timestamp` 保存本地日期时间，`timestamptz` 保存时刻。读为 `OffsetDateTime` 时按客户端时区呈现。真库用例覆盖微秒精度。[类型测试](../jimmer-reactive-vertx/src/test/java/io/github/flynndi/jimmer/reactive/vertx/postgres/PostgresScalarTypeTest.java)
- **数组与 JSONB。** ORM 生成的 `TypedList` 在 Vert.x 连接处转为驱动数组。根查询和全局过滤器的多值 `IN` 可以共用这条路径。`VertxPostgresDialect` 继承 PostgreSQL 方言，在驱动边界处理对象、数组、JSON 字符串和 JSON `null`。Java `null` 表示 SQL NULL。通用 `PostgresDialect` 遇到 JSON 映射时会提示配置驱动方言，以免对象文本被存为 JSON 字符串。提供 JSON 文本的 `ScalarProvider` 可以直接使用，默认 `@Serialized` 属性沿用 Jimmer 的 JSON 编解码器。[驱动方言](../jimmer-reactive-vertx/src/main/java/io/github/flynndi/jimmer/reactive/vertx/VertxPostgresDialect.java) · [数组往返](../jimmer-reactive-vertx/src/test/java/io/github/flynndi/jimmer/reactive/vertx/postgres/PostgresArrayTest.java) · [JSONB 往返](../jimmer-reactive-vertx/src/test/java/io/github/flynndi/jimmer/reactive/vertx/postgres/PostgresJsonbTest.java)
- **自定义标量。** Builder 的 `addScalarProvider(provider)` 支持按类型注册或使用 `getHandledProps()`，`setScalarProvider(StoreProps.NAME, provider)` 指定单个属性。非空属性值在保存和谓词绑定时调用 `toSql`，读取时调用 `toScalar`。属性转换失败保留属性名和原始异常。[转换测试](../jimmer-reactive-vertx/src/test/java/io/github/flynndi/jimmer/reactive/vertx/postgres/PostgresScalarProviderTest.java)
- **读行。** 驱动异步取回行后，原生 Jimmer Reader 通过包私有的 `MemoryResultSet` 按索引取值，并继续负责标量、实体和 Fetcher 映射。SQL 模块源码中的包私有基类 `AbstractResultSet` 实现 JDK 21 的 `ResultSet` 接口。`MemoryResultSet` 覆盖所需的 getter，直接读取内存中的驱动行。需要 JDBC Statement 的 Reader 会在取值时收到明确异常。[内存行适配器](../jimmer-reactive-sql/src/main/java/io/github/flynndi/jimmer/reactive/impl/MemoryResultSet.java) · [验证与性能测量](QUARKUS-TASKS.md#t--postgresql-类型)

### 查询结果与回调边界

```java
var names = reactiveClient.createQuery(book).where(book.name().like("Java")).select(book.name());
CompletionStage<String> first = names.fetchFirstOrNull();
CompletionStage<Long> count = names.reselect(q -> q.selectCount()).fetchOne();

CompletionStage<List<Tuple2<String, Long>>> repeated = reactiveClient.createQuery(book)
    .groupBy(book.name())
    .having(Expression.rowCount().gt(1L))
    .select(book.name(), Expression.rowCount())
    .execute();
```

- `fetchOne` 和 `fetchOneOrNull` 遇到多行抛出 `TooManyResultsException`。`fetchFirst` 和 `fetchFirstOrNull` 只取首行。没有结果时，带 `OrNull` 的方法返回 null，另外两个以 `EmptyResultException` 结束。可配置查询没有显式上限时分别限制为两行和一行，已有上限原样保留。
- `union` 去重，`unionAll` 保留重复行。两侧必须来自同一客户端和连接作用域，投影须兼容，自定义映射须共用同一个 `TupleMapper` 实例。合并结果只执行一条根 SQL，单结果检查在读取后进行，不改写分支上限。
- 多列投影保留列顺序和 null。先完成关联回填，再转换 View，最后为每行调用一次 `TupleMapper`。一次投影中最多允许一个需要额外 SQL 的关联。
- `reselect` 只采用回调从当前视图构造的投影。分组查询和已重选的查询沿用上游限制。当前 `where` 只接受 `Predicate...`。A10 保留对 `Specification` 入口的限制，因为 [JSpecification.applyTo(SpecificationArgs)](../jimmer-reactive-sql/src/main/java/org/babyfish/jimmer/sql/ast/query/specification/JSpecification.java#L44) 可通过 [getApplier()](../jimmer-reactive-sql/src/main/java/org/babyfish/jimmer/sql/ast/query/specification/SpecificationArgs.java#L131) → [getQuery()](../jimmer-reactive-sql/src/main/java/org/babyfish/jimmer/sql/ast/query/specification/PredicateApplier.java#L98) → [getSqlClient()](../jimmer-reactive-sql/src/main/java/org/babyfish/jimmer/sql/ast/impl/AbstractMutableStatementImpl.java#L473) 取得当前可变语句和 `ReactiveJSqlClientImplementor`。例如，自定义条件能将根语句转成 `MutableRootQuery` 并追加排序，改变分页结果。这里限制的是回调对整条查询的修改范围。

### 实体查询

[ReactiveEntities](../jimmer-reactive-sql/src/main/java/io/github/flynndi/jimmer/reactive/ReactiveEntities.java) 和 [MutinyEntities](../quarkus-jimmer-reactive/runtime/src/main/java/io/github/flynndi/jimmer/reactive/quarkus/MutinyEntities.java) 都通过 `getEntities()` 取得。按 ID 查询也可直接从 Java 客户端调用。普通查询沿用根用户过滤、逻辑删除和关联过滤。Mutiny 每次订阅才执行查询。

| 调用 | 返回内容 |
| --- | --- |
| `findById(type, id)`、`findOneById(type, id)` | 支持实体类、生成的 View 类型或 Fetcher。行不存在或被过滤时，前者返回 null，后者以 `EmptyResultException` 失败。 |
| `findByIds(type, ids)`、`findMapByIds(type, ids)` | 忽略 null、重复 ID 和缺行，空输入不借连接。列表和 `LinkedHashMap` 都按数据库返回顺序迭代。View 需包含 ID，Map 的键取自 `View.toEntity()`，例如 DTO 将 Long 转为 String 后键仍是 Long。 |
| `findAll(type, sortedProps…)` | 接受实体类、View 类或 Fetcher。可按投影外的字段排序，支持多列、升降序和空值顺序。排序字段必须属于该实体或其父类型。 |
| `findByExample(example, …)`、`findExample(viewType, example, …)` | 共用 Jimmer 的 `Example` 条件，前者返回实体或 Fetcher 投影，后者返回 View。示例与投影类型不匹配时在借连接前失败。 |

```java
var entities = sqlClient.getEntities();
var example = Example.of(EmployeeDraft.$.produce(d -> d.setName(" al ")))
        .trim().like(EmployeeProps.NAME, LikeMode.START);
var employees = entities.findByExample(example, EmployeeFetcher.$.name(), EmployeeProps.ID.desc());
var views = entities.findExample(EmployeeView.class, example, EmployeeProps.ID.desc());
```

**按 ID 加锁**　事务内使用 `bound.getEntities().forUpdate().findOneById(Store.class, id)`。派生入口只对按 ID 查询加行锁，沿用已有的绑定连接，未绑定时选择主库。原入口保持普通读。要让锁跨语句生效，由调用方或框架维持同一笔事务。条件查询需要加锁时使用根查询的 `forUpdate()`。[ID、过滤器与 View](../jimmer-reactive-vertx/src/test/java/io/github/flynndi/jimmer/reactive/vertx/postgres/PostgresIdQueryTest.java) · [排序与示例查询](../jimmer-reactive-vertx/src/test/java/io/github/flynndi/jimmer/reactive/vertx/postgres/PostgresEntityExampleTest.java) · [并发行锁](../jimmer-reactive-vertx/src/test/java/io/github/flynndi/jimmer/reactive/vertx/postgres/PostgresEntityLockTest.java)

### 实体删除

Java 客户端的 `deleteById` 和 `deleteByIds` 对应 `getEntities().delete` 和 `deleteAll`。它们接受实体类型或生成的 View 类型、实体主键及可选的 `DeleteMode`。需要覆盖解关联动作时，用 `deleteCommand` 或 `deleteAllCommand`。命令在构造时固定并去重 ID，空集合返回零计数，不借连接。[ReactiveDeleteCommand](../jimmer-reactive-sql/src/main/java/io/github/flynndi/jimmer/reactive/ReactiveDeleteCommand.java) 返回 `CompletionStage<DeleteResult>`，[MutinyDeleteCommand](../quarkus-jimmer-reactive/runtime/src/main/java/io/github/flynndi/jimmer/reactive/quarkus/MutinyDeleteCommand.java) 每次订阅 `Uni<DeleteResult>` 才执行。

**按 ID 删除会跳过用户过滤器，包括租户过滤器。** 调用方应先确认有权删除这些 ID。需要用当前过滤器限定根记录时，用 `createDelete(table).where(...)`。条件筛选保留根实体和参与条件的关联过滤器。选定根 ID 后，检查和处理入向引用时不使用用户过滤器，避免漏掉隐藏的外键引用。

```java
// Quarkus CDI 方法，sqlClient 为注入的 MutinyJSqlClient
@Transactional
public Uni<DeleteResult> deleteCountry(long id) {
    return sqlClient.getEntities().deleteCommand(Country.class, id)
            .setDissociateAction(ProvinceProps.COUNTRY, DissociateAction.SET_NULL)
            .setTransactionRequired(true)
            .execute();
}
```

若有两条省份记录引用该国家，`result.getAffectedRowCount(Province.class)` 为 2，`result.getAffectedRowCount(Country.class)` 为 1，`result.getTotalAffectedRowCount()` 为 3。中间表可按关联属性读取计数，正反向共用同一项。`createDelete(...).execute()` 返回所有表的合计。只统计客户端发出的写入，数据库自行级联的行数不计入结果。

- `AUTO` 在实体有逻辑删除标记时更新标记，否则物理删除。`LOGICAL` 要求待删除类型声明标记。逻辑删除只处理有效行，即使查询允许读取历史行也不会重复改写。`PHYSICAL` 按 ID 可清理历史行，按条件删除仍遵守查询可见性。
- 外键动作优先采用命令覆盖，其次采用 `@OnDissociate`。未指定时由 `default-dissociation-action-checkable` 决定执行 `CHECK` 或 `LAX`。`CHECK` 命中时在写入和记录缓存失效前抛出带路径的 `SaveException.CannotDissociateTarget`。`LAX` 将约束交给数据库。`SET_NULL` 只接受允许写入空值的外键。`DELETE` 先删后代再删父行，遇到循环引用时在写入前抛出 `CircularDeletionException`。物理删除父行时，真实外键引用的历史行也要处理。
- 从任一端删除实体时，按中间表元数据处理该端的关系，包括仅声明单向属性的映射。逻辑删除按映射保留、归档或移除有效关系，物理删除会清除该端对应的历史关系。跳过只读映射和由数据库级联清理的关系，拒绝配置了删除保护的清理操作。

**多条语句的原子性由外部事务保证。** 无依赖时直接写单表。有依赖时先筛选根 ID，再逐层检查引用，在同一连接上依次写入。事务内对待删除的根行和递归删除的子行使用 `FOR UPDATE`。`setTransactionRequired(true)` 只检查已有事务。未开启事务时，后续失败或取消无法撤销已提交的语句。取消后等待在途语句结束，停止调度后续写入。

本阶段覆盖 Java 与 Mutiny Java。删除暂不支持实体继承及对应的 `setTypeMatchMode`。删除命令逐层查 ID，未按 JOIN 深度合并语句，因此也未开放 `setMaxCommandJoinCount`。JDBC 批处理选项 `setDumbBatchAcceptable` 不适用于响应式连接。[按 ID 删除测试](../jimmer-reactive-vertx/src/test/java/io/github/flynndi/jimmer/reactive/vertx/postgres/PostgresEntityDeleteTest.java) · [级联与外部事务测试](../jimmer-reactive-vertx/src/test/java/io/github/flynndi/jimmer/reactive/vertx/postgres/PostgresCascadeDeleteTest.java)

### 关联表操作

通过 `getAssociations(BookProps.AUTHORS)` 直接维护多对多关系。入口也接受 `ImmutableProp` 和 `AssociationType`。`mappedBy` 自动决定源端和目标端，`reverse()` 再交换两端。普通外键和只读中间表会在构造时被拒绝。连接由客户端的 `withConnection` 绑定，关联接口省去上游的 JDBC `forConnection` 和 `setDumbBatchAcceptable`。Java [ReactiveAssociations](../jimmer-reactive-sql/src/main/java/io/github/flynndi/jimmer/reactive/ReactiveAssociations.java) 返回 `CompletionStage<Integer>`，Quarkus [MutinyAssociations](../quarkus-jimmer-reactive/runtime/src/main/java/io/github/flynndi/jimmer/reactive/quarkus/MutinyAssociations.java) 在每次订阅 `Uni<Integer>` 时执行。以下写法适用于两个 Java 客户端。

```java
var links = sqlClient.getAssociations(BookProps.AUTHORS);

// 两个集合生成四个配对。构造命令时不执行 SQL。
var all = links.saveAllCommand(List.of(bookId1, bookId2), List.of(authorId7, authorId8));

// 只保留这两本书各自指定的作者。其他书的关联保持原状。
List<Tuple2<?, ?>> pairs = List.of(new Tuple2<>(bookId1, authorId7), new Tuple2<>(bookId2, authorId8));
return links.replaceAll(pairs);
```

| 操作 | 对中间表的影响 |
| --- | --- |
| `insert`、`insertAll` | 插入配对。输入先去重，数据库中已存在的配对仍会引发唯一约束冲突。 |
| `insertIfAbsent`、`insertAllIfAbsent` | 只跳过指定关联键的冲突。外键错误和其他唯一约束冲突仍然失败。 |
| `replace`、`replaceAll` | 按本次涉及的每个源 ID 汇总全部目标，先移除多余关系，再分批补齐缺少的关系。返回删除与插入的总行数。 |
| `save`、`saveAll` | 沿用 `links.ignoreConflict().deleteUnnecessary()` 等派生入口的选项，两项默认均关闭。命令可单独覆盖选项，传 `null` 恢复继承值。 |
| `delete`、`deleteAll` | 只移除匹配的完整配对，保留两端实体。`deleteCommand` 和 `deleteAllCommand` 返回可延后执行的命令。 |

**空输入返回 0**，包括 `replaceAll(sourceIds, List.of())`。清空指定关系请显式传入要删除的配对。构造命令时固定输入，拒绝空 ID、类型不匹配、数值截断和溢出。执行前通过 Jimmer 的 `ValueGetter`、`ComparisonPredicates` 和 `SqlBuilder` 展开复合键、转换参数并生成各批 SQL。`setDefaultBatchSize` 控制每批插入或按配对删除的数量，同一源的保留集合始终完整参与替换判断。

**批量和替换的原子性由外部事务保证。** 用 `withConnection` 绑定已处于事务中的连接，或在 Quarkus 的 `@Transactional` 方法里返回 Uni。可开启 `setMutationTransactionRequired(true)` 防止意外自动提交。取消时等待在途语句结束并停止后续写入，已执行的变更由事务方回滚。

**带附加列的中间表**　上游 `MiddleTableOperator` 显式解除关系时走物理删除，只在逻辑删除路径追加逻辑删除条件。为避免删除同一对 ID 的历史记录，本项目用 `JoinTableFilters` 将物理删除限制在当前关系类型的有效行，保留其他类型和已逻辑删除的历史行。重新关联会插入新的有效行。PostgreSQL 的忽略冲突和替换使用 `Dialect.upsert`，需要覆盖两端外键、逻辑删除列及过滤列的匹配唯一约束。若有效值为 SQL NULL，需让空值也参与判重，例如 `UNIQUE NULLS NOT DISTINCT (perm_id, role_id, deleted_at)`。当前不推断部分唯一索引的谓词。关联变更事件归 G08a。

### Fetcher 和 Save Command

**整条查询的所有投影合计支持一项需要额外 SQL 的批量关联**，包括多对一、一对多和有限深度的递归子集合。`@IdView`、内存计算的 `@Formula` 和局部嵌入投影本身不占用这项额度，隐式依赖的关联仍按实际加载方式检查。根 SQL 已 JOIN 的引用可以和一项批量关联共存。JOIN 子树中仍需额外查询的字段、多项批量关联和按父对象对关联集合分别分页暂不支持。

全局过滤器仍由 Jimmer 应用。批量关联的字段过滤器仅支持排序。`depth(0)` 时仍校验过滤器，子集合保持未加载。仅取外键 ID 或通过 JOIN 加载的引用不接受字段过滤器。

以[两层树的 PostgreSQL 测试](../jimmer-reactive-vertx/src/test/java/io/github/flynndi/jimmer/reactive/vertx/postgres/PostgresTreeFetchTest.java)为例，客户端的 `EntityManager` 已包含 `TreeNode.class`。

```java
var node = TreeNodeTable.$;
var tree = TreeNodeFetcher.$.name().recursiveChildNodes(cfg ->
    cfg.batch(2).depth(2).filter(args -> args.orderBy(args.getTable().id()))
);
CompletionStage<List<TreeNode>> roots = client.createQuery(node)
    .where(node.parent(JoinType.LEFT).isNull())
    .select(node.fetch(tree))
    .execute();
```

1. [QueryExecution](../jimmer-reactive-sql/src/main/java/io/github/flynndi/jimmer/reactive/impl/QueryExecution.java) 为一次执行借一条连接，或复用调用方的连接。先查根行，再根据父 ID `[1]` 和 `[2, 9]` 分两层查询。每批在上一批结束后才发出。
2. [AssociationQueries](../jimmer-reactive-sql/src/main/java/org/babyfish/jimmer/sql/fetcher/impl/AssociationQueries.java) 沿用 Jimmer 的批次键谓词、全局过滤和默认排序。查一位父节点的子集合时直接选子实体，查多位父节点时额外选择父 ID 供分组。关联加载计划使用 Jimmer 的 `in` 渲染和标量绑定，保留属性转换、复合主键展开及分段。根查询和全局过滤器中的 `id.in(...)` 可以生成 `= any($1)`，由 Vert.x 适配器绑定对应的数组。
3. [AssociationLoader](../jimmer-reactive-sql/src/main/java/io/github/flynndi/jimmer/reactive/impl/AssociationLoader.java) 按首遇顺序去重并保留每个根行位置。异步等待时只保留不可变对象、ID 和索引。每层回填在独立的同步草稿上下文中解析完成，整棵树组装后再转换 DTO。已查且无结果的集合为空，达到深度上限后未查的集合保持未加载。
4. 批次失败后停止派发。取消时等已提交的驱动调用结束，跳过返回行的映射与后续批次，再归还借用的连接。调用方传入的连接仍由调用方管理。

### 客户端策略与派生查询

独立客户端在 `ReactiveJSqlClient.Builder` 上设置策略。Quarkus 应用可以用本数据源的 `ReactiveCustomizer` 配置这些选项。每个客户端在 `build()` 时保存自己的配置，派生客户端共享生成器和转换器缓存。

| 入口 | 生效规则 |
| --- | --- |
| `setIdGenerator` | 已传 ID 直接使用。需要生成时，按实体级配置、全局配置、模型声明的顺序选择。传 null 撤销对应的覆盖。按业务键更新保留原行 ID。 |
| `addPropScalarProviderFactory` | 显式属性 Provider 优先，其次调用 `PropScalarProviderFactory.combine` 组合的工厂。多个工厂同时为一个属性提供转换器时报告冲突。 |
| `setDefaultJsonProviderCreator` | 处理直接标记 `@Serialized` 且没有显式属性 Provider 或工厂结果的属性。标记在类型上的 `@Serialized` 走类型转换路径。 |
| `setSerializedPropJsonCodec`、`setSerializedTypeJsonCodec` | 内置 JSON 转换按属性、类型、`setDefaultSerializedTypeJsonCodec`、`setJsonCodec` 的顺序选择。属性配置要求属性本身带 `@Serialized`，泛型集合保留元素类型。传 null 可移除覆盖。 |
| `addDisabledFilters`、`filters(block)` | 先注册默认禁用的过滤器。用 Jimmer 的 `FilterConfig` 派生客户端，按类型启停过滤器或改变逻辑删除行为。原客户端的规则不变，禁用用户过滤器后仍应用逻辑删除规则。 |

例如，`var sales = client.filters(cfg -> cfg.enableByTypes(SalesOnly.class))` 只改变 `sales` 发起的查询。`MutinyJSqlClient` 同样提供 `filters` 和 `getFilters`。在 `withConnection` 中派生的客户端继承同一连接和取消信号，回调结束后再次执行会失败。[SQL 与绑定参数](../jimmer-reactive-vertx/src/test/java/io/github/flynndi/jimmer/reactive/vertx/postgres/PostgresFilterTest.java)

### PostgreSQL 实体保存

`client.save(entity)` 委托给 `client.saveCommand(entity).execute()`，默认根模式为 `UPSERT`、关联模式为 `REPLACE`。单表保存支持显式标量主键、PostgreSQL identity 与序列、MySQL 自增键和应用生成的单列 Long、Integer、UUID 或 String 主键。集合级联沿用现有 bigint 模型约束。按自然键匹配时，候选新 ID 只进入插入分支，更新已有行保留数据库中的 ID。版本列支持整数 `@Version`。单表继承支持具体子类型的插入和按 ID 保存。多级级联、复合主键、JOINED 继承和逻辑删除实体的保存留给后续任务。

| 调用 | 已实现的行为 |
| --- | --- |
| `saveCommand(entity).setMode(UPDATE_ONLY)` | 按 ID 或自然键定位行，仅更新已加载的列。显式 null 可以清空可空列；`inputNotNull = true` 的引用在首条 SQL 前报错。带版本号时将旧版本写入更新条件，冲突抛出 `SaveException.OptimisticLockError`。 |
| `save(entity)` | 按 ID 或声明了 `@KeyUniqueConstraint` 的单列自然键，完整、无版本的输入可走 PostgreSQL 原生 `ON CONFLICT`。普通 `@Key` 先预查，命中后沿用已有 ID。跨事务并发写入同一自然键时，唯一性由数据库约束保证。 |
| `saveEntitiesCommand(entities)` | 接受同类型的单表标量输入或一对多集合图。集合图在同一连接逐项执行，整批先校验输入形状和事务要求。方言与连接都支持有序批量返回时，标量 `INSERT_ONLY` 复用 Jimmer 的 `Shape` 按列分组，每组渲染一次 SQL。其他情况在同一连接按输入顺序逐项取键，禁止根据首个 ID 推算。按输入顺序返回上游 `BatchSaveResult`。其他受支持的模式在同一连接上逐项执行。 |
| 加载的一对多集合 | `APPEND` 等父 ID 返回后写新子项。`MERGE` 保留未传入的子项，允许 ID 引用、按已有 ID 更新标量、插入无 ID 的新项并回填主键。带更新字段的 ID 必须已存在。ID 引用的跨父转移遵循关联和客户端的转移策略。`REPLACE` 按解关联动作检查遗留子项、保留现有关联、清空可空外键或删除叶子子项。在外部事务内先锁住父行。替换集合时由 `max-command-join-count` 和解关联动作决定是否先查子项 ID。 |
| `saveCommand(entity).execute(fetcher)` | 沿用 `SaveShapeMatcher` 裁剪已加载的字段。需要数据库值时，可用 `RETURNING` 取得标量投影。需要回查的投影在写入连接上按 ID 加载，忽略根用户过滤器，保留逻辑删除和关联过滤。原输入和写入影响行数保持不变。 |

**写入与取键**　普通 INSERT 已有 ID 时检查影响行数。序列由方言生成取值 SQL，在原连接先取得 ID。缺少 ID 的 identity 写入按方言使用返回行，或通过连接的 `insertReturningKey` 读取物理 ID 列。自定义连接通过 `supportsGeneratedKeys()`、`supportsBatchReturning()` 声明能力，两者默认关闭。保存命令在第一条写入前检查事务和取键要求。

MySQL 按业务键原生 UPSERT 需要确认只有一个冲突目标，且不能把用户生成的候选主键当作冲突目标。需要锁定查询或写入后按业务键确认 ID 时要求调用方提供事务。事务外不自动开启事务。独立驱动的已测范围和明确拒绝的场景见[共用写入链路](DATABASE-TASKS.md#dw--两端共用的写入链路)。Quarkus 的异构数据源测试见 [DQ 验收记录](DATABASE-TASKS.md#dq-验收记录)。

**保存结果**　单条和批量命令都能通过 `setSaveResultReadsAllProperties`、`setSaveReturningEnabled` 覆盖客户端默认值。Mutiny 命令使用同名方法。

- `setDefaultSaveResultReadsAllProperties(false)` 是默认行为，允许复用已加载的值。开启后，投影内的已知值也从数据库获取，可以观察触发器的修改。此选项只影响显式 `execute(fetcher)`。无参 `execute()` 和 `save(entity)` 保持输入的加载范围及保存产生的 ID 等信息。需要完整表字段时，显式调用 `execute(StoreFetcher.$.allTableFields())`。
- `setDefaultSaveReturningEnabled(true)` 默认开启。标量投影复用上游 [SaveFetcherAnalysis](../jimmer-reactive-sql/src/main/java/org/babyfish/jimmer/sql/ast/impl/mutation/SaveFetcherAnalysis.java)、方言和 Reader。默认读取策略下，`INSERT_ONLY` 优先返回数据库默认列，更新和 UPSERT 根据每条输入实际赋值的列排除已知值。关闭优化后，仍返回生成 ID 等写入所需的列。待补齐的投影在原连接上按 ID 回查，批量回查只替换缺少字段的项，保持输入顺序。[投影与 SQL 次数](../jimmer-reactive-vertx/src/test/java/io/github/flynndi/jimmer/reactive/vertx/postgres/PostgresSaveProjectionTest.java)

**单表继承**　插入时从具体类型推导判别值。已有 ID 对应另一类型时，默认拒绝变更，`isAccepted()` 为 false。通过 `setDefaultTypeChangeAllowed(true)` 开启，或在单条、批量命令上用 `setTypeChangeAllowed(boolean)` 覆盖默认值。允许变更时，`UPDATE_ONLY` 或 `UPSERT` 可以更新判别列，并清空旧类型独有的列。输入必须包含目标子类型必填的专属字段，缺少时仅允许同类型更新。`INSERT_IF_ABSENT` 始终保留已存在的行。同类型批量插入沿用 `Shape` 分组。拦截器通过根类型和分支 Fetcher 区分同类型、其他类型和不存在的行，允许切换时传给目标类型的 `original` 为空。[单表继承测试](../jimmer-reactive-vertx/src/test/java/io/github/flynndi/jimmer/reactive/vertx/postgres/PostgresInheritanceSaveTest.java)

单条命令内的预查、写入和回查使用同一连接。需要让多条语句一起成功或回滚时，由调用方开启事务，并可用 `setTransactionRequired(true)` 检查。自动提交下发生错误，先前已提交的批组或父行会保留。

与上游 Java 客户端一致，约束异常转换默认开启。Builder 上的 `setConstraintViolationTranslatable(false)` 会关闭客户端的调查与保存点处理，单条和批量命令都可以独立覆盖。外部事务仍由调用方决定提交或回滚，同一事务连接上的命令应串行组合。

Vert.x 先按 SQLState 的前两位识别完整性约束错误（`23` 类）。PostgreSQL 适配器按具体状态识别唯一冲突（`23505`）。外键（`23503`）和检查约束（`23514`）保留原始驱动异常。

确认唯一冲突且保存点已恢复时，单实体命令沿用上游 `EntityInvestigator` 的思路，在写入连接上按已加载的主键或单列 `@Key` 查询业务表。多个候选键用 Jimmer 的 `unionAll` 合并为一次往返。更新和 Upsert 排除输入所标识的行，仅在能确认一个模型键与其他行重复时报告 `SaveException.NotUnique`。该属性描述调查时查到的重复值，数据库实际报告的约束名和原始驱动异常仍可从异常链取得。缺少保存点、多个键同时重复、批量或级联写入等情形保留驱动诊断。[响应式冲突调查](../jimmer-reactive-sql/src/main/java/io/github/flynndi/jimmer/reactive/impl/ReactiveEntityInvestigator.java)

下面使用 [Store 和 StoreBook](../jimmer-reactive-vertx/src/test/java/io/github/flynndi/jimmer/reactive/vertx/model/save) 保存一本带新书店的图书。客户端配置 `PostgresDialect`。调用方通过 Vert.x 管理整个事务，保存命令要求连接已处于事务中。

```java
var store = StoreDraft.$.produce(d -> d.setName("North"));
var book = StoreBookDraft.$.produce(d -> d.setName("Jimmer").setStore(store));
Future<SimpleSaveResult<StoreBook>> result = pool.withTransaction(raw ->
    Future.fromCompletionStage(client.withConnection(
        new VertxReactiveConnection(raw, PgDriver.INSTANCE),
        bound -> bound.saveCommand(book)
            .setMode(SaveMode.INSERT_ONLY)
            .setAssociatedModeAll(AssociatedSaveMode.APPEND)
            .setTransactionRequired(true)
            .execute()
    ))
);
```

1. [ReactiveSaveOptions](../jimmer-reactive-sql/src/main/java/io/github/flynndi/jimmer/reactive/impl/ReactiveSaveOptions.java) 记录响应式命令选定的保存模式、关联模式与事务要求。[InsertPlan](../jimmer-reactive-sql/src/main/java/org/babyfish/jimmer/sql/ast/impl/mutation/InsertPlan.java) 在借连接前通过方言的 `insertReturning` 准备两条语句，自定义 PostgreSQL 方言可以覆盖该方法。未加载的列留给数据库默认值，显式 NULL 保留参数位置。书店主键返回前，图书计划禁止取出待绑定的参数。
2. [保存命令](../jimmer-reactive-sql/src/main/java/io/github/flynndi/jimmer/reactive/impl/ReactiveSimpleEntitySaveCommandImpl.java) 在同一条连接上串行执行两次 `INSERT … RETURNING`。每次必须返回一行非空 bigint 主键。收到书店 ID 后才绑定图书外键，取消后等待已发出的操作结束，停止后续写入。
3. [InsertResult](../jimmer-reactive-sql/src/main/java/io/github/flynndi/jimmer/reactive/impl/InsertResult.java) 在同步草稿作用域中回填主键。`getOriginalEntity()` 保留输入，`getModifiedEntity()` 带有两个 ID，两表各影响一行。没有额外查询，数据库默认值对应的未加载字段仍保持未加载。

这段示例也可以在事务回调中调用 `bound.save(book, SaveMode.INSERT_ONLY, AssociatedSaveMode.APPEND)`，沿用客户端的事务检查配置。新建多对一父实体须显式使用这两个模式。

### 保存回调和异常翻译

在 [Builder](../jimmer-reactive-sql/src/main/java/io/github/flynndi/jimmer/reactive/ReactiveJSqlClient.java) 上按需要注册回调。给未加载字段补默认值，优先用 `DraftPreProcessor<D>`。需要比较旧值或分辨新增与更新，再用 `DraftInterceptor<E, D>`。两者沿用 Jimmer 的类型和生成的 Draft，回调都在当前线程同步完成。

```java
builder.addDraftPreProcessor(new DraftPreProcessor<StoreDraft>() {
    @Override
    public void beforeSave(StoreDraft draft) {
        if (!ImmutableObjects.isLoaded(draft, StoreProps.WEBSITE)) {
            draft.setWebsite("https://example.org");
        }
    }
});
```

1. [预处理](../jimmer-reactive-sql/src/main/java/io/github/flynndi/jimmer/reactive/impl/SavePreProcessors.java) 先在隔离的草稿上下文内处理输入，再确定写入列和批量分组。示例保留显式的 `null`，不增加查询。ID 引用只提供外键。沿用上游默认值，只有业务键的对象仍按写入处理，当前没有切换到业务键短引用的命令选项。
2. [旧行查询](../jimmer-reactive-sql/src/main/java/io/github/flynndi/jimmer/reactive/impl/InterceptorOriginals.java) 只在注册了拦截器且模式需要识别旧行时执行。按 `defaultBatchSize` 分批，在写连接上按 ID 或单列非空业务键分组查询。投影包含主键、模型键和 `dependencies()` 声明的列。查询使用 `QueryReason.INTERCEPTOR`，忽略应用过滤器。`INSERT_ONLY` 直接进入回调。
3. [拦截](../jimmer-reactive-sql/src/main/java/io/github/flynndi/jimmer/reactive/impl/SaveInterceptors.java) 在旧行返回后创建草稿，调用 `beforeSaveAll`，校验标识并解析为不可变对象，再发起下一条 SQL。新行的 `original` 为空，命中业务键的行沿用数据库主键。禁止改变 ID 或用于匹配的键。保存结果的 `originalEntity` 始终是调用方的输入。
4. 带拦截器的 UPSERT 根据已读到的原对象决定写入方式。未命中后遭遇并发插入时，走已有的唯一约束诊断，避免重复执行回调。一对多集合插入新项或用 `MERGE` 更新已有子项时，子项拦截器收到只加载了 ID 的父引用。拦截器无法改写该引用，子项转移由关联策略决定。要让子项失败时撤销父写入，须由调用方提供事务。

`ReactiveExceptionTranslator<E>` 按具体异常类型注册，请使用保留泛型的实现类或匿名类。执行器同步抛错和异步失败都在 SQL 操作边界处理。单实体保存先恢复保存点并完成适用的约束调查，再把异常交给翻译器。回调参数提供客户端、原 SQL、执行目的和可选调用栈。单条、批量命令的 `addExceptionTranslator` 仅覆盖该派生命令上的同类型注册。每个注册类型在一条翻译链中最多命中一次，返回空或原异常时停止。取消信号直接传回。

### 单表直接更新、删除与事务事件

通过 `createUpdate` 和 `createDelete` 构造命令。每次执行都会重新读取当前全局过滤条件。省略 `where` 会作用于过滤器允许的所有行。直接单表路径支持根表列上的表达式和谓词，需要跨表 JOIN、子查询或实体继承映射时会在写入前报错。普通更新和无依赖的删除各执行一条写入语句。带逻辑删除标记的实体通过 UPDATE 写入模型指定的删除值。需要处理关联时，`createDelete` 先按条件查询 ID，再复用[实体删除](#实体删除)流程。

```java
var book = StoreBookTable.$;
CompletionStage<Integer> renamed = client.createUpdate(book)
        .set(book.name(), "Revised")
        .where(book.id().eq(501L))
        .execute();
```

事务监听通过 `client.getTriggers(true).addEntityListener(StoreBook.class, listener)` 注册。直接 UPDATE 按主键顺序读取并锁住匹配行，在同一连接上按这些主键更新、回读。即使更新改变了原过滤条件涉及的列，也能取得新值。带事务监听的更新要求主键稳定。无匹配行时只执行首次查询。给列赋相同值仍可返回非零的 PostgreSQL 影响行数，此时没有变更通知。[单表更新用例](../jimmer-reactive-vertx/src/test/java/io/github/flynndi/jimmer/reactive/vertx/postgres/PostgresUpdateTriggerTest.java)

### 变更事件

`ReactiveJSqlClient` 和 `MutinyJSqlClient` 共用 [ReactiveTriggers](../jimmer-reactive-sql/src/main/java/io/github/flynndi/jimmer/reactive/ReactiveTriggers.java)、`EntityEvent`、`AssociationEvent` 和 [BinLog](../jimmer-reactive-sql/src/main/java/org/babyfish/jimmer/sql/event/binlog/BinLog.java)。在 Builder 上调用 `setTriggerType`，或在 Quarkus 中按数据源指定来源。绑定连接和派生过滤器不会重新注册监听器。

| 来源 | `getTriggers()` / `getTriggers(false)` | `getTriggers(true)` | `getBinLog()` |
| --- | --- | --- | --- |
| 省略配置或 `TRANSACTION_ONLY` | 事务 | 同一组事务监听器 | 抛出 `IllegalStateException` |
| `BINLOG_ONLY` | 外部 | 抛出 `IllegalStateException` | 接收外部变更 |
| `BOTH` | 外部 | 独立的事务监听器 | 接收外部变更 |

上游 Jimmer 0.12.6 将 `TRANSACTION_ONLY` 和 `BOTH` 标为弃用。老版 Quarkus 扩展默认使用 `BINLOG_ONLY`，这里保留此前未配置时的事务监听行为。仅注册外部监听器不会使业务写入增加快照查询。两种来源没有跨来源去重，开启 `BOTH` 时同一次写入可能在事务内和日志回放时各被观察一次。

#### 事务内的变更

```java
var triggers = client.getTriggers(true);
triggers.addEntityListener(StoreBook.class, event -> {
    if (event.isChanged(StoreBookProps.NAME)) {
        // 旧值、新值和 ID 由 Jimmer 的 EntityEvent 提供
    }
});
triggers.addAssociationListener(StoreProps.BOOKS, event -> {
    // getSourceId() 为书店 ID，getDetachedTargetId() 或 getAttachedTargetId() 为书籍 ID
});
```

只有相关实体或关联有事务监听器时，写入才需要为事件额外检查事务。即使关闭了 `mutationTransactionRequired`，这些写入也要求调用方已开启事务。同一行的监听器按注册顺序在写入连接的异步链中同步调用，应避免阻塞。同一变更的监听器依次收到通知，首个异常会传给调用方并停止后续 SQL。外部事务可以回滚数据库写入，已经交付的通知无法撤回。涉及外部消息时应另行安排提交后的发布。

| 写入路径 | 快照和顺序 |
| --- | --- |
| 单表 UPDATE | 在同一连接锁定旧行、按 ID 更新并回读。相同值不发事件。 |
| 单条与批量保存 | 与 `DraftInterceptor` 共用按 ID 或业务键查询的旧行。新值取自投影裁剪前的写入对象和 `RETURNING`，带生成的 ID。未读取的数据库默认值仍为未加载状态。批量插入有事务监听时按输入顺序逐项写入，无监听时仍按形状合批。 |
| 级联保存与删除 | 先插入父行再写子行。删除先处理子行和中间表。`SET_NULL` 对子行发出 `UPDATE`，物理删除发出 `DELETE`，逻辑删除发出 `LOGICAL_DELETED`。Jimmer 将已逻辑删除的一侧视为空，未命中不发事件。 |
| 外键与中间表 | 外键转移对源端发一次替换，对旧父和新父分别发出移除和增加。中间表有事务监听时要求 PostgreSQL `RETURNING`，只通知实际改变的配对。冲突跳过的插入、重复删除和物理清理的历史关系不重复通知。数据库自行级联的行需要通过外部变更流观察。 |

#### 外部变更输入

```java
var rows = JsonCodec.jsonCodec().treeReader();
var before = rows.read("{\"id\":1,\"name\":\"old\"}");
var after = rows.read("{\"id\":1,\"name\":\"new\"}");
client.getBinLog().accept("public.jimmer_book", before, after, "cdc");
```

应用负责采集和路由变更，`accept` 只同步解析一条变更并通知外部监听器，无需借连接。插入时旧行为 `null`，删除时新行为 `null`。传数据库列名，缺列保持未加载，显式空值表示已加载的空值。表名先按完整名称匹配，再按后缀匹配。跨 schema 同名表应同时限定映射和输入表名。未知表不派发。`setDefaultBinLogJsonCodec` 指定专用编解码器，未指定时回退到 `setJsonCodec`。`setBinLogPropReader` 支持按属性和按类型定制，优先采用属性级配置。JSON 解析按需使用应用提供的编解码器。

#### Quarkus 多数据源与 CDI

```properties
quarkus.jimmer-reactive.trigger-type=binlog-only
quarkus.jimmer-reactive."inventory".trigger-type=transaction-only
```

```java
void onCatalog(@Observes @Default EntityEvent<Book> event) { /* 默认库 */ }

void onStock(@Observes @ReactiveDataSource("inventory") EntityEvent<Book> event) { /* 库存库 */ }
```

`trigger-type` 是构建期固定配置，与事务缓存开关独立。使用 `@Default` 只接收默认库事件，使用 `@ReactiveDataSource` 选择具名库。未加限定符的 `@Observes` 按 CDI 规则接收所有匹配的数据源。支持具体实体类型、`EntityEvent<?>` 和 `AssociationEvent`。扩展按同步观察者注册监听器，单独声明 `@ObservesAsync` 不会启用事务快照。[分库与回滚测试](../quarkus-jimmer-reactive/integration-tests-java/src/test/java/io/github/flynndi/jimmer/reactive/quarkus/it/postgres/event/MutationEventTest.java)

## 事务契约

Jimmer 的 `JSqlClient.transaction()` 文档约定，使用 IoC 容器时封装框架提供的事务管理能力，无容器时可选择轻量管理器。响应式版本沿用 `ConnectionManager` 和可选 `TxConnectionManager` 的分工。[JSqlClient 事务约定](https://github.com/babyfish-ct/jimmer/blob/v0.12.6/project/jimmer-sql/src/main/java/org/babyfish/jimmer/sql/JSqlClient.java#L252) · [TxConnectionManager](https://github.com/babyfish-ct/jimmer/blob/v0.12.6/project/jimmer-sql/src/main/java/org/babyfish/jimmer/sql/transaction/TxConnectionManager.java#L27)

### 谁负责获取和释放连接

| 场景 | 连接来源 | 事务与释放责任 |
| --- | --- | --- |
| 调用者显式传入连接 | 直接使用传入连接 | 调用者决定提交、回滚和关闭。Jimmer 只清理本次命令持有的资源 |
| Quarkus 声明式事务 | 事务包装池在当前 Vert.x Context 获取连接 | 最外层拦截器决定提交或回滚并归还真实连接。嵌套命令共用该连接 |
| 原生 Vert.x 编程式事务 | `pool.withTransaction(conn -> …)` 将连接传给绑定后的 Client | Vert.x 根据回调返回的 Future 管理事务。调用者必须返回完整的异步操作链 |
| 无事务的普通操作 | 框架或应用提供的连接池 | 连接管理器在异步操作结束后归还借用的连接。同一连接上的多条语句仍需显式事务才能保证原子性 |

下面是连接管理和单连接 I/O 的最小契约。SQL 与 Vert.x 模块的新增接口统一使用 `org.jspecify.annotations.Nullable`，由 `jimmer-core` 公开传递。示例省略行类型和批处理细节。

```java
public interface ReactiveConnectionManager {
    <R> CompletionStage<R> execute(
        @Nullable ReactiveConnection existing,
        Function<ReactiveConnection, CompletionStage<R>> work
    );

    <R> CompletionStage<R> execute(
        Function<ReactiveConnection, CompletionStage<R>> work
    );

    <R> CompletionStage<R> executeCancellable(
        @Nullable ReactiveConnection existing,
        BiFunction<ReactiveConnection, BooleanSupplier, CompletionStage<R>> work
    );
}

public interface ReactiveConnection {
    CompletionStage<ReactiveResultSet> select(String sql, List<@Nullable Object> args);
    default String renderSql(String sql, List<Integer> variablePositions, int parameterCount) {
        return sql;
    }
    boolean isTransactionActive();
}
```

`ReactiveConnectionManager` 负责借还连接。`ReactiveConnection` 在当前连接上执行查询并报告事务状态。[ReactiveExecutor.DEFAULT](../jimmer-reactive-sql/src/main/java/io/github/flynndi/jimmer/reactive/ReactiveExecutor.java) 直接使用传入的连接，将 `DbLiteral.DbNull` 转为 Java null，保留原参数列表及 `DbValue`。驱动同步抛错也通过 Stage 报告。需要记录 SQL 和完成状态时可包装执行器。

[ReactiveResultSet](../jimmer-reactive-sql/src/main/java/io/github/flynndi/jimmer/reactive/ReactiveResultSet.java) 提供按驱动顺序排列的只读行列表。列索引从 0 开始，SQL NULL 读为 Java null。`INSERT … RETURNING id` 也走返回行的 `select`，无返回行的命令走 `update`，从驱动读取影响行数。

[默认连接管理器](../jimmer-reactive-sql/src/main/java/io/github/flynndi/jimmer/reactive/ReactiveConnectionManager.java) 在借用前检查 `work`，传入 null 时同步抛出 `NullPointerException`。获取或工作回调抛出的异常通过返回的 Stage 报告。默认入口剥离 `CompletionException` 包装，使 `whenComplete` 和 `handle` 在两种连接来源下都能观察到原始异常。获取失败时不执行工作、不归还连接。借到连接后，工作失败要等唯一一次归还完成再向调用方报告。显式传入的连接始终由调用方管理。

自定义管理器通过单参数 `execute(work)` 实现借还逻辑。调用默认的双参数入口时，默认实现会保护传给管理器的工作回调，并隔离调用方取消与内部清理。直接调用自定义实现的单参数方法时，由该实现负责这些保证。内置 `of(...)` 的所有入口均只创建一层隔离。

工作成功而归还失败时，调用方收到归还异常。两者都失败时，保留工作异常为主因，将归还异常附到其 `getSuppressed()`。两个阶段报告同一异常实例时跳过自抑制。

取消只针对最外层操作。调用 `executeCancellable(existing, (connection, cancelled) -> …)` 时，每次安排后续 SQL 前检查 `cancelled.getAsBoolean()`。取消返回的 Future 会立即通知调用方，内部继续等待已提交的驱动工作，完成后归还连接。获取期间取消时，迟到的连接直接归还。内部步骤应保留驱动的真实完成信号，避免单独取消子 Future 导致外层误判工作已结束。驱动能否中断 SQL 需另行验证。

一次命令只获取一次连接，所有子步骤显式传递它。框架事务中的另一个顶层命令可通过连接管理器再次获取同一条连接。事务内读操作和锁定查询使用事务连接，禁止切到只读副本。连接管理器必须覆盖同步抛错、异步失败、取消和释放失败。回调返回时，异步工作可能刚刚开始，连接要保留到整条链结束。

若需要统一的编程式事务入口，可另设可选的 `ReactiveTxConnectionManager` 扩展 `ReactiveConnectionManager`，向框架委托事务边界和传播行为。首版原生 Vert.x 用户可直接使用 [Pool.withTransaction](https://quarkus.io/guides/reactive-sql-clients#transactions)，通过限定在回调内的 Client 绑定 `conn`，避免污染共享单例。

### 只读副库与事务归属

独立客户端可通过 `setSlaveConnectionManager(replica)` 注册副库。传 null 恢复全部走主库。选择连接时检查原始查询的用途和行锁，分页计数、数据页和 Fetcher 关联批次复用首次选择的连接。

| 操作 | 连接来源 |
| --- | --- |
| 普通查询、按 ID 查询 | 未绑定且无锁时优先副库。合并查询的每个分支都必须符合条件。 |
| 加锁、写入、保存预查和回读 | 主库。加锁查询的分页计数也用主库。 |
| `withConnection` 及其派生客户端 | 始终使用显式传入的连接。独立客户端在外部事务中应绑定事务连接。 |

路由依据查询结构，无法判断原生 SQL 片段中的函数是否写入。需要调用有副作用的函数或保证刚写入的数据立即可见时，显式绑定主库连接。[独立客户端路由](../jimmer-reactive-vertx/src/test/java/io/github/flynndi/jimmer/reactive/vertx/postgres/PostgresConnectionRoutingTest.java)

Quarkus 托管客户端按数据源固定使用本库事务池。事务首次读就可能确定事务归属，因此扩展在应用定制完成后清除副库设置，事务外也沿用该池。在同一事务内切换数据源，或框架已持有无法确认来源的连接时，操作失败。[双库事务测试](../quarkus-jimmer-reactive/integration-tests-java/src/test/java/io/github/flynndi/jimmer/reactive/quarkus/it/postgres/transaction/TransactionalPoolTest.java)

### Vert.x 连接适配

[VertxReactiveConnection](../jimmer-reactive-vertx/src/main/java/io/github/flynndi/jimmer/reactive/vertx/VertxReactiveConnection.java) 使用应用提供的 `Pool` 或 `SqlConnection`。生产依赖只需通用 Vert.x SQL Client，具体驱动由应用选择。Vert.x 模块以 `compileOnly` 引用 PostgreSQL 驱动的结构化异常类型，真库测试显式加上该驱动，见 [PostgreSQL 真库测试](QUARKUS-TASKS.md#postgresql-真库测试)。

```java
ReactiveConnectionManager manager = VertxReactiveConnection.manager(pool, PgDriver.INSTANCE);
CompletionStage<ReactiveResultSet> result = manager.execute(c ->
        ReactiveExecutor.DEFAULT.select(c, "select $1::integer", List.of(42))
);
```

应用可通过 `io.vertx.pgclient.spi.PgDriver.INSTANCE` 显式指定驱动，池借用和调用方传入的连接分别配置。渲染标记时优先调用显式驱动，无需读取产品名。单参数入口按连接元数据识别 PostgreSQL、MySQL、MariaDB、SQL Server 或 Oracle，元数据缺失或无法识别时要求显式传入驱动。SQL Server 的标记从 `@P1` 开始。

方言校验、类型转换和取键在连接作用域中处理。包装器应转发 `databaseMetadata()`。缺失元数据时，显式 `PgDriver` 仍能处理 PG 参数。MySQL 和 MariaDB 共用 `vertx-mysql-client`，仅当连接元数据报告其中一种产品时才读取 `LAST_INSERTED_ID`。结构校验和事务缓存都要求实际连接提供可识别的产品名。各组合的已测范围见[数据库适配任务](DATABASE-TASKS.md#dv--vertx-独立适配器)。

连接管理器通过 `pool.getConnection()` 借用连接，等工作完成后调用该连接的 `close()`。应用负责关闭池。传入 `new VertxReactiveConnection(existing, PgDriver.INSTANCE)` 时，管理器不借还连接。两条路径都在具体连接上执行 `preparedQuery`。

[withConnection](../jimmer-reactive-vertx/src/test/java/io/github/flynndi/jimmer/reactive/vertx/postgres/BoundClientTest.java) 只在回调返回的 Stage 存续期间绑定调用方连接。回调返回的 Stage 终结后，绑定失效。此后通过保存下来的实体入口、查询和命令发起操作会失败。原 Client 继续按自身配置获取连接，连接归属和事务提交或回滚仍由调用方决定。外层使用 `pool.withTransaction` 时，由 Vert.x 提交或回滚。

```java
Future<List<Book>> books = pool.withTransaction(raw ->
    Future.fromCompletionStage(reactiveClient.withConnection(
        new VertxReactiveConnection(raw, PgDriver.INSTANCE),
        bound -> bound.createQuery(book).select(book.fetch(BookFetcher.$.name())).execute()
    ))
);
```

也可以直接使用底层连接管理器。

```java
Future<ReactiveResultSet> result = pool.withTransaction(raw ->
        Future.fromCompletionStage(manager.execute(new VertxReactiveConnection(raw, PgDriver.INSTANCE), c ->
                ReactiveExecutor.DEFAULT.select(c, "select $1::integer", List.of(42))
        ))
);
```

`isTransactionActive()` 每次读取 `SqlConnection.transaction()`，只反映由 Vert.x API 管理的事务。直接执行 SQL `BEGIN` 不会建立这个标记，最终提交或回滚结果要在事务结束后验证。[事务测试](../jimmer-reactive-vertx/src/test/java/io/github/flynndi/jimmer/reactive/vertx/postgres/VertxTransactionTest.java) 在容量为 1 的池中用临时表验证事务内读回、回滚和提交。

### 写操作何时要求事务

沿用上游 [Client 默认配置](https://github.com/babyfish-ct/jimmer/blob/v0.12.6/project/jimmer-sql/src/main/java/org/babyfish/jimmer/sql/JSqlClientImpl.java#L1131) 和 [保存命令的覆盖顺序](https://github.com/babyfish-ct/jimmer/blob/v0.12.6/project/jimmer-sql/src/main/java/org/babyfish/jimmer/sql/ast/impl/mutation/AbstractEntitySaveCommandImpl.java#L801)。命令显式设置的 `setTransactionRequired(boolean)` 优先，其次读取 Client 的 `mutationTransactionRequired`，两处均未设置时默认为 `false`。

- 生效值为 `true` 时，在第一条写入前检查当前连接的活动事务，缺失时直接失败。Quarkus 应用可在构建 Client 时开启此检查。
- 生效值为 `false` 时，有框架事务仍须加入。无事务时允许自动提交，级联保存不会隐式开启事务。例如书店已插入、图书插入失败，书店记录可能保留。要求原子性的业务应在外层开启事务。
- [PostgreSQL 事务测试](../jimmer-reactive-vertx/src/test/java/io/github/flynndi/jimmer/reactive/vertx/postgres/PostgresSaveTransactionTest.java) 通过独立连接检查第二次插入冲突后的结果。外层事务回滚时两表均无新增，自动提交时书店保留一行，严格模式在首写前拒绝。另在外部事务中关闭强制检查，保存后能读到新书，调用方回滚后两表均无新增。
- `FOR UPDATE` 的锁持有时间、保存点和错误恢复另按数据库能力与操作语义校验。关闭写入事务检查无法保证这些能力可用。
- 普通直接 UPDATE、DELETE 采用客户端的 `mutationTransactionRequired`。有相关事务监听器的写入始终检查事务，详见[变更事件](#变更事件)。

## Quarkus 接入

### 在 Quarkus 注入 Kotlin 客户端

在扩展 runtime 和 `quarkus-reactive-pg-client` 基础上，应用增加 `jimmer-reactive-sql-kotlin`，配置 `quarkus.jimmer-reactive.language=kotlin`。原生构建示例使用 `io.quarkus:quarkus-kotlin` 处理 Kotlin 反射资源。语言是全局构建期选项，忽略大小写，缺省为 `java`。Java 模式可以省去 Kotlin 适配模块。扩展关闭时跳过依赖检查与 Bean 注册。

同一个数据源可同时注入两个 Kotlin 客户端。`ReactiveKSqlClient` 直接包装同库的 `ReactiveJSqlClient`，`MutinyKSqlClient` 通过 `MutinyJSqlClient` 使用它。两个入口共享配置、过滤器、缓存与连接管理器。去掉 `@ReactiveDataSource` 即使用默认库。[按库注册](../quarkus-jimmer-reactive/deployment/src/main/java/io/github/flynndi/jimmer/reactive/quarkus/deployment/JimmerReactiveProcessor.java) · [协程客户端创建](../quarkus-jimmer-reactive/runtime/src/main/java/io/github/flynndi/jimmer/reactive/quarkus/runtime/ReactiveKSqlClientCreator.java)

普通查询可以直接调用挂起方法。需要声明式事务时，在返回 `Uni` 的 CDI 方法上标注 `@Transactional`，把挂起逻辑放进 `sql.uni { … }`。下面的 `find` 可以从普通协程调用，也可以在事务内复用。

```kotlin
import io.github.flynndi.jimmer.reactive.kt.ReactiveKSqlClient
import io.github.flynndi.jimmer.reactive.quarkus.uni
import io.quarkus.reactive.datasource.ReactiveDataSource
import io.smallrye.mutiny.Uni
import jakarta.inject.Singleton
import jakarta.transaction.Transactional

@Singleton
open class InventoryService(
    @ReactiveDataSource("inventory") private val sql: ReactiveKSqlClient
) {
    suspend fun find(id: Long): Book? = sql.findById(Book::class, id)

    @Transactional
    open fun saveAndRead(book: Book): Uni<Book> = sql.uni {
        val saved = save(book) { setTransactionRequired(true) }
        requireNotNull(find(saved.modifiedEntity.id))
    }
}
```

**事务边界。** Quarkus 4.0.1 在 EventLoop 上拦截 `@Transactional` 方法时返回延迟执行的 `Uni`。直接标注 `suspend fun` 的 CDI 验证中，调用方收到了 `Uni`，方法体没有执行。上例由框架入口或调用方订阅返回的 `Uni`，事务归 Quarkus 管理。`sql.uni` 每次订阅启动挂起代码，本身不会开启事务。`setTransactionRequired(true)` 在缺少事务时拒绝写入。独立管理连接的应用仍可用 `withConnection` 加入外部事务。

**上下文与取消。** 在安全的 Vert.x duplicated context 内调用事务方法、订阅和取消。若在 Worker 线程调用 CDI 方法，仅切换订阅线程无法补上事务拦截。协程挂起后回到该次订阅的上下文。事务内按顺序执行数据库操作，避免在 `withContext(Dispatchers.IO)` 中访问客户端，否则可能失去事务连接。协程取消会使 Uni 失败。取消外层订阅时，Quarkus 处理回滚后向上游传递取消。已提交给驱动的 SQL 可能仍要等待数据库响应。[协程扩展函数](../quarkus-jimmer-reactive/runtime/src/main/kotlin/io/github/flynndi/jimmer/reactive/quarkus/ReactiveKSqlClientExtensions.kt) · [挂起、混合事务和取消](../quarkus-jimmer-reactive/integration-tests-kotlin/src/test/kotlin/io/github/flynndi/jimmer/reactive/quarkus/it/postgres/transaction/MutinyKTransactionTest.kt) · [消费端配置](../quarkus-jimmer-reactive/integration-tests-kotlin/build.gradle.kts) · [双库与事务测试](../quarkus-jimmer-reactive/integration-tests-kotlin/src/test/kotlin/io/github/flynndi/jimmer/reactive/quarkus/it/postgres/client/KotlinClientTest.kt)

### 注入默认与命名客户端（K01–K02、DQ）

应用引入扩展 runtime 和对应的 Quarkus 响应式驱动。每个受支持的数据源都有独立的 `ReactiveJSqlClient`，命名客户端和同名连接池使用相同的 Quarkus 限定符。下例同时使用 `io.quarkus:quarkus-reactive-pg-client` 和 `io.quarkus:quarkus-reactive-mysql-client`。扩展本身不传递这两个驱动。

```java
@Inject ReactiveJSqlClient sqlClient;
@Inject @io.quarkus.reactive.datasource.ReactiveDataSource("inventory")
ReactiveJSqlClient inventory;

CompletionStage<@Nullable Book> findBook(long id) {
    return sqlClient.findById(Book.class, id);
}
```

实体发现沿用 Jimmer 的 `META-INF/jimmer/entities`。每个客户端从对应的 Quarkus 池借还连接，池由 Quarkus 关闭。仅配置命名数据源的应用按名称注入客户端。构建期 `quarkus.jimmer-reactive.enabled=false` 可关闭自动注册，APT 模型仍可供手工创建的客户端使用。

```properties
quarkus.datasource.db-kind=postgresql
quarkus.datasource.reactive.url=postgresql://localhost:5432/catalog
quarkus.datasource."inventory".db-kind=mysql
quarkus.datasource."inventory".reactive.url=mysql://localhost:3306/inventory
quarkus.jimmer-reactive.default-list-batch-size=16
quarkus.jimmer-reactive."inventory".default-list-batch-size=32
```

[注册逻辑](../quarkus-jimmer-reactive/deployment/src/main/java/io/github/flynndi/jimmer/reactive/quarkus/deployment/JimmerReactiveProcessor.java) 使用 Quarkus 已确定的 `db-kind`、数据源名及用户指定的 `db-version`。推断方言无需借连接。缺少对应 `Pool` 或该池已停用时，同名客户端处于 inactive 状态。每个客户端沿用 [JimmerMetadataBeans](../quarkus-jimmer-reactive/runtime/src/main/java/io/github/flynndi/jimmer/reactive/quarkus/runtime/di/JimmerMetadataBeans.java) 的配置和 Bean 优先级，只有两者都没指定才按下表选择。

| Quarkus 数据库类型 | 默认方言 | 版本规则 |
| --- | --- | --- |
| `postgresql` | `VertxPostgresDialect` | 沿用 PG 的类型适配 |
| `mysql` | `MySqlDialect` | 用户指定 `5` 或 `5.x` 时用 `MySql5Dialect` |
| `mariadb` | `MariaDbDialect` | 仅显式版本启用版本相关锁语法。10.3 起可用 `NOWAIT`，10.6 起可用 `SKIP LOCKED`。缺省或解析失败时使用无参构造器 |
| `mssql` | `SqlServerDialect` | 不探测服务端版本 |
| `oracle` | `OracleDialect` | 不探测服务端版本 |
| `h2` | `H2Dialect` | 由应用提供 Vert.x JDBC 连接池，供 JVM 和 Native 示例使用 |

[Java 示例](../quarkus-jimmer-reactive/integration-tests-java/src/main/java/io/github/flynndi/jimmer/reactive/quarkus/example/config/H2DataSources.java)和 [Kotlin 示例](../quarkus-jimmer-reactive/integration-tests-kotlin/src/main/kotlin/io/github/flynndi/jimmer/reactive/quarkus/example/config/H2DataSources.kt) 用 `vertx-jdbc-client` 为默认库和具名库 `roles` 分别提供 `Pool` 和 `EntityManager`。只配置 `db-kind=h2` 不会自动创建连接池。Vert.x 把 JDBC 操作交给工作线程，`quarkus-jdbc-h2` 负责 H2 驱动的 Native 适配。两个示例均将 `db/*.sql` 打包到镜像中。

[Kotlin 配置](../quarkus-jimmer-reactive/integration-tests-kotlin/src/main/resources/application.yml) 启用 `language: kotlin`，KSP 从示例的实体和 DTO 生成代码。运行 `./gradlew :quarkus-jimmer-reactive:integration-tests-kotlin:quarkusDev` 后可访问 `/books/1`、`/books/1/authors`、`/stores/1`、`/trees/1` 和 `/roles`。具名库的 `/roles/1` 使用挂起函数，便于对照 Mutiny 和协程的查询写法。

示例在 `quarkus.datasource` 和 `quarkus.jimmer-reactive` 下并列声明 `<default>` 和 `roles`。`H2DataSources` 从 `DataSourcesReactiveRuntimeConfig` 按名称读取连接地址和池大小。启动示例无需指定 profile。

[测试配置](../quarkus-jimmer-reactive/integration-tests-java/src/test/resources/application.properties) 和 PostgreSQL 测试统一使用 `<default>`，让测试覆盖与示例配置落在同一个数据源上。`test` profile 将默认库切换为 PostgreSQL，禁用 `roles` 响应式连接池，并排除示例 CDI Bean 和 REST 资源。Kotlin 的[测试配置](../quarkus-jimmer-reactive/integration-tests-kotlin/src/test/resources/application.properties)另外指定了 `inventory` 连接池和共享测试模型的类加载方式。[测试应用](../quarkus-jimmer-reactive/integration-tests-kotlin/src/test/kotlin/io/github/flynndi/jimmer/reactive/quarkus/it/config/DatabaseTestApplication.kt)显式指定共享测试实体，避免与 H2 示例重复映射同一张表。

H2 的 `@QuarkusTest` 使用 `example` 配置运行 HTTP 和跨库回滚测试。`@QuarkusIntegrationTest` 直接复用 HTTP 断言，打包后的 JVM 和 Native 应用均以默认 `prod` 配置启动。

[异构库验证](DATABASE-TASKS.md#dq-验收记录) 覆盖默认 PostgreSQL 与具名 MySQL。[VM03](DATABASE-TASKS.md#mysql-验收记录) 还验证了同一组 `Uni` 在每次订阅时使用当次事务，Jimmer 与 `TransactionalContextPool` 中的 SQL 共用 MySQL 连接。[VA02](DATABASE-TASKS.md#mariadb-验收记录) 验证了 MariaDB 和 MySQL 两个具名数据源同时使用时的方言、主键策略与事务隔离。[SQL Server](DATABASE-TASKS.md#sql-server-验收记录) 使用 `db-kind=mssql`，由应用选择 `quarkus-reactive-mssql-client`。`OUTPUT INSERTED` 通过已有的查询通道取键，后续框架 SQL 失败时统一回滚。

[Oracle](DATABASE-TASKS.md#oracle-验收记录) 使用 `db-kind=oracle` 和 `quarkus-reactive-oracle-client`。Vert.x 通过 `OraclePrepareOptions` 指定取键列，事务内其他 SQL 沿用同名池的当前连接。驱动依赖 Oracle JDBC，应用只需配置响应式连接池。测试应用保留平台提供的 `ojdbc17`，排除重复的 `ojdbc11`。

每个客户端独立解析配置。构建期固定的 `trigger-type` 可按库选择[事件来源](#quarkus-多数据源与-cdi)。某一池或其 Jimmer 配置停用后，其他客户端继续使用各自的池。[双库查询与配置测试](../quarkus-jimmer-reactive/integration-tests-java/src/test/java/io/github/flynndi/jimmer/reactive/quarkus/it/postgres/config/MultipleDataSourcesTest.java)

`quarkus.jimmer-reactive.mutation-transaction-required` 默认为 `false`，允许自动提交。设为 `true` 后，缺少活动事务的写操作在首写前失败。当前可通过 `pool.withTransaction` 开启事务，在回调中用 `sqlClient.withConnection(new VertxReactiveConnection(connection), work)` 将该连接交给 Jimmer，提交与回滚由外层决定。使用声明式事务时，从安全的 Vert.x duplicated context 调用返回 `Uni` 的 `@Transactional` CDI 方法并订阅，方法内可直接使用注入的客户端。[PostgreSQL 事务用例](../quarkus-jimmer-reactive/integration-tests-java/src/test/java/io/github/flynndi/jimmer/reactive/quarkus/it/postgres/transaction/MutationTransactionTest.java)

以下运行期配置的默认数据源前缀为 `quarkus.jimmer-reactive.`，命名数据源前缀为 `quarkus.jimmer-reactive."<name>".`。连接 URL、凭据及连接池容量仍用 `quarkus.datasource` 配置。

| 配置 | 默认值 | 作用 |
| --- | --- | --- |
| `active` | `true` | 停用一个数据源的 Jimmer 客户端。客户端的可用性也取决于对应的 Quarkus 池。 |
| `dialect` | 按本库的 `db-kind` 和显式版本推断 | 自定义方言的完整类名，使用公开无参构造器。原生 PostgreSQL JSONB 的自定义扩展可继承 `VertxPostgresDialect`。 |
| `default-schema` | 由映射和数据库决定 | 为没有显式 schema 的映射选择 schema。 |
| `default-enum-strategy` | `NAME` | 未显式指定映射的枚举按 `NAME` 或 `ORDINAL` 转换。 |
| `is-foreign-key-enabled-by-default` | `true` | 选择未显式标注的关联的外键策略，结合方言能力生效。 |
| `default-reference-fetch-type` | `SELECT` | 引用字段使用默认抓取策略时，可选 `SELECT`、`JOIN_ALWAYS`、`JOIN_IF_NO_CACHE`。 |
| `default-batch-size` | `128` | 加载单引用时每批最多查询的键数，最小为 1。Fetcher 字段的 `.batch(n)` 优先。 |
| `default-list-batch-size` | `16` | 加载集合关联时每批最多查询的父键数，最小为 1。Fetcher 字段的 `.batch(n)` 优先。 |
| `max-join-fetch-depth` | `3` | 一条查询以 JOIN 抓取嵌套单引用的最大层数。单条 `@ManyToOne` 链超出上限后按外键分批补查。递归集合的深度由 Fetcher 字段的 `.depth(n)` 控制。 |
| `in-list-padding-enabled` | `false` | 重复末值以填充普通 IN 列表，减少不同占位符数量产生的 SQL 形态。PostgreSQL 单列采用 `= any($1)` 时始终绑定一个数组。 |
| `expanded-in-list-padding-enabled` | `false` | 方言需要将元组 IN 展开为多组比较时，填充展开的条件。 |
| `constraint-violation-translatable` | `true` | 保存时调查约束冲突并转换为具体的 Jimmer 保存异常。单个保存命令可以覆盖。 |
| `offset-optimizing-threshold` | `2147483647` | 对支持的投影，offset 达到阈值时先分页查 ID 再读取完整行。 |
| `reverse-sort-optimization-enabled` | `false` | 有排序的分页靠近末尾时反向读取，再恢复请求的顺序。 |
| `mutation-transaction-required` | `false` | 写入前要求当前连接已开启事务。 |
| `id-only-target-checking-level` | `NONE` | 保存时按 `NONE`、`FAKE` 或 `ALL` 检查仅提供 ID 的关联目标。 |
| `default-dissociation-action-checkable` | `true` | 替换子集合或删除实体时，对没有显式解关联动作的外键默认执行 `CHECK`，关闭后使用 `LAX`。 |
| `target-transferable` | `false` | 控制集合保存时能否将已有子实体转给新父实体；关联显式指定的转移模式优先。 |
| `dissociation-logical-delete-enabled` | `false` | 替换集合时，对具有逻辑删除元数据、映射为 `@OnDissociate(DELETE)` 的叶子记录选择逻辑删除。 |
| `max-command-join-count` | `2` | 解关联命令的 JOIN 深度上限，范围 0–8。设为 0 时，先查询待处理的子项 ID。 |
| `show-sql` | `false` | 以 INFO 级别在 `io.github.flynndi.jimmer.reactive.ReactiveExecutor` 类别输出查询、更新和批次。 |
| `pretty-sql` | `false` | 使用 Jimmer 的多行 SQL 格式。 |
| `inline-sql-variables` | `false` | 在 pretty SQL 日志中显示内联值。驱动仍使用预编译参数。 |
| `executor-context-prefixes` | 空 | 在获取连接前捕获匹配包名或类名前缀的调用帧，保留在本次操作的 SQL 日志中。 |

旧扩展的 26 个数据源运行期选项中，上表覆盖 24 个。另两个选项 `explicit-batch-enabled` 和 `dumb-batch-acceptable` 控制 JDBC 批处理驱动的限制。Vert.x 的批操作按输入逐项返回结果。

Java 应用直接构建客户端时，还可通过 `setDatabaseNamingStrategy`、`setMetaStringResolver`、`setZoneId` 和 `setJsonCodec` 传入自己的策略。`setLogicalDeletedBehavior` 控制查询选择存活行、已删除行或所有行。这些入口沿用 Jimmer 的类型。

### 按数据源装配应用策略

客户端从同库的 Quarkus 池取得连接。应用提供的策略由 [SqlClientBeans](../quarkus-jimmer-reactive/runtime/src/main/java/io/github/flynndi/jimmer/reactive/quarkus/runtime/di/SqlClientBeans.java) 查找，[ReactiveSqlClientCreator](../quarkus-jimmer-reactive/runtime/src/main/java/io/github/flynndi/jimmer/reactive/quarkus/runtime/ReactiveSqlClientCreator.java) 负责装配。连接池、事务和缓存消费者只认本库的限定符。

| 类型 | 选择规则 |
| --- | --- |
| `ReactiveCacheFactory`、`CacheAbandonedCallback` | 启用本库的 `transaction-cache.enabled` 后装配。工厂按单值策略选择，回调合并全局与本库的 Bean。没有应用回调时使用 `CacheAbandonedCallback.log()`。 |
| 单个策略和三个 Provider | 优先选择本库的 `@ReactiveDataSource`，没有匹配才查 `@Default`。多个候选无法消歧时，错误包含策略类型和库名。 |
| `Filter`、`KFilter`、`ScalarProvider`、`PropScalarProviderFactory` | 合并 `@Default` 和本库的集合。按 CDI Bean 身份去重，原始类型和带泛型的声明只实例化一次。只给默认库使用的策略可以标注 `@ReactiveDataSource("<default>")`。 |
| `EntityManager`、`DatabaseNamingStrategy`、`DatabaseSchemaStrategy` | 应用 Bean 覆盖 Builder 默认值。schema 策略优先于 `default-schema`。 |
| `MetaStringResolver` | 应用 Bean 优先。内置实现解析注解中的 `${key:default}` 和旧写法 `{key}`，未设置且无默认值时指出缺少的键。 |
| `Dialect` | 依次选择配置的方言类、应用 Bean 和本库的推断方言。配置上游 `PostgresDialect` 类名时仍使用适配 Vert.x 的实现。 |
| `ReactiveExecutor`、`SqlFormatter` | 定制执行器接收原事务连接。客户端保留 `show-sql` 日志，显式格式化器优先于 `pretty-sql` 预设。 |
| SQL JSON 列 | 优先 `JsonCodec<?>`，其次 Jackson 3 的 `JsonMapper`、Jackson 2 的 `ObjectMapper`，最后沿用 Builder 的延迟探测。需要补 Jimmer 模块时保留应用 mapper 原有配置，不就地修改。 |

例如，只让 inventory 使用自定义 schema 策略，可以声明一个生产者。

```java
@Produces
@ReactiveDataSource("inventory")
DatabaseSchemaStrategy inventorySchema() {
    return new DefaultDatabaseSchemaStrategy("stock");
}
```

`language=java` 时收集 Java Filter，`language=kotlin` 时收集 Kotlin Filter 并通过 Jimmer 转为 Java Filter。同库的 Java 和 Kotlin 客户端共享这一套过滤规则。

[构建处理器](../quarkus-jimmer-reactive/deployment/src/main/java/io/github/flynndi/jimmer/reactive/quarkus/deployment/JimmerReactiveProcessor.java) 在构建期选择 `JavaExtensions` 或 `KotlinExtensions`，也只注册应用类路径中存在的 Jackson 适配器。[客户端工厂](../quarkus-jimmer-reactive/runtime/src/main/java/io/github/flynndi/jimmer/reactive/quarkus/runtime/ReactiveSqlClientCreator.java) 只依赖共同的装配接口。将判断留在运行时会使 GraalVM 分析纯 Java 应用时仍尝试链接 `KFilter`，构建期选择使应用可以省去未使用的 Kotlin SQL 和 Jackson Databind 依赖。

`AopProxyProvider` 只参与类型检查，调用仍经过 CDI 引用。普通 `KFilter<E>` 生产者被代理后如果丢失实体类型，扩展从实现类补回。涉及专用接口的 Kotlin 过滤器沿用官方转换器，需保留可解析的泛型。[Java 过滤](../quarkus-jimmer-reactive/integration-tests-java/src/test/java/io/github/flynndi/jimmer/reactive/quarkus/it/postgres/filter/JavaFilterTest.java) · [Kotlin 关联子查询](../quarkus-jimmer-reactive/integration-tests-kotlin/src/test/kotlin/io/github/flynndi/jimmer/reactive/quarkus/it/postgres/filter/KotlinFilterTest.kt) · [策略与拦截器](../quarkus-jimmer-reactive/integration-tests-java/src/test/java/io/github/flynndi/jimmer/reactive/quarkus/it/postgres/provider/StrategyBeansTest.java)

启动时先检查配置，再按需校验数据库结构，最后启动事务缓存。配置检查只读 Bean 的活动状态，跳过停用池和停用客户端。启用数据库结构校验会提前取得相应客户端。启用事务缓存时，先检查所有活动库的产品、方言和清理目标，再逐库用独立事务建表并启动定时器。每次初始化仍会检查实际连接，数据库故障不会触发跨库回滚。应用策略按客户端实际创建，`@Dependent` 实例随所属客户端销毁，构建失败时立即释放。应用级 Bean 的生命周期由 ArC 管理。[配置校验](../quarkus-jimmer-reactive/deployment/src/test/java/io/github/flynndi/jimmer/reactive/quarkus/deployment/InvalidDataSourceConfigTest.java) · [生命周期](../quarkus-jimmer-reactive/deployment/src/test/java/io/github/flynndi/jimmer/reactive/quarkus/deployment/ClientLifecycleTest.java) · [执行器与 JSON](../quarkus-jimmer-reactive/integration-tests-java/src/test/java/io/github/flynndi/jimmer/reactive/quarkus/it/postgres/provider/ExecutionBeansTest.java)

### REST 实体读写

启用扩展并引入 `quarkus-rest-jackson` 时，Quarkus 通过 `ClassPathJacksonModuleBuildItem` 将 Jimmer 的 `ImmutableModuleV3` 注册到框架创建的 `JsonMapper`。资源方法可以直接接收实体或返回 `Uni<Book>`。响应只包含已加载属性，已显式设为 `null` 的字段仍按应用的 Jackson 配置输出。请求体通过生成的 `Draft.Builder` 反序列化。应用自行创建且未使用 Quarkus 定制器的 Mapper 需要自行注册模块。

HTTP 映射在应用层生效，SQL 列的 `JsonCodec` 按数据源选择。扩展不强制应用引入 REST 或 Jackson Databind。Native 构建按生成模型注册 Builder、属性访问器和 DTO 的 `METADATA`，并保留读取枚举常量和构造 `@JsonConverter` 所需的反射信息。

[Native 初始化策略](../quarkus-jimmer-reactive/deployment/src/main/java/io/github/flynndi/jimmer/reactive/quarkus/deployment/JimmerReactiveNativeProcessor.java) 按应用运行时类路径判断。存在 Jackson 3 或 Jackson 2 Databind 时，`JsonCodecDetector` 沿用 Quarkus 默认的构建期初始化，由 Jimmer 探测可选模块。两者都缺失时，推迟到运行期首次需要默认编解码器时再检测，让纯标量查询仍可运行。`MetadataLiterals` 始终在运行期初始化。扩展保留 Jimmer 原有的模块注册逻辑，无需替换方法或裁剪字节码。

### 数据库结构校验

全局运行配置 `quarkus.jimmer-reactive.database-validation-mode` 默认 `NONE`，不会为校验借连接。`WARNING` 汇总所有活动数据源的问题并记录日志。`ERROR` 在归还连接后使启动失败。校验先于事务缓存初始化，等待发生在 Quarkus 启动线程。PostgreSQL、MySQL、MariaDB、SQL Server 和 Oracle 共用这一开关，混合部署时逐库检查。应用自行管理数据库迁移。迁移旧扩展配置时，把已废弃的 `database-validation.mode` 改写为 `quarkus.jimmer-reactive.database-validation-mode`。

非 Quarkus 应用可在已有 Vert.x 连接上调用 `ReactiveDatabaseValidators.validate(client, connection)` 并组合返回的 `Future<Void>`。Vert.x 与 R2DBC 共用 [ReactiveDatabaseValidator](../jimmer-reactive-sql/src/main/java/io/github/flynndi/jimmer/reactive/runtime/ReactiveDatabaseValidator.java)。读取目录前，先核对实际连接的产品与客户端方言是否匹配。产品未知或方言不匹配时，校验失败，框架按上述模式处理。校验器只读，按 Jimmer 映射核对物理列、可空性、主外键及中间表，遵守 `@DatabaseValidationIgnore`。

[PostgreSQL 目录快照](../jimmer-reactive-sql/src/main/java/io/github/flynndi/jimmer/reactive/runtime/PostgresDatabaseMetadata.java) 保留 `search_path`、关系 OID 和 DOMAIN 非空约束的处理。[其他产品的目录查询](../jimmer-reactive-sql/src/main/java/io/github/flynndi/jimmer/reactive/runtime/CatalogQuery.java) 按映射表名读取元数据，用实际 schema 和表名区分同名表，按列对核对复合外键。H2 的目录校验只在 R2DBC 上验收。见[多库校验](../quarkus-jimmer-reactive/integration-tests-java/src/test/java/io/github/flynndi/jimmer/reactive/quarkus/it/postgres/config/DatabaseValidationTest.java)和[逐库验收](DATABASE-TASKS.md#逐库验收)。

### 客户端生命周期

[客户端创建](../quarkus-jimmer-reactive/runtime/src/main/java/io/github/flynndi/jimmer/reactive/quarkus/runtime/ReactiveSqlClientCreator.java) 按库应用配置、CDI 策略、一个可选的 `Consumer<ReactiveJSqlClient.Builder>` 和依次注册的定制回调。Quarkus 在最后绑定同库的事务连接池和缓存操作器。Builder 完成元数据和触发器初始化后，才执行初始化回调。`withConnection` 复用已初始化的状态。

| 构建语言 | 定制 | 初始化 |
| --- | --- | --- |
| Java | `ReactiveCustomizer.customize(builder)` | `ReactiveInitializer.initialize(client)` 收到刚构建的 `ReactiveJSqlClient` |
| Kotlin | `MutinyKCustomizer.customize(builder)` 操作同一底层 Builder | `MutinyKInitializer.initialize(client)` 仅在创建该库的 `MutinyKSqlClient` 时执行。注入 `ReactiveKSqlClient` 共享定制后的底层客户端，不触发 Mutiny 初始化 |

定制、初始化和保存回调只做内存操作。依赖数据库的启动工作由应用在客户端创建后异步组合。Java Builder 将定制或初始化错误包装为 `ExecutionException`，原异常保留在 `getCause()`。CDI 构造失败时释放该客户端已经取得的依赖。

[语言回调](../quarkus-jimmer-reactive/runtime/src/main/java/io/github/flynndi/jimmer/reactive/quarkus/runtime/di/JimmerLanguageBeans.java) 只选择配置语言的实现。两种模式都通过 [JimmerProviderBeans](../quarkus-jimmer-reactive/runtime/src/main/java/io/github/flynndi/jimmer/reactive/quarkus/runtime/di/JimmerProviderBeans.java) 合并全局和本库的 `DraftPreProcessor`、`DraftInterceptor` 和 `ReactiveExceptionTranslator`。例如，给翻译器标注 `@ReactiveDataSource("inventory")`，只会改变 inventory 上的异常。[保存回调和异常翻译](#保存回调和异常翻译) · [双库验证](../quarkus-jimmer-reactive/integration-tests-java/src/test/java/io/github/flynndi/jimmer/reactive/quarkus/it/postgres/provider/SaveCallbacksTest.java)

### 与旧 Quarkus 扩展的能力对照

上面的 24/26 只统计旧扩展 `JimmerDataSourceRuntimeConfig` 中的配置键。下表另行对照旧扩展的全局配置、每个数据源的构建期配置、客户端工厂和 CDI 注册，以及 Jimmer 0.12.6 的公开客户端。

| 能力 | 响应式实现现状 | 待补的行为 |
| --- | --- | --- |
| Java / Kotlin 选择 | 全局构建期 `language` 默认 `java`。选择 `kotlin` 后按库增加 `ReactiveKSqlClient` 和 `MutinyKSqlClient`，保留两个 Java 客户端，构建时检查 Kotlin 模块。 | [分页和写命令](#kotlin-调用体验的设计约束)已接入。协程与 Mutiny 客户端共享同库配置。[构建配置](../quarkus-jimmer-reactive/runtime/src/main/java/io/github/flynndi/jimmer/reactive/quarkus/runtime/JimmerReactiveBuildTimeConfig.java) · [Bean 注册](../quarkus-jimmer-reactive/deployment/src/main/java/io/github/flynndi/jimmer/reactive/quarkus/deployment/JimmerReactiveProcessor.java) |
| 已有 Builder 策略的 CDI 装配 | 已支持按库选择和合并策略、映射占位符、Java/Kotlin 过滤器、CDI 代理类型检查及应用 Jackson mapper 复用。[规则](#按数据源装配应用策略) | 新增的 Builder 扩展点随对应功能分别接入。 |
| 保存、异常和生命周期扩展点 | 三个 Provider、草稿预处理和拦截、业务异常翻译、Java/Kotlin 定制和初始化均已接入。 | 业务键关联短引用还不能通过命令开启。 |
| 事件和缓存 | [变更事件](#变更事件)支持按库选择来源、事务内实体与关联通知、CDI 观察者和 BinLog 输入。[查询缓存](#查询缓存)支持对象、关联 ID、关联 ID 列表和临时属性，可通过原生回调观察放弃原因。 | 应用通过 `ReactiveCacheFactory` 提供异步存储。旧扩展的全局缓存重试默认 5 秒，响应式扩展按数据源定时消费，默认 1 秒。[事件接口](../jimmer-reactive-sql/src/main/java/io/github/flynndi/jimmer/reactive/ReactiveTriggers.java) · [事务缓存失效](#事务缓存失效) |
| 数据库结构校验 | 支持[按启动模式检查各活动库的结构](#数据库结构校验)。 | 旧扩展已废弃的 `database-validation.catalog/schema` 自身没有运行效果。 |
| 上游 ORM 用户入口 | 已有[实体查询](#实体查询)、按 ID 加锁、单条与批量保存、[实体删除](#实体删除)、[关联表操作](#关联表操作)、直接 UPDATE/DELETE 和[派生表、CTE 与集合写入](#派生表cte-与集合写入)。 | 集合写入要求方言支持对应的单条 SQL。[实体接口](../jimmer-reactive-sql/src/main/java/io/github/flynndi/jimmer/reactive/ReactiveEntities.java) |
| 上游 Builder 策略 | 已支持[生成器、转换器、JSON 与过滤器派生](#客户端策略与派生查询)，以及[保存结果和单表类型变更](#postgresql-实体保存)。 | [副库路由](#只读副库与事务归属)限独立客户端。Quarkus 固定使用对应数据源的事务池。 |

旧扩展还提供 Repository 与派生查询、Redis 绑定、HTTP 异常映射、TS/OpenAPI、微服务交换和 Dev UI。它们各有独立的使用场景，当前响应式扩展尚未提供。上游 JDBC 的 `DataSource`、JTA 连接管理和两个 JDBC batch 开关对应的职责，在本项目中由响应式池、框架事务和驱动批操作承担。

### 主键、逻辑删除和临时属性的 Provider

| Builder 入口 | 模型声明与运行行为 |
| --- | --- |
| `setUserIdGeneratorProvider` | 沿用 `@GeneratedValue(generatorType = …)` 或 `generatorRef` 和原生 `UserIdGenerator<T>`。显式 ID 优先，按业务键 upsert 命中现有记录时返回原 ID。 |
| `setLogicalDeletedValueGeneratorProvider` | 沿用 `@LogicalDeleted(generatorType = …)` 或 `generatorRef` 和原生 `LogicalDeletedValueGenerator<T>`。按 ID 或条件逻辑删除与启用逻辑删除的集合解离使用相同的生成器解析规则。 |
| `setTransientResolverProvider` | `@Transient(MyResolver.class)` 或 `@Transient(ref = "entryLabel")` 对应 `ReactiveTransientResolver<ID, V>`。Fetcher 去重后按批传入父键和绑定客户端，等待 `CompletionStage<Map<ID, V>>`，再填充投影。关联值返回目标 ID 或 ID 列表。临时字段上的过滤、分页、递归配置和多态分支在构建加载计划时报错。 |

三个 Provider 和共享的策略查找接口位于 `io.github.flynndi.jimmer.reactive.di`，业务实现的 `ReactiveTransientResolver` 与原生 Jimmer 的 Resolver 一样放在客户端的根包。独立客户端默认按类调用公开无参构造器。按名称解析或需要构造器注入时，通过上述 Builder 入口提供策略。Quarkus 管理的客户端优先使用带 `@ReactiveDataSource("inventory")` 等数据源限定符的 Provider，随后查找默认 Provider。内置 CDI 适配器同样按数据源优先选取具体实现，支持按类型或 `@Named` 引用。生成器与 Provider 在调用线程同步执行，应只做内存计算或实例解析。临时字段需要访问数据库时，在返回的异步链上使用传入的客户端，即可看见同一事务尚未提交的行。[多数据源用例](../quarkus-jimmer-reactive/integration-tests-java/src/test/java/io/github/flynndi/jimmer/reactive/quarkus/it/postgres/provider/ProviderIntegrationTest.java) · [批量 Fetcher 用例](../jimmer-reactive-vertx/src/test/java/io/github/flynndi/jimmer/reactive/vertx/postgres/PostgresTransientResolverTest.java)

**与上游 TransientResolver 的差异**　Jimmer 0.12.6 的 `resolve(ids)` 同步返回 Map，`currentConnection()` 通过线程局部的 `TransientResolverContext` 取得 JDBC 连接。异步回调可能换线程，同一 EventLoop 还会交替执行多个请求。[ReactiveTransientResolver](../jimmer-reactive-sql/src/main/java/io/github/flynndi/jimmer/reactive/ReactiveTransientResolver.java) 因此返回一个批次的 `CompletionStage<Map<ID, V>>`，并显式接收 [resolveTransient](../jimmer-reactive-sql/src/main/java/io/github/flynndi/jimmer/reactive/impl/ReactiveJSqlClientImpl.java) 绑定的客户端。该客户端复用原连接，继承取消信号和递归路径，回调结束后失效。[店铺均价示例](../quarkus-jimmer-reactive/integration-tests-java/src/main/java/io/github/flynndi/jimmer/reactive/quarkus/example/resolver/BookStoreAvgPriceResolver.java)可以用一条分组查询计算整批结果。

`CompletionStage` 和传入客户端是当前项目的设计选择。批量 ID、默认值、过滤参数和关联 ID 语义沿用上游。上游实验性的属性上下文、`TypedTransientResolver` 的源实体上下文、`PropCacheInvalidator.getAffectedSourceIds` 精准失效和泛型校验可独立评估。它们与异步返回没有冲突，也不要求把每批计算改成逐行发布。[同连接验收](BACKPRESSURE-TASKS.md#bf-验收记录)记录了游标打开时可以追加查询的驱动和限制。

### 查询缓存

核心在未指定缓存数据源时使用 `ReactiveCaches.DEFAULT_DATA_SOURCE`（`default`）。Quarkus 扩展始终传入框架的数据源名，默认库沿用 `DataSourceUtil.DEFAULT_DATASOURCE_NAME`（`<default>`），具名库沿用实际名称，如 `inventory`。未启用缓存时，`getCaches().getDataSource()` 也返回对应名称。启用事务缓存后，日志表的 `data_source` 与查询缓存使用同一名称。

默认关闭。独立客户端用 `builder.setCacheFactory(factory)`，多个库共用后端时用 `builder.setCacheFactory(dataSourceName, factory)`。Quarkus 在[事务缓存失效](#事务缓存失效)启用的库中自动装配工厂。Java 与 Mutiny 客户端通过 `getCaches()` 访问同一组缓存，Kotlin 使用 `client.caches`。派生客户端共用存储，按本次查询实际启用的过滤器隔离数据。

[ReactiveCacheFactory](../jimmer-reactive-sql/src/main/java/io/github/flynndi/jimmer/reactive/cache/ReactiveCacheFactory.java) 保留 Jimmer 的四个工厂方法。每个实体类型或属性使用独立的缓存区域，返回 `null` 表示跳过。工厂可实现上游 `FilterStateAware`，在创建区域前获得 `FilterState`。

| 工厂方法 | 键和值 | 读取行为 |
| --- | --- | --- |
| `createObjectCache` | 实体 ID → 原始实体或 `null` | `findById` 系列只查询缺失 ID。缓存缺列时补查，多余字段交给 [Shapes](../jimmer-reactive-sql/src/main/java/org/babyfish/jimmer/sql/fetcher/impl/Shapes.java) 裁剪。随后按当前 Fetcher 加载关联，再转换 View。继承、JOIN 投影、SQL `@Formula` 和局部内嵌投影绕过对象缓存。SQL 公式可能依赖其他表，单个实体的失效键无法覆盖这些变化。 |
| `createAssociatedIdCache` | 源 ID → 目标 ID 或 `null` | 在取得缓存版本后按源 ID 查目标，避免用失效前读到的外键回填。命中时按目标 ID 批量取当前投影。 |
| `createAssociatedIdListCache` | 源 ID → 有序目标 ID 列表 | 保留空列表和子项顺序。沿用现有 Fetcher 的关联范围，支持的局部排序绕过属性缓存。局部谓词和分页仍由查询层校验。 |
| `createResolverCache` | 源 ID → 计算值或关联 ID | 按未命中键调用 `ReactiveTransientResolver`。`getParameterMapRef()` 默认返回 `Ref.empty()`，依赖语言、租户等上下文时返回参数，无法安全共享时返回 `null`。 |

**事务边界**　先借连接再判断能否共享，即使所有对象都命中也会借还连接。显式绑定、活动事务、无法确认事务状态、锁定查询、保存回读和只读从库路径都绕过共享缓存。普通条件查询仍执行根 SQL，后续关联和临时属性可复用缓存。过滤参数沿用 `FilterManager` 的 `Ref` 语义。不可缓存的过滤器、后端不支持参数和字段过滤分别触发上游 `CacheAbandonedCallback` 的对应原因。对象缓存用 ID 属性报告原因。应用负责把租户等上下文传递到异步回调。按 ID 查询在借连接前捕获过滤参数，缓存加载跨越异步边界时再次校验，检测到参数变化就结束本次查询并报告错误。

**后端契约**　上游 `Cache.getAll` 同步返回 `Map`，`CacheEnvironment` 持有 JDBC 连接。[ReactiveCache](../jimmer-reactive-sql/src/main/java/io/github/flynndi/jimmer/reactive/cache/ReactiveCache.java) 把 I/O 改为 `CompletionStage`。必须使用整个 `Scope`（数据源、过滤器类型及参数）隔离键。`getAll` 原子返回命中值和共享版本，缺键表示未命中，存在且值为 `null` 表示已查无此行。`deleteAll` 清理本库指定键的所有参数组合，`invalidateAll` 清理本库整个区域。两者即便未找到条目也必须推进版本。`putAllIfUnchanged` 在共享后端原子比较版本并写入，冲突时返回 `false`。旧请求可以返回已读取的结果，不能用新版本重试旧值。应用需要提供具备该能力的非阻塞后端。测试使用可控内存实现，尚未接入 Redis。

### 事务缓存失效

[TC09b](DATABASE-TASKS.md#框架与数据库验收) 在五种外部数据库上显式开启事务缓存，验证框架事务回滚、提交和重复刷新。PostgreSQL 的默认库与 `inventory` 指向同一物理日志表，交叉刷新均未领取对方的记录。MySQL 8.4 和 MariaDB 11.4 的测试账号只获授 `test` 库权限，均已在关闭事务观测的环境通过。

`io.github.flynndi.jimmer.reactive.cache` 中的 `ReactiveCaches` 已实现 `ReactiveCacheInvalidator`。Quarkus 可在上述五种数据库上按库开启事务缓存。扩展按 `db-kind` 创建操作器，构建客户端时检查方言。[启动流程](../quarkus-jimmer-reactive/runtime/src/main/java/io/github/flynndi/jimmer/reactive/quarkus/runtime/cache/TransactionCacheLifecycle.java) 先在所有启用事务缓存的活动库上核对实际连接，再逐库初始化日志表。关闭结构校验也不会跳过这些检查。

允许只提供工厂、只提供应用失效处理器，或两者并用。两者并用时先清理客户端缓存，再调用应用处理器，全都成功才确认记录。应用处理器的 Stage 应在实际清理完成后结束。默认库使用默认处理器，命名库使用对应的 `@ReactiveDataSource` 处理器。下面为 inventory 启用消费。

```properties
quarkus.jimmer-reactive."inventory".transaction-cache.enabled=true
quarkus.jimmer-reactive."inventory".transaction-cache.batch-size=32
quarkus.jimmer-reactive."inventory".transaction-cache.flush-interval=1s
```

**MySQL 和 MariaDB 的运行条件**　使用 InnoDB 和 `FOR UPDATE SKIP LOCKED`。启动时先检查锁语法，再初始化日志表。应用账号需要相应的建表及日志读写权限，无需开启 `performance_schema` 或授予事务监控表的读取权限。

扩展在启动时使用该库的独立事务，通过产品默认方言的 `transCacheOperatorTableDDL` 在配置的默认 schema 或连接的当前命名空间中创建 `JIMMER_REACTIVE_CACHE_INVALIDATION` 表。启用后，每条 ORM 写命令都需要活动事务。核心在同一连接、同一事务内记录失效，涵盖单条/批量保存、级联和直接 UPDATE/DELETE。写前先记录整个数据源失效。已有事务监听器获得完整新旧行的直接 UPDATE、可通过 RETURNING 确认两端的中间表写入，可以在同一事务内将本条标记替换为对象与相关属性键，外键变更包含旧、新父键。已确认的零行操作只移除自己的标记。保存、级联、用户过滤器、Resolver 缓存、快照不完整、缺少 JSON 支持等情况保留整库清理。取消或通知失败不会清掉同一事务的其他记录。

**[TC 事务边界](DATABASE-TASKS.md#先验证框架的事务边界)**　`JimmerTransactionalPool` 负责核对数据源和连接归属。`VertxReactiveConnection` 在活动事务内捕获原 Vert.x Context 和事务对象。跨上下文恢复时，先回到原 Context，再核对取消状态和事务引用，随即提交语句。取消业务操作会阻止后续 SQL，已交给驱动的语句结束后连接才可复用。定时和手动消费各用 `pool.withTransaction`，取消等待不会提前释放行锁。缓存 SQL 不再读取数据库事务 ID。

独立构建客户端时，工厂只接通读写缓存。若数据会变化，应用须负责失效。使用事务日志时，按实际数据库选择带 `DatabaseProduct` 参数的构造器，省略产品的重载默认使用 PostgreSQL。通过 `setTransactionCacheOperator` 注册同名操作器，将消费回调接到 `client.getCaches()`，在调用方提供的事务中执行 `initialize` 并提交后再写业务数据，另用独立事务定期 `flush`。调用方必须等待操作完成后才能结束事务、归还或复用连接。外部 SQL 或其他进程的写入也须接入失效机制。[核心实现](../jimmer-reactive-sql/src/main/java/io/github/flynndi/jimmer/reactive/cache/ReactiveTransactionCacheOperator.java)

已知对象或属性键时，可调用 `operator.deleteAll(connection, typeOrProp, keys, reason)`，按数据源注入 `io.github.flynndi.jimmer.reactive.quarkus.cache.ReactiveCacheFlusher` 即可通过 `operator()` 取得同一实例，手动执行一批可在业务事务完成后订阅 `flush()` 返回的 `Uni<Integer>`，其结果为确认的记录数。精确键按主键类型使用 Jimmer JSON 编解码。默认编解码器需要 Jackson Databind，也可在独立构造操作器时传入 codec。整库失效无需序列化键。消费者按类型、属性与原因合并键。批内含有全域失效记录时，整库清理覆盖本批的精确键。业务回滚会撤销对应记录。Quarkus 使用逻辑数据源名分区，即使两个连接池指向同一数据库和 schema，各消费者也只确认本分区的记录。多个实例若共同服务一个数据源，应使用相同的数据源名和共享的缓存失效目标。

每个数据源独立定时消费。[TransactionCacheLog](../jimmer-reactive-sql/src/main/java/io/github/flynndi/jimmer/reactive/cache/TransactionCacheLog.java) 复用方言分页和驱动参数标记。SQL Server 通过 `UPDLOCK`、`READPAST` 和 `READCOMMITTEDLOCK` 领取记录，其他产品使用 `FOR UPDATE SKIP LOCKED`。缓存操作成功后，按数据源和本批领取的日志 ID 删除记录。删除行数与领取数不符时，消费事务回滚。缓存故障或消费进程在确认前退出会留下可重试记录，因此实现应允许重复清理。提交和清理之间存在短暂的旧值可见窗口。若多个节点各有本地缓存，失效回调需要把消息送达所有持有副本的节点。[消费与重放用例](../jimmer-reactive-vertx/src/test/java/io/github/flynndi/jimmer/reactive/vertx/postgres/PostgresTransactionCacheOperatorTest.java) · [按键清理用例](../quarkus-jimmer-reactive/integration-tests-java/src/test/java/io/github/flynndi/jimmer/reactive/quarkus/it/postgres/cache/KeyedCacheInvalidationTest.java)

### 版本演进

| 阶段 | 框架行为 | 对 Jimmer 的影响 |
| --- | --- | --- |
| Narayana JTA 和旧版 Panache | JTA 可延迟到异步返回值终止时完成事务。Hibernate Reactive 另有 `SessionFactory.withTransaction`、Panache `@WithTransaction` 等入口 | JTA 延迟完成本身不会把 Vert.x 连接绑定到数据库本地事务。Panache 的入口依赖其会话体系 |
| Quarkus 3.35 | 引入 `quarkus-reactive-transactions`，Hibernate Reactive 支持 `@Transactional` 和 `Uni`。池包装器与连接持有逻辑移入独立扩展。Quarkus REST 默认按返回类型选择执行线程 | 第三方 ORM 可复用事务拦截器与连接包装器 |
| Quarkus 4.0.1 | 使用 Vert.x 5，资源策略可通过 `isMarkedForRollback()` 提供回滚标记 | 本次验证的集成基线。扩展标记为 Preview，将框架运行时类型集中在 `quarkus-jimmer-reactive` |

依据见 [JTA 异步返回值](https://quarkus.io/guides/transaction#reactive-extensions)、[3.35 发布说明](https://quarkus.io/blog/quarkus-3-35-released/)、[共享事务连接的改动](https://github.com/quarkusio/quarkus/pull/53509)、[Vert.x 5 迁移](https://github.com/quarkusio/quarkus/commit/7fb1e03e1ab2182cdae03bd338e8ec8e556b7c47)、[回滚标记](https://github.com/quarkusio/quarkus/commit/014aeeb1f1580b528e276a3943efb12b13ef64da)和[扩展状态](https://quarkus.io/extensions/io.quarkus/quarkus-reactive-transactions/)。

### 声明式事务接入步骤

1. 独立扩展引入 `quarkus-reactive-transactions`，应用选择 `quarkus-reactive-pg-client` 等驱动。由 Quarkus 创建并注入 `io.vertx.sqlclient.Pool`。每个 Jimmer 客户端把同名池包装为 [JimmerTransactionalPool](../quarkus-jimmer-reactive/runtime/src/main/java/io/github/flynndi/jimmer/reactive/quarkus/runtime/JimmerTransactionalPool.java)，通过 Quarkus 的 `TransactionalContextPool.getConnection()` 取连接。[池包装入口](https://github.com/quarkusio/quarkus/blob/4.0.1/extensions/hibernate-reactive/runtime/src/main/java/io/quarkus/hibernate/reactive/runtime/customized/QuarkusReactiveConnectionPoolInitiator.java#L34)
2. 业务 CDI 方法使用 `jakarta.transaction.Transactional` 并返回 `Uni<T>`。**调用 CDI 代理方法和订阅返回的 Uni 都应在 EventLoop 上安全的 Vert.x duplicated context 内进行。**拦截器标记最外层调用，嵌套 `REQUIRED` 沿用该作用域。[事务拦截器](https://github.com/quarkusio/quarkus/blob/4.0.1/extensions/reactive-transactions/runtime/src/main/java/io/quarkus/reactive/transaction/runtime/TransactionalInterceptorBase.java#L56)
3. 用包装池的 `withConnection()` 或 `getConnection()` 获取连接。首次使用时，`ConnectionHolder` 获取真实连接并调用 `begin()`。后续调用复用同一包装连接。所有 SQL 通过 `conn.query()` 或 `conn.preparedQuery()` 执行。**直接调用包装池上的同名方法会转发到底层池，绕过当前事务。** [TransactionalContextPool](https://github.com/quarkusio/quarkus/blob/4.0.1/extensions/reactive-transactions/runtime/src/main/java/io/quarkus/reactive/transaction/runtime/pool/TransactionalContextPool.java#L37) · [ConnectionHolder](https://github.com/quarkusio/quarkus/blob/4.0.1/extensions/reactive-transactions/runtime/src/main/java/io/quarkus/reactive/transaction/runtime/pool/ConnectionHolder.java#L43)
4. 完成每次借用时，事务包装连接的 `close()` 会保留真实连接。最外层拦截器按返回结果、回滚标记及 `rollbackOn`、`dontRollbackOn` 规则结束事务，取消订阅走回滚路径。最后清理上下文并释放真实连接。[包装连接](https://github.com/quarkusio/quarkus/blob/4.0.1/extensions/reactive-transactions/runtime/src/main/java/io/quarkus/reactive/transaction/runtime/pool/TransactionalContextConnection.java) · [事务收尾](https://github.com/quarkusio/quarkus/blob/4.0.1/extensions/reactive-transactions/runtime/src/main/java/io/quarkus/reactive/transaction/runtime/TransactionalInterceptorBase.java#L90)

### MutinyJSqlClient 的订阅语义

**扩展的设计目标。** Quarkus 用户只注入 `MutinyJSqlClient`，就能用相同的方法名、参数和链式 DSL 完成 `ReactiveJSqlClient` 的全部公开业务操作。构造方法返回可继续组合的查询或命令。单结果操作返回惰性的 `Uni<T>`，Java 和 Kotlin 的根查询都提供 `stream()` 和指定批大小的重载，返回 `Multi`。在返回 `Uni` 的事务方法里消费流，详见[Quarkus 流式查询验收](BACKPRESSURE-TASKS.md#bq-验收记录)。`withConnection` 的回调接收绑定到该连接的 Mutiny 客户端，并用返回的 `Uni` 表达整段工作的生命周期。

Table、Predicate、Fetcher、子查询、触发器、分页工厂及保存结果沿用原类型，配置沿用核心 Builder 和 Quarkus 的数据源配置。扩展测试逐项核对客户端及其查询、实体和写命令的公开方法，包括投影重载和回调的泛型签名。[Mutiny API 对齐任务](QUARKUS-TASKS.md#mutiny-业务-api-对齐)

默认数据源直接注入 `MutinyJSqlClient`，命名数据源加上 `@ReactiveDataSource("inventory")`。`getEntities()`、单条与批量保存命令、实体删除命令、直接更新和删除均委托给同一数据源的核心客户端。[Mutiny 客户端](../quarkus-jimmer-reactive/runtime/src/main/java/io/github/flynndi/jimmer/reactive/quarkus/MutinyJSqlClient.java)

```java
@Inject
MutinyJSqlClient sqlClient;

@Transactional
public Uni<Book> saveAndRead(Book book) {
    return sqlClient.save(book).chain(saved ->
            sqlClient.findById(Book.class, saved.getModifiedEntity().id()));
}

public Uni<Page<String>> bookNames(int pageIndex) {
    var book = BookTable.$;
    return sqlClient.createQuery(book).orderBy(book.id()).select(book.name()).fetchPage(pageIndex, 20);
}
```

直接 DSL 的 Uni 每次执行同一条已构造的查询。核心在首次生成 SQL 时应用全局过滤器并冻结查询树。如果租户等过滤条件随订阅上下文变化，应在每次订阅内重新构造整条查询，例如 `Uni.createFrom().deferred(() -> bookNames(pageIndex))`。

每次订阅才开始本次执行，因此同一查询可以读到两次订阅之间提交的新值。重复订阅写操作也会再次写库。`chain` 只在保存成功后执行读取。需要原子性时，调用方可通过 `withConnection(connection, bound -> …)` 在自己的事务里串联操作。回调内使用 `bound`，返回整段工作对应的 Uni；订阅上下文传入回调，回调结束后绑定的客户端失效。声明式事务由扩展自动取当前事务的连接。[PostgreSQL 提交与回滚](../quarkus-jimmer-reactive/integration-tests-java/src/test/java/io/github/flynndi/jimmer/reactive/quarkus/it/postgres/transaction/TransactionalPoolTest.java)[连接作用域测试](../quarkus-jimmer-reactive/integration-tests-java/src/test/java/io/github/flynndi/jimmer/reactive/quarkus/it/mutiny/MutinyConnectionScopeTest.java)

[Quarkus 拦截器](https://github.com/quarkusio/quarkus/blob/4.0.1/extensions/reactive-transactions/runtime/src/main/java/io/quarkus/reactive/transaction/runtime/TransactionalInterceptorBase.java#L61-L89) 分两个时机工作。

- **调用代理时**，拦截器在创建 deferred Uni 之前同步检查 `Context.isOnEventLoopThread()`。从 JUnit 主线程或普通 Worker 调用 `bean.txMethod()` 会跳过响应式事务包装，此后切到 EventLoop 订阅也无法补回。
- **订阅时**，已进入响应式路径的拦截器检查订阅上下文，建立事务作用域，再调用业务方法。测试应把代理调用和订阅一起放进安全的 duplicated context。写操作要求事务时，可设置 `quarkus.jimmer-reactive.mutation-transaction-required=true`，在首条写入前检查活动事务。

Java 客户端已提供 `save(entity)` 和 `findById`。事务回调中通过绑定的客户端串行调用二者。普通按 ID 查询应用根实体过滤规则；保存命令内部回查忽略根用户过滤器，仍保留逻辑删除和关联过滤。[ReactiveEntitiesImpl](../jimmer-reactive-sql/src/main/java/io/github/flynndi/jimmer/reactive/impl/ReactiveEntitiesImpl.java)

### 资源策略和限制

两个返回 `Uni` 的 CDI 方法以 `REQUIRED` 嵌套时，共用同一个 PostgreSQL 连接和事务。内层可以读到外层刚写入的行，外层随后失败时两次写入一起回滚。[嵌套事务用例](../quarkus-jimmer-reactive/integration-tests-java/src/test/java/io/github/flynndi/jimmer/reactive/quarkus/it/postgres/transaction/NestedTransactionTest.java)

并发请求各用独立的安全 duplicated context 时，两笔事务可以同时写同一张表。PostgreSQL 默认隔离级别下，每笔事务只读到自己尚未提交的行。用第三条连接观察，一笔回滚、另一笔提交后，表中只剩提交方的记录。[并发隔离用例](../quarkus-jimmer-reactive/integration-tests-java/src/test/java/io/github/flynndi/jimmer/reactive/quarkus/it/postgres/transaction/ConcurrentTransactionTest.java)

提交或回滚由 Quarkus 按 `@Transactional` 规则决定。方法级 `rollbackOn` 可以覆盖异常类的 `@Rollback(false)`；同一个异常同时符合方法的两组规则时，`dontRollbackOn` 优先。即使事务按规则提交，调用方的 Uni 仍然以原异常失败。[回滚规则用例](../quarkus-jimmer-reactive/integration-tests-java/src/test/java/io/github/flynndi/jimmer/reactive/quarkus/it/postgres/transaction/TransactionRollbackRulesTest.java)

拦截器通过 `Instance<ReactiveResource>.get()` 查找唯一可解析的 CDI Bean。扩展启用且存在受支持的响应式数据源时，只注册一个优先级为 0 的 Singleton 后备资源。Jimmer 把 SQL 执行放入业务返回的 Uni 链，`beforeCommit()` 返回已完成的 Uni。[资源实现](../quarkus-jimmer-reactive/runtime/src/main/java/io/github/flynndi/jimmer/reactive/quarkus/runtime/JimmerReactiveResource.java)[资源解析](https://github.com/quarkusio/quarkus/blob/4.0.1/extensions/reactive-transactions/runtime/src/main/java/io/quarkus/reactive/transaction/runtime/TransactionalInterceptorRequired.java#L17)

**`afterCommit()` 不能作为提交成功信号。** 4.0.1 的拦截器通过 `eventually` 调用它，回滚和取消也会触发。扩展在这里移除传入上下文上的 `TRANSACTIONAL_METHOD_KEY` 和 Jimmer 的数据源标记。底层连接由 Quarkus 的拦截器释放。[事务缓存失效](#事务缓存失效) 通过业务事务内持久化的记录判断哪些清理需要执行。扩展注册事务资源时，会在构建期用 ArC 解析拦截器实际注入的默认资源。优先级更低的备用资源可共存。如果其他 Bean 取代 Jimmer 的清理实现，或者默认资源存在歧义，构建会报告冲突 Bean。集成 Hibernate Reactive 仍需单独验证两个 ORM 的清理职责。[扩展验证逻辑](../quarkus-jimmer-reactive/deployment/src/main/java/io/github/flynndi/jimmer/reactive/quarkus/deployment/JimmerReactiveProcessor.java) · [HibernateActionsStrategy](https://github.com/quarkusio/quarkus/blob/4.0.1/extensions/hibernate-reactive/runtime/src/main/java/io/quarkus/hibernate/reactive/runtime/transaction/HibernateActionsStrategy.java#L45)

4.0.1 的声明式响应式路径有以下边界。[官方限制](https://github.com/quarkusio/quarkus/blob/4.0.1/docs/src/main/asciidoc/hibernate-reactive.adoc#L537)

- 仅支持返回 `Uni` 的事务方法和 `REQUIRED` 传播。Jimmer 内部可以使用 `CompletionStage`，业务边界需要做延迟适配。
- PostgreSQL、MySQL、MariaDB、SQL Server 和 Oracle 的普通流式查询在订阅时捕获 Vert.x 上下文，首次正需求才由 Jimmer 借连接。Jimmer 按需求交付，驱动可预取或缓存整个结果。示例的 H2 JDBC 桥不支持流式查询，使用 `execute()` 或分页。需要在当前事务内追加 SQL 的关联和临时字段仅对 PostgreSQL、MySQL、MariaDB 开放。Resolver 可以在其他线程完成，交付结果时回到原 Vert.x 上下文。每批单独去重，逐行请求可能增加 SQL 次数。见[同连接追加查询](BACKPRESSURE-TASKS.md#bf-验收记录)。框架等待在途工作和游标清理结束后再释放连接。消费期间占用同一事务连接。根元素为 SQL NULL 会报错，需要保留可空列时可选择 Tuple。见[各库的流式查询边界](BACKPRESSURE.md)。可以在事务方法内用 `stream(64).select().first(3).collect().asList()` 返回 `Uni<List<Book>>`。直接返回 `Multi` 会在 CDI 代理处失败，返回 `Uni<Multi<Book>>` 会让事务在消费前结束。当前不提供依赖声明式事务的 HTTP 逐行响应。
- 提前结束时，[事务连接](../quarkus-jimmer-reactive/runtime/src/main/java/io/github/flynndi/jimmer/reactive/quarkus/runtime/JimmerTransactionalConnection.java)等待在途读取、游标和预处理语句关闭，再转交 Quarkus 发起的提交、回滚或连接关闭。需要追加查询时，还会登记负责装配的订阅。外层取消会停止后续查询，并等待最后一批 Resolver 完成，即使此时游标已关闭。流内取够行数属于成功，外层 `Uni` 取消会回滚。取消后驱动清理完成也不能把已读的部分行交给业务作为最终结果。
- 同一事务限一个数据源，使用本地事务，无 XA。Quarkus 4.0.1 每个事务上下文只持有一个连接。扩展记下第一次借用的数据源和对应的连接 Future；若另一个 Jimmer 数据源尝试加入，或当前连接的归属无法验证，借用在发送 SQL 前失败。
- 同一事务内的 SQL 顺序串联。避免默认线程池切换丢失上下文，以及多个并行分支共享同一事务。Panache 的 `@WithTransaction` 等机制与这里的声明式事务分开使用。
- 在原事务的安全 duplicated context 上取消 Uni 订阅会触发回滚。在 PostgreSQL 实测中，已经送达且等待表锁的 INSERT 会在解锁后执行，随后随事务回滚。后续 `chain` 中的写入没有启动，池归还原连接后，可在同一上下文提交新事务。[取消用例](../quarkus-jimmer-reactive/integration-tests-java/src/test/java/io/github/flynndi/jimmer/reactive/quarkus/it/postgres/transaction/TransactionCancellationTest.java)

Java APT 实体查询、保存、关联写入和声明式回滚也已在 macOS arm64 原生可执行文件和 PostgreSQL 上验证。独立的 `native-smoke` 模块通过 `-PsmokeDbKind` 选择单个驱动并配置本模块的数据源类型，Kotlin 原生应用继续使用具名 PostgreSQL 池。见[Native Image 冒烟与复现命令](QUARKUS-TASKS.md#quarkus-native-image-冒烟)和[逐库验收](DATABASE-TASKS.md#逐库验收)。

## 实验记录

### 独立查询原型

使用 Maven Central 的 Jimmer 0.12.5 和 0.12.6，独立 `demo` 包中的 TreeNode 由对应版本的 APT 生成。原型调用公开的 `stream(Connection)`，通过 JDK 动态代理收集 SQL 和参数，在 Vert.x 返回行集后再消费 Stream。两个版本都无需访问 Jimmer 私有成员，也无需 Hibernate 依赖。[Stream 准备](https://github.com/babyfish-ct/jimmer/blob/v0.12.6/project/jimmer-sql/src/main/java/org/babyfish/jimmer/sql/runtime/Selectors.java#L164) · [延迟读行与转换](https://github.com/babyfish-ct/jimmer/blob/v0.12.6/project/jimmer-sql/src/main/java/org/babyfish/jimmer/sql/runtime/Selectors.java#L378)

| 场景 | 结果及边界 |
| --- | --- |
| 参数和映射 | 单个数值参数、ID-only 关联、Tuple、空结果和 `limit(0)` 通过 |
| LEFT JOIN Fetch | 三行对象关系为 `Root → null`、`A → Root`、`B → Root` |
| 两条查询组装对象图 | 先查根节点，再按父 ID 查询子节点，手工通过 Draft 回填得到 `Root → [2, 9]` |
| 原生递归 Fetcher | 触发 Stream 的后续加载限制。手工串联两次查询仅证明对象回填可行 |
| 多个独立查询 | 并发发起后各自得到预期结果，检查了适配器 Statement 和 ResultSet 的关闭。该用例未在同一事务上并行执行 |

两轮原型都以 H2 内存库的 PostgreSQL 兼容端口提供数据库服务，JDBC 负责建表和准备数据。受 H2 字符串列二进制格式限制，字符串和 JOIN 场景使用无参数查询，预编译场景覆盖单个数值参数。真实 PostgreSQL 的类型、锁、隔离级别和驱动取消语义待验证。

### executeAsync 入口验证

这是评估单一 Client 方案时保留的历史实验。在临时目录中用 Jimmer 0.12.6 源码重新编译 `TypedRootQuery`，增加默认方法 `executeAsync(AsyncQueryExecutor executor)`，内部调用 `executor.execute(this)`。保留原有查询实现类与 APT 生成的模型，将独立查询原型的 8 处调用改成 `query.executeAsync(executor)`，执行器沿用原来的 `stream(Connection)` 适配器和 Vert.x 查询逻辑。

普通查询、按 ID 绑定参数、LEFT JOIN、Tuple、空结果、`limit(0)` 及手工串联两次查询的断言均通过，根节点的子 ID 为 `[2, 9]`。原生递归 Fetcher 仍被 Stream 的后续加载检查拒绝。这说明可以用很少的接口改动复用现有 DSL，实验依赖预先写好的执行器，不能据此估算完整异步引擎的工作量。

这次实验沿用 H2 的 PostgreSQL 兼容端口，只覆盖显式传入执行器的非事务查询。无参执行器注入、合并查询、分页、保存命令和真实 PostgreSQL 均未在此实验中验证。实验代码未加入项目。

### Quarkus 事务原型

Java 21、Quarkus 4.0.1、Jimmer 0.12.6、Vert.x 5.2.3、Mutiny 3.3.1、H2 2.5.252。使用 `@QuarkusTest` 和真实 CDI 拦截器，连接池最大连接数为 1。没有引入 Hibernate ORM、Hibernate Reactive 或 Narayana JTA。写入使用 Vert.x 预编译 SQL，读取使用 Jimmer 生成的查询和实体映射。

下表按同一个测试方法中的执行顺序记录。每次操作结束后，通过池重新查询已提交的 ID。测试包含一个刻意绕开事务的对照用例。所有断言均通过。

| 场景 | 事务内观测 | 结束后可见的 ID |
| --- | --- | --- |
| 两个 CDI Bean 嵌套写入 1、2 | 断言包装连接为同一实例且有活动事务，Jimmer 读到 2 | `[1, 2]` |
| 写入 3、4 后外层抛异常 | Jimmer 读到 4，随后两次写入一起回滚 | `[1, 2]` |
| 直接调用包装池写入 5 后抛异常 | 绕过事务，5 保留下来 | `[1, 2, 5]` |
| 写入 7、8 后取消订阅 | 已读到 8，在等待后续 Uni 时取消，两行回滚 | `[1, 2, 5]` |
| 同一上下文连续执行两个事务 | 10、11 成功，12、13 失败，第二次回滚未影响第一次 | `[1, 2, 5, 10, 11]` |
| 原生 `withTransaction` 写入 20 | 将回调连接交给 Jimmer，读到 20 后主动返回失败 | `[1, 2, 5, 10, 11]` |

事件循环上的 `@Transactional` 方法直接声明返回 `CompletionStage` 时，本次 CDI 代理抛出 `ClassCastException`。日志显示，事务成功、失败和取消三条路径都触发了 `afterCommit` 回调。取消用例发生在 SQL 已经执行完毕之后。

## 实施与验收

| 阶段 | 工作范围 | 通过条件 |
| --- | --- | --- |
| 1. 导入上游 | 记录 0.12.6 导入基线，保留生成代码所需签名、模型包名及许可证 | 在消费端用官方 Java APT 生成并编译模型，验证 Draft、Table 和 Fetcher 能用于响应式查询。KSP 在 Kotlin 阶段独立验收 |
| 2. 基础查询 | 从 `ReactiveJSqlClient` 接入两层查询接口、执行器、连接契约和 Vert.x PostgreSQL | 验证链式调用的返回类型和同步入口隔离。在真实 PostgreSQL 核对 SQL、参数顺序、结果和已加载字段，覆盖全局过滤、空结果、显式连接和失败释放 |
| 3. 最小 Fetcher | 验证多对一、一对多、递归分批和草稿回填 | `batch(2).depth(2)` 依次查根节点、父 ID 为 1 的子节点、父 ID 为 2 和 9 的子节点，共三条 SQL。交错请求的草稿和队列相互隔离 |
| 4. 最小 Save Command | 先插入书店，回填生成的 ID，再写入图书 | 核对外键、返回对象和影响行数。图书写入失败时验证外层事务整体回滚，另测无事务时的严格检查及自动提交行为 |
| 5. 扩展覆盖 | 补齐分页、DTO、Tuple、合并查询、直接 DML、批量保存、Upsert、乐观锁和触发器 | 断言响应式调用的 SQL 条数、参数、对象图、未加载字段、异常与返回值。补测数组、JSONB、时间类型和数据库错误恢复 |
| 6. 独立 Quarkus 集成 | 在 `quarkus-jimmer-reactive` 中接入 CDI、`MutinyJSqlClient`、框架事务和 Native Image | 对照核心客户端验收 Mutiny 的完整业务 API、未订阅零 SQL 和重复订阅状态隔离。用该入口验证框架事务、并发隔离、跨库拒绝、执行中取消、资源清理及重复依赖检测 |

第 2 阶段加入编译测试。正例将 `where(…).select(…).limit(…).execute()` 赋给 `CompletionStage<List<Book>>`，将根查询的 `exists()` 赋给 `CompletionStage<Boolean>`。反例要求把结果直接赋给 `List<Book>`、传入 `java.sql.Connection`、经 `reselect` 回调取回同步查询等代码编译失败。每新增一类查询或命令，同步补充边界测试。

第 3 阶段参照 [RecursiveTest.testFindTwoLevel](https://github.com/babyfish-ct/jimmer/blob/v0.12.6/project/jimmer-sql/src/test/java/org/babyfish/jimmer/sql/fetcher/RecursiveTest.java#L23)。第 3、4 阶段通过后再扩大公开 API。[Kotlin 验收清单](QUARKUS-TASKS.md#kotlin-兼容) 覆盖 KSP 消费端、协程查询、关联加载、实体保存和连接作用域。R2DBC 见 [Spring WebFlux 任务](SPRING-BOOT-TASKS.md)。MySQL 另行评估。
