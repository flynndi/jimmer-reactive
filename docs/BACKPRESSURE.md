# 流式查询与背压

Vert.x 支持在 PostgreSQL、MySQL、MariaDB、SQL Server 和 Oracle 上执行单条只读流式查询。R2DBC 还支持 H2。`stream()` 和 `stream(batchSize)` 只差批大小。无参重载使用客户端的默认值，初始值为 128。显式批大小必须为正数。

**Quarkus 的 H2 示例使用 Vert.x JDBC 桥，不支持流式查询。** 在有效事务中订阅并请求数据时，两个重载都会在发送 SQL 前报告 `UnsupportedOperationException`。请用 `execute()` 或分页。Spring 的 H2 R2DBC 仍可使用两个流式重载。

**需要限制行数时，用查询的 `limit`。** 例如，取前 20 本书可以这样写。

```java
var book = BookTable.$;
var rows = sql.createQuery(book)
        .orderBy(book.id())
        .select(book)
        .limit(20)
        .stream(8);
```

SQL 最多返回 20 行。Jimmer 按下游需求交付行，向驱动请求按 8 行分批抓取。驱动可以预取更多行，甚至一次返回全部结果。用 `take(20)` 或 `select().first(20)` 提前结束消费时，数据库可能已经执行完整条查询。

## 在事务中消费

一次订阅独立执行一次查询。消费期间保持事务有效，直到驱动清理完成。慢消费者会一直占用连接。根元素不能为 `null`，可以用 Tuple 包含可空列。

- **Spring WebFlux** 可以从 Spring 代理的 `@Transactional` 方法直接返回 `Flux`。见 [Java 和 Kotlin 示例](SPRING-BOOT-DESIGN.md#流式查询的事务边界)。
- **Quarkus 4.0.1** 在安全的 Vert.x duplicated context 上调用 CDI 事务方法，在该方法返回的 `Uni` 内消费 `Multi`。例如 `rows.select().first(2).collect().asList()`。避免从事务方法直接返回 `Multi`。见 [Quarkus 事务验收](BACKPRESSURE-TASKS.md#bq-验收记录)。
- **Java 核心和 Kotlin 协程** 在事务连接有效时订阅 `Flow.Publisher` 或收集 Kotlin `Flow`。使用 `withConnection` 时，在回调结束前完成消费。见 [Kotlin 示例](BACKPRESSURE-TASKS.md#bk-验收记录)。

## 驱动差异

下表记录本项目测试版本的行为。批大小无法限定整个应用的内存占用。驱动和下游算子都可能缓存行，大批量导出前建议按实际驱动版本、行宽和 SQL 形态验证。

| 数据库 | Vert.x 5.2.3 | R2DBC |
| --- | --- | --- |
| PostgreSQL | 通过游标按需读取 | 1.1.3.RELEASE 可能预取额外批次 |
| MySQL | 使用服务端游标 | 1.4.3 取消后仍可能抓取并丢弃剩余响应 |
| MariaDB | 共用 MySQL 游标 | 1.4.2 忽略 `fetchSize`。服务端预处理配合管线执行时，取消后曾出现解码错误 |
| SQL Server | 部分 SQL 会回退为直接执行。Jimmer 保留返回的行迭代器，按需求继续交付 | 1.0.7.RELEASE 普通查询可使用游标。多语句回退直接执行时，暂停大结果可能导致驱动断连 |
| Oracle | JDBC 预取可能超过游标请求量 | 1.3.0 支持普通列。流式读取不支持 BLOB、CLOB、NCLOB |
| H2 | JDBC 桥不支持流式查询，可使用列表查询和分页 | 1.1.0.RELEASE 可能在首次交付前完成全部求值 |

取消会停止下游交付。驱动可能需要继续读取剩余响应或关闭游标。Jimmer 等待清理结束，连接和事务仍归原所有者管理。驱动报错时不会自动改用列表查询或重放已交付的行。

## Fetcher 和临时字段

能在根 SQL 中完成的 JOIN 投影适用上表。需要在根流暂停时用同一事务连接执行额外 SQL 的 Fetcher 或 Resolver，当前支持 **Vert.x PostgreSQL、MySQL、MariaDB 和 R2DBC Oracle 普通列**。这时 Jimmer 按需求和批大小组装关联，逐行请求可能增加查询次数。

其他组合会在根 SQL 执行前拒绝需要追加查询的投影。例如 PostgreSQL R2DBC 会把第二条 SQL 排在根查询之后，先等待第二条 SQL 会使两者互相等待。可以改用单条 SQL 的投影、分页或 `execute()`。

详细记录见[六库实测](BACKPRESSURE-TASKS.md#bx-验收记录)和[同连接追加查询](BACKPRESSURE-TASKS.md#bf-验收记录)。驱动包中的 [Vert.x 说明](../jimmer-reactive-vertx/src/main/java/io/github/flynndi/jimmer/reactive/vertx/package-info.java)和 [R2DBC 说明](../jimmer-reactive-r2dbc/src/main/java/io/github/flynndi/jimmer/reactive/r2dbc/package-info.java)随源码发布。
