package io.github.flynndi.jimmer.reactive.cache;

import static io.github.flynndi.jimmer.reactive.cache.TransactionCacheLog.marked;

import java.util.*;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.function.BiConsumer;
import java.util.function.BooleanSupplier;
import java.util.function.Function;
import java.util.regex.Pattern;

import org.babyfish.jimmer.impl.util.Classes;
import org.babyfish.jimmer.jackson.codec.JsonCodec;
import org.babyfish.jimmer.meta.ImmutableProp;
import org.babyfish.jimmer.meta.ImmutableType;
import org.babyfish.jimmer.sql.dialect.Dialect;
import org.jspecify.annotations.Nullable;

import io.github.flynndi.jimmer.reactive.ReactiveConnection;
import io.github.flynndi.jimmer.reactive.ReactiveResultSet;
import io.github.flynndi.jimmer.reactive.impl.DeferredJsonCodec;
import io.github.flynndi.jimmer.reactive.runtime.DatabaseProduct;

/** Transaction log for asynchronous cache invalidation. Each connection and transaction belongs to the caller. */
public final class ReactiveTransactionCacheOperator {

    public static final String TABLE_NAME = "JIMMER_REACTIVE_CACHE_INVALIDATION";

    private static final Pattern SCHEMA_IDENTIFIER = Pattern.compile("[\\p{L}_][\\p{L}\\p{N}_$]*|\"(?:[^\"\\x00]|\"\")+\"");

    public static final String DEFAULT_DATA_SOURCE = "<default>";

    private final String dataSource;
    private final String table;
    private final TransactionCacheLog log;
    private final ReactiveCacheInvalidator invalidator;
    private final JsonCodec<?> jsonCodec;

    public ReactiveTransactionCacheOperator(@Nullable String schema, int batchSize, ReactiveCacheInvalidator invalidator) {
        this(DEFAULT_DATA_SOURCE, schema, batchSize, invalidator, null);
    }

    public ReactiveTransactionCacheOperator(@Nullable String schema, int batchSize, ReactiveCacheInvalidator invalidator,
            @Nullable JsonCodec<?> jsonCodec) {
        this(DEFAULT_DATA_SOURCE, schema, batchSize, invalidator, jsonCodec);
    }

    public ReactiveTransactionCacheOperator(String dataSource, @Nullable String schema, int batchSize,
            ReactiveCacheInvalidator invalidator) {
        this(dataSource, schema, batchSize, invalidator, null);
    }

    public ReactiveTransactionCacheOperator(String dataSource, @Nullable String schema, int batchSize,
            ReactiveCacheInvalidator invalidator, @Nullable JsonCodec<?> jsonCodec) {
        this(DatabaseProduct.POSTGRESQL, dataSource, schema, batchSize, invalidator, jsonCodec);
    }

    public ReactiveTransactionCacheOperator(DatabaseProduct product, String dataSource, @Nullable String schema,
            int batchSize, ReactiveCacheInvalidator invalidator, @Nullable JsonCodec<?> jsonCodec) {
        this.dataSource = Objects.requireNonNull(dataSource, "dataSource");
        if (dataSource.isBlank() || !dataSource.equals(dataSource.strip()))
            throw new IllegalArgumentException("Expected a nonblank, trimmed data source name");
        if (batchSize < 1) {
            throw new IllegalArgumentException("batchSize must be positive");
        }
        if (schema != null && !schema.isEmpty() && !SCHEMA_IDENTIFIER.matcher(schema).matches()) {
            throw new IllegalArgumentException("Expected a schema identifier: " + schema);
        }
        if (schema != null && schema.startsWith("\"")
                && (product == DatabaseProduct.MYSQL || product == DatabaseProduct.MARIADB)) {
            schema = "`" + schema.substring(1, schema.length() - 1).replace("\"\"", "\"").replace("`", "``") + "`";
        }
        table = schema == null || schema.isEmpty() ? TABLE_NAME : schema + "." + TABLE_NAME;
        this.log = new TransactionCacheLog(product, product.defaultDialect(), table, dataSource, batchSize);
        this.invalidator = Objects.requireNonNull(invalidator, "invalidator");
        this.jsonCodec = jsonCodec != null ? jsonCodec : new DeferredJsonCodec();
    }

    public String getDataSource() {
        return dataSource;
    }

    /** Check the physical connection of each selected pool before initializing any log. */
    public CompletionStage<Void> verify(ReactiveConnection connection) {
        var problem = checkConnection(connection);
        if (problem != null)
            return CompletableFuture.failedFuture(problem);
        return log.verify(connection);
    }

    /** Run in a dedicated transaction at startup, then commit before the first writer or consumer. */
    public CompletionStage<Void> initialize(ReactiveConnection connection) {
        var problem = checkConnection(connection);
        if (problem != null)
            return CompletableFuture.failedFuture(problem);
        return log.initialize(connection);
    }

    public static final class DialectMismatchException extends IllegalStateException {
        private DialectMismatchException(String message) {
            super(message);
        }
    }

    public void validateDialect(Dialect dialect) {
        if (!log.product().matches(dialect))
            throw new DialectMismatchException(
                    "Transaction cache for " + log.product() + " conflicts with " + dialect.getClass().getName());
    }

    /** Queue a conservative invalidation for a command that can affect objects and associations. */
    public CompletionStage<Void> recordAll(ReactiveConnection connection) {
        var problem = checkConnection(connection);
        if (problem != null)
            return CompletableFuture.failedFuture(problem);
        var sql = marked(connection, "insert into " + table, " (data_source) values (?)");
        return connection.update(sql, List.of(dataSource)).thenApply(ignored -> null);
    }

    /**
     * Collect keys from a single command with complete transaction events. An ID property
     * identifies an object cache, an association property identifies its owner cache.
     */
    public CompletionStage<Integer> recordChanges(
            ReactiveConnection connection, BooleanSupplier cancelled,
            Function<BiConsumer<ImmutableProp, Object>, CompletionStage<Integer>> work) {
        var problem = checkConnection(connection);
        if (problem != null)
            return CompletableFuture.failedFuture(problem);
        return log.marker(connection).thenCompose(marker -> {
            if (cancelled.getAsBoolean() || !connection.isTransactionActive())
                return CompletableFuture.failedFuture(new java.util.concurrent.CancellationException());
            var changes = new LinkedHashMap<ImmutableProp, Set<Object>>();
            return work.apply((prop, key) -> changes.computeIfAbsent(prop, p -> new LinkedHashSet<>()).add(key))
                    .thenCompose(count -> {
                        if (cancelled.getAsBoolean() || !connection.isTransactionActive()) {
                            return CompletableFuture.completedFuture(count);
                        }
                        if (changes.isEmpty()) {
                            // An observed no-op, e.g. ON CONFLICT DO NOTHING, has no keys to invalidate.
                            return count == 0
                                    ? log.acknowledge(connection, List.of(marker.id()), marker.transaction())
                                            .thenApply(ignored -> count)
                                    : CompletableFuture.completedFuture(count);
                        }
                        return replaceMarker(connection, marker.id(), marker.transaction(), changes, cancelled)
                                .thenApply(ignored -> count);
                    });
        });
    }

    private CompletionStage<Void> replaceMarker(
            ReactiveConnection connection, Object id, String transaction,
            Map<ImmutableProp, Set<Object>> changes, BooleanSupplier cancelled) {
        var rows = new ArrayList<List<Object>>();
        try {
            for (var entry : changes.entrySet()) {
                var prop = entry.getKey();
                var type = prop.getDeclaringType();
                rows.add(Arrays.asList(dataSource, type.getJavaClass().getName(),
                        prop.isId() ? null : prop.getName(), encodeKeys(type, entry.getValue()), null));
            }
        } catch (Exception unavailable) {
            // A missing codec or unrepresentable key leaves the conservative marker in place.
            return CompletableFuture.completedFuture(null);
        }
        CompletionStage<Integer> inserted = CompletableFuture.completedFuture(0);
        for (var row : rows) {
            inserted = inserted.thenCompose(n -> cancelled.getAsBoolean() || !connection.isTransactionActive()
                    ? CompletableFuture.completedFuture(n)
                    : log.insertKeys(connection, row, transaction).thenApply(count -> n + count));
        }
        return inserted.thenCompose(n -> {
            if (n != rows.size() || cancelled.getAsBoolean())
                return CompletableFuture.completedFuture(null);
            return log.acknowledge(connection, List.of(id), transaction).thenApply(ignored -> null);
        });
    }

    public CompletionStage<Void> deleteAll(ReactiveConnection connection, ImmutableType type,
            Collection<?> ids, @Nullable String reason) {
        return recordKeys(connection, type, null, ids, reason);
    }

    public CompletionStage<Void> deleteAll(ReactiveConnection connection, ImmutableProp prop,
            Collection<?> ownerIds, @Nullable String reason) {
        return recordKeys(connection, prop.getDeclaringType(), prop, ownerIds, reason);
    }

    private CompletionStage<Void> recordKeys(ReactiveConnection connection, ImmutableType type,
            @Nullable ImmutableProp prop, Collection<?> ids, @Nullable String reason) {
        if (ids.isEmpty())
            return CompletableFuture.completedFuture(null);
        var problem = checkConnection(connection);
        if (problem != null)
            return CompletableFuture.failedFuture(problem);
        try {
            String json = encodeKeys(type, new LinkedHashSet<>(ids));
            return log.insertKeys(connection, Arrays.asList(dataSource, type.getJavaClass().getName(),
                    prop != null ? prop.getName() : null, json, reason), null).thenApply(ignored -> null);
        } catch (Exception failure) {
            return CompletableFuture.failedFuture(failure);
        }
    }

    /**
     * Deliver one batch from a fresh transaction on the same data source. Commit on success and roll back
     * on failure. If delivery succeeds but commit fails, the next worker repeats the same invalidation.
     */
    public CompletionStage<Integer> flush(ReactiveConnection connection) {
        var problem = checkConnection(connection);
        if (problem != null)
            return CompletableFuture.failedFuture(problem);
        return log.claim(connection).thenCompose(batch -> {
            var rows = batch.rows();
            if (rows.isEmpty())
                return CompletableFuture.completedFuture(0);
            var ids = rows.stream().map(row -> row.get(0)).toList();
            String transaction = (String) rows.getFirst().get(5);
            if (transaction == null || rows.stream().anyMatch(row -> !transaction.equals(row.get(5))))
                throw new IllegalStateException("Unable to identify the transaction locking the cache log");
            return deliver(rows).thenCompose(ignored -> log.acknowledge(connection, ids, transaction))
                    .thenApply(count -> {
                        if (count != ids.size())
                            throw new IllegalStateException("The transaction locking this cache invalidation batch has ended");
                        return count;
                    });
        });
    }

    private CompletionStage<Void> deliver(List<ReactiveResultSet.Row> rows) {
        if (rows.stream().anyMatch(row -> row.get(1) == null)) {
            return invalidator.invalidateAll();
        }
        var groups = new LinkedHashMap<Target, Set<Object>>();
        try {
            for (var row : rows) {
                var type = ImmutableType.get(Class.forName((String) row.get(1), false,
                        Thread.currentThread().getContextClassLoader()));
                var prop = row.get(2) != null ? type.getProp((String) row.get(2)) : null;
                var keys = jsonCodec.readerForListOf(type.getIdProp().getElementClass()).read((String) row.get(3));
                var target = new Target(type, prop, (String) row.get(4));
                groups.computeIfAbsent(target, it -> new LinkedHashSet<>()).addAll(keys);
            }
        } catch (Exception failure) {
            return CompletableFuture.failedFuture(failure);
        }
        CompletionStage<Void> stage = CompletableFuture.completedFuture(null);
        for (var entry : groups.entrySet()) {
            var target = entry.getKey();
            stage = stage.thenCompose(ignored -> invalidator.invalidateKeys(target.type(), target.prop(),
                    Collections.unmodifiableSet(entry.getValue()), target.reason()));
        }
        return stage;
    }

    private record Target(ImmutableType type, @Nullable ImmutableProp prop, @Nullable String reason) {
    }

    private String encodeKeys(ImmutableType type, Set<?> keys) throws Exception {
        var keyType = Classes.boxTypeOf(type.getIdProp().getElementClass());
        if (!keys.stream().allMatch(keyType::isInstance)) {
            throw new IllegalArgumentException("Expected " + keyType.getTypeName() + " cache keys for " + type);
        }
        String json = jsonCodec.writer().writeAsString(keys);
        if (log.product() == DatabaseProduct.ORACLE && json.getBytes(java.nio.charset.StandardCharsets.UTF_8).length > 4000)
            throw new IllegalArgumentException("Oracle cache key payload exceeds 4000 bytes");
        return json;
    }

    private @Nullable RuntimeException checkConnection(ReactiveConnection connection) {
        if (!connection.isTransactionActive())
            return new IllegalStateException("Cache invalidation requires an active transaction");
        String product = connection.databaseProductName();
        if (DatabaseProduct.fromName(product) != log.product())
            return new UnsupportedOperationException("Transaction cache requires a " + log.product() + " connection, got " +
                    (product != null ? product : "unknown database"));
        return null;
    }
}
