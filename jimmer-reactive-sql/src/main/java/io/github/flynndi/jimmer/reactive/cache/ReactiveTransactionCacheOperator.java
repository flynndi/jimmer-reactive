package io.github.flynndi.jimmer.reactive.cache;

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
import org.babyfish.jimmer.sql.dialect.PostgresDialect;
import org.jspecify.annotations.Nullable;

import io.github.flynndi.jimmer.reactive.ReactiveConnection;
import io.github.flynndi.jimmer.reactive.ReactiveResultSet;
import io.github.flynndi.jimmer.reactive.impl.DeferredJsonCodec;

/** PostgreSQL transaction log for asynchronous cache invalidation. Each connection and transaction belongs to the caller. */
public final class ReactiveTransactionCacheOperator {

    public static final String TABLE_NAME = "JIMMER_REACTIVE_CACHE_INVALIDATION";

    private static final Pattern SCHEMA_IDENTIFIER = Pattern.compile("[\\p{L}_][\\p{L}\\p{N}_$]*|\"(?:[^\"\\x00]|\"\")+\"");

    private static final String DEFAULT_DATA_SOURCE = "<default>";

    private final String dataSource;
    private final String table;
    private final int batchSize;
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
        this.dataSource = Objects.requireNonNull(dataSource, "dataSource");
        if (batchSize < 1) {
            throw new IllegalArgumentException("batchSize must be positive");
        }
        if (schema != null && !schema.isEmpty() && !SCHEMA_IDENTIFIER.matcher(schema).matches()) {
            throw new IllegalArgumentException("Expected a PostgreSQL schema identifier: " + schema);
        }
        table = schema == null || schema.isEmpty() ? TABLE_NAME : schema + "." + TABLE_NAME;
        this.batchSize = batchSize;
        this.invalidator = Objects.requireNonNull(invalidator, "invalidator");
        this.jsonCodec = jsonCodec != null ? jsonCodec : new DeferredJsonCodec();
    }

    public String getDataSource() {
        return dataSource;
    }

    /** Run in a dedicated transaction at startup, then commit before the first writer or consumer. */
    public CompletionStage<Void> initialize(ReactiveConnection connection) {
        var problem = checkConnection(connection);
        if (problem != null)
            return CompletableFuture.failedFuture(problem);
        // Concurrent CREATE TABLE IF NOT EXISTS alone can race on PostgreSQL's catalog unique constraints.
        return connection
                .select("select pg_advisory_xact_lock(hashtextextended('jimmer-reactive-cache-invalidation-ddl', 0))",
                        List.of())
                .thenCompose(ignored -> connection.update("create table if not exists " + table + " (" +
                        "data_source text not null, id bigint generated always as identity, primary key (data_source, id), " +
                        "entity_type text, property_name text, " +
                        "keys_json text, reason text, check ((entity_type is null and property_name is null and " +
                        "keys_json is null and reason is null) or (entity_type is not null and keys_json is not null)))",
                        List.of()))
                .thenApply(ignored -> null);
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
        var sql = marked(connection, "insert into " + table,
                " (data_source) values (?) returning id, pg_current_xact_id()::text");
        return connection.select(sql, List.of(dataSource)).thenCompose(result -> {
            var marker = result.rows().getFirst();
            var changes = new LinkedHashMap<ImmutableProp, Set<Object>>();
            return work.apply((prop, key) -> changes.computeIfAbsent(prop, p -> new LinkedHashSet<>()).add(key))
                    .thenCompose(count -> {
                        if (cancelled.getAsBoolean() || !connection.isTransactionActive()) {
                            return CompletableFuture.completedFuture(count);
                        }
                        if (changes.isEmpty()) {
                            // An observed no-op, e.g. ON CONFLICT DO NOTHING, has no keys to invalidate.
                            return count == 0 ? removeMarker(connection, marker).thenApply(ignored -> count)
                                    : CompletableFuture.completedFuture(count);
                        }
                        return replaceMarker(connection, marker, changes, cancelled).thenApply(ignored -> count);
                    });
        });
    }

    private CompletionStage<Void> replaceMarker(
            ReactiveConnection connection, ReactiveResultSet.Row marker,
            Map<ImmutableProp, Set<Object>> changes, BooleanSupplier cancelled) {
        var args = new ArrayList<Object>();
        try {
            for (var entry : changes.entrySet()) {
                var prop = entry.getKey();
                var type = prop.getDeclaringType();
                args.add(dataSource);
                args.add(type.getJavaClass().getName());
                args.add(prop.isId() ? null : prop.getName());
                args.add(encodeKeys(type, entry.getValue()));
            }
        } catch (Exception unavailable) {
            // Optional JSON support or a custom ID codec may be absent. Keep the original marker.
            return CompletableFuture.completedFuture(null);
        }
        if (cancelled.getAsBoolean() || !connection.isTransactionActive())
            return CompletableFuture.completedFuture(null);
        String insert = marked(connection, "insert into " + table,
                " (data_source, entity_type, property_name, keys_json) values " +
                        String.join(", ", Collections.nCopies(changes.size(), "(?, ?, ?, ?)")));
        return connection.update(insert, args).thenCompose(inserted -> {
            if (inserted != changes.size() || cancelled.getAsBoolean() || !connection.isTransactionActive()) {
                return CompletableFuture.completedFuture(null);
            }
            return removeMarker(connection, marker);
        });
    }

    private CompletionStage<Void> removeMarker(ReactiveConnection connection, ReactiveResultSet.Row marker) {
        // Only this command owns the marker. A cancelled caller could already have ended the transaction.
        return connection.update(marked(connection, "delete from " + table,
                " where data_source = ? and id = ? and pg_current_xact_id()::text = ?"),
                List.of(dataSource, marker.get(0), marker.get(1))).thenApply(count -> null);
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
            var sql = marked(connection, "insert into " + table,
                    " (data_source, entity_type, property_name, keys_json, reason) values (?, ?, ?, ?, ?)");
            return connection.update(sql, Arrays.asList(dataSource, type.getJavaClass().getName(),
                    prop != null ? prop.getName() : null, json, reason)).thenApply(ignored -> null);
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
        String sql = marked(connection,
                "select id, entity_type, property_name, keys_json, reason, pg_current_xact_id()::text from " + table,
                " where data_source = ? order by id limit " + batchSize + " for update skip locked");
        return connection.select(sql, List.of(dataSource)).thenCompose(batch -> {
            var rows = batch.rows();
            if (rows.isEmpty())
                return CompletableFuture.completedFuture(0);
            Long[] ids = rows.stream().map(row -> (Long) row.get(0)).toArray(Long[]::new);
            String transaction = (String) rows.getFirst().get(5);
            // An external owner can cancel while the sink is in flight. Never acknowledge in a later transaction.
            return deliver(rows).thenCompose(ignored -> connection.update(
                    marked(connection, "delete from " + table,
                            " where data_source = ? and id = any(?::bigint[]) and pg_current_xact_id()::text = ?"),
                    List.of(dataSource, ids, transaction))).thenApply(count -> {
                        if (count != ids.length) {
                            throw new IllegalStateException("The transaction locking this cache invalidation batch has ended");
                        }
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
        return jsonCodec.writer().writeAsString(keys);
    }

    private static String marked(ReactiveConnection connection, String prefix, String suffix) {
        var positions = new ArrayList<Integer>();
        for (int i = 0; i < suffix.length(); i++) {
            if (suffix.charAt(i) == '?')
                positions.add(prefix.length() + i + 1);
        }
        return connection.renderSql(prefix + suffix, positions, positions.size());
    }

    private static @Nullable RuntimeException checkConnection(ReactiveConnection connection) {
        if (!connection.isTransactionActive())
            return new IllegalStateException("Cache invalidation requires an active transaction");
        String product = connection.databaseProductName();
        if (!PostgresDialect.isPostgres(product))
            return new UnsupportedOperationException("Transaction cache requires a PostgreSQL connection, got " +
                    (product != null ? product : "unknown database"));
        return null;
    }
}
