package io.github.flynndi.jimmer.reactive.r2dbc;

import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.Flow;

import org.babyfish.jimmer.impl.util.Classes;
import org.babyfish.jimmer.sql.dialect.PostgresDialect;
import org.babyfish.jimmer.sql.runtime.DbLiteral;
import org.jspecify.annotations.Nullable;

import io.github.flynndi.jimmer.reactive.ReactiveConnection;
import io.github.flynndi.jimmer.reactive.ReactiveExecutor;
import io.github.flynndi.jimmer.reactive.ReactiveResultSet;
import io.r2dbc.spi.Parameters;

/** Preserve SQL NULL types before the delegate unwraps Jimmer literals. */
public final class R2dbcReactiveExecutor implements ReactiveExecutor {

    public static final R2dbcReactiveExecutor INSTANCE = new R2dbcReactiveExecutor(DEFAULT);

    private final ReactiveExecutor delegate;

    public R2dbcReactiveExecutor(ReactiveExecutor delegate) {
        this.delegate = Objects.requireNonNull(delegate, "delegate");
    }

    @Override
    public CompletionStage<ReactiveResultSet> select(ReactiveConnection connection, String sql, List<@Nullable Object> args) {
        return delegate.select(connection, sql, typed(connection, args));
    }

    @Override
    public CompletionStage<Void> stream(ReactiveConnection connection, String sql, List<@Nullable Object> args,
            int batchSize, Flow.Subscriber<? super ReactiveResultSet.Row> subscriber) {
        return delegate.stream(connection, sql, typed(connection, args), batchSize, subscriber);
    }

    @Override
    public CompletionStage<Integer> update(ReactiveConnection connection, String sql, List<@Nullable Object> args) {
        return delegate.update(connection, sql, typed(connection, args));
    }

    @Override
    public CompletionStage<Object> insertReturningKey(
            ReactiveConnection connection, String sql, List<@Nullable Object> args, String column) {
        return delegate.insertReturningKey(connection, sql, typed(connection, args), column);
    }

    @Override
    public CompletionStage<List<ReactiveResultSet>> selectBatch(
            ReactiveConnection connection, String sql, List<List<@Nullable Object>> rows) {
        return delegate.selectBatch(connection, sql, rows.stream().map(args -> typed(connection, args)).toList());
    }

    private static List<@Nullable Object> typed(ReactiveConnection connection, List<@Nullable Object> args) {
        List<Object> copy = null;
        boolean postgres = false;
        for (int i = 0; i < args.size(); i++) {
            if (args.get(i) instanceof DbLiteral.DbNull literal) {
                if (copy == null) {
                    copy = new ArrayList<>(args);
                    postgres = connection instanceof R2dbcReactiveConnection db ? db.isPostgres()
                            : PostgresDialect.isPostgres(connection.databaseProductName());
                }
                Class<?> type = Classes.boxTypeOf(literal.getType());
                copy.set(i, Parameters.in(postgres ? R2dbcPostgresDialect.nullType(type) : type));
            }
        }
        return copy != null ? copy : args;
    }
}
