package io.github.flynndi.jimmer.reactive.r2dbc;

import io.github.flynndi.jimmer.reactive.ReactiveConnection;
import io.github.flynndi.jimmer.reactive.ReactiveExecutor;
import io.github.flynndi.jimmer.reactive.ReactiveResultSet;
import io.github.flynndi.jimmer.reactive.runtime.PostgresJsonDialect.Jsonb;
import io.github.flynndi.jimmer.reactive.runtime.PostgresParameters;
import io.r2dbc.postgresql.codec.Json;
import io.r2dbc.spi.Parameters;
import org.babyfish.jimmer.impl.util.Classes;
import org.babyfish.jimmer.sql.runtime.DbLiteral;
import org.jspecify.annotations.Nullable;

import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.CompletionStage;

/** Preserve SQL NULL types before the delegate unwraps Jimmer literals. */
public final class R2dbcReactiveExecutor implements ReactiveExecutor {

    public static final R2dbcReactiveExecutor INSTANCE = new R2dbcReactiveExecutor(DEFAULT);

    private final ReactiveExecutor delegate;

    public R2dbcReactiveExecutor(ReactiveExecutor delegate) {
        this.delegate = Objects.requireNonNull(delegate, "delegate");
    }

    @Override
    public CompletionStage<ReactiveResultSet> select(ReactiveConnection connection, String sql, List<@Nullable Object> args) {
        return delegate.select(connection, sql, typed(args));
    }

    @Override
    public CompletionStage<Integer> update(ReactiveConnection connection, String sql, List<@Nullable Object> args) {
        return delegate.update(connection, sql, typed(args));
    }

    @Override
    public CompletionStage<List<ReactiveResultSet>> selectBatch(
            ReactiveConnection connection, String sql, List<List<@Nullable Object>> rows
    ) {
        return delegate.selectBatch(connection, sql, rows.stream().map(R2dbcReactiveExecutor::typed).toList());
    }

    private static List<@Nullable Object> typed(List<@Nullable Object> args) {
        List<Object> copy = null;
        for (int i = 0; i < args.size(); i++) {
            if (args.get(i) instanceof DbLiteral.DbNull literal) {
                if (copy == null) {
                    copy = new ArrayList<>(args);
                }
                Class<?> type = Classes.boxTypeOf(literal.getType());
                copy.set(i, Parameters.in(type == Jsonb.class ? Json.class : PostgresParameters.nativeType(type)));
            }
        }
        return copy != null ? copy : args;
    }
}
