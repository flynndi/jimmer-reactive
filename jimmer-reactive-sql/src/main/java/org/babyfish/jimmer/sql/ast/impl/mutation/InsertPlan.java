package org.babyfish.jimmer.sql.ast.impl.mutation;

import org.babyfish.jimmer.meta.ImmutableProp;
import org.babyfish.jimmer.runtime.ImmutableSpi;
import org.babyfish.jimmer.sql.ast.impl.render.BatchSqlBuilder;
import org.babyfish.jimmer.sql.dialect.Dialect;
import org.babyfish.jimmer.sql.meta.SingleColumn;
import org.babyfish.jimmer.sql.runtime.ReactiveJSqlClientImplementor;
import org.jspecify.annotations.Nullable;

import java.util.ArrayList;
import java.util.List;

/** One PostgreSQL identity insert. A pending parent key must be bound before execution. */
public final class InsertPlan {

    private final String sql;
    private final List<Object> variables;
    private final List<Integer> variablePositions;
    private final int pendingIndex;

    private InsertPlan(String sql, List<Object> variables, List<Integer> variablePositions, int pendingIndex) {
        this.sql = sql;
        this.variables = List.copyOf(variables);
        this.variablePositions = List.copyOf(variablePositions);
        this.pendingIndex = pendingIndex;
    }

    public static InsertPlan prepare(ReactiveJSqlClientImplementor client, ImmutableSpi entity) {
        return prepare(client, entity, null);
    }

    public static InsertPlan prepare(ReactiveJSqlClientImplementor client, ImmutableSpi entity, @Nullable ImmutableProp pending) {
        var columns = InsertColumns.of(client, entity, pending);
        var strategy = client.getMetadataStrategy();
        var type = entity.__type();
        var builder = BatchSqlBuilder.withVariablePositions(client);
        client.getDialect().insertReturning(new AbstractInsertReturningContext<>(builder, type.getTableName(strategy)) {
            @Override
            public Dialect.InsertReturningContext appendInsertedColumns() {
                for (var getter : columns.getters()) {
                    builder.separator().sql(getter);
                }
                return this;
            }

            @Override
            public Dialect.InsertReturningContext appendInsertingValues() {
                builder.enter(BatchSqlBuilder.ScopeType.TUPLE);
                for (var getter : columns.getters()) {
                    builder.separator();
                    if (getter.prop() == pending) {
                        // The FK is supplied after the parent insert. Keep the ordinary column marker.
                        builder.defaultVariable(getter);
                    } else {
                        builder.variable(getter);
                    }
                }
                builder.leave();
                return this;
            }

            @Override
            public Dialect.InsertReturningContext appendReturning(String prefix) {
                builder.sql(prefix).sql(type.getIdProp().<SingleColumn>getStorage(strategy).getName());
                return this;
            }
        });
        var result = builder.build();
        return new InsertPlan(result.get_1(), result.get_2().variables(entity), result.get_3(), columns.pendingIndex());
    }

    public InsertPlan withForeignKey(long id) {
        if (pendingIndex == -1) {
            throw new IllegalStateException("No foreign key to bind");
        }
        var bound = new ArrayList<>(variables);
        bound.set(pendingIndex, id);
        return new InsertPlan(sql, bound, variablePositions, -1);
    }

    public String sql() {
        return sql;
    }

    public List<Object> variables() {
        if (pendingIndex != -1) {
            throw new IllegalStateException("The parent ID is still pending");
        }
        return variables;
    }

    public List<Integer> variablePositions() {
        return variablePositions;
    }
}
