package org.babyfish.jimmer.sql.ast.impl.mutation;

import org.babyfish.jimmer.meta.ImmutableProp;
import org.babyfish.jimmer.runtime.ImmutableSpi;
import org.babyfish.jimmer.sql.ast.impl.render.BatchSqlBuilder;
import org.babyfish.jimmer.sql.ast.impl.value.PropertyGetter;
import org.babyfish.jimmer.sql.dialect.Dialect;
import org.babyfish.jimmer.sql.meta.SingleColumn;
import org.babyfish.jimmer.sql.meta.UserIdGenerator;
import org.babyfish.jimmer.sql.meta.impl.IdentityIdGenerator;
import org.babyfish.jimmer.sql.runtime.ReactiveJSqlClientImplementor;
import org.jspecify.annotations.Nullable;

import java.util.ArrayList;
import java.util.List;

/** One PostgreSQL identity insert. A pending parent key must be bound before execution. */
public final class InsertPlan {

    private final ImmutableProp idProp;
    private final String sql;
    private final List<Object> variables;
    private final List<Integer> variablePositions;
    private final int pendingIndex;

    private InsertPlan(ImmutableProp idProp, String sql, List<Object> variables, List<Integer> variablePositions, int pendingIndex) {
        this.idProp = idProp;
        this.sql = sql;
        this.variables = List.copyOf(variables);
        this.variablePositions = List.copyOf(variablePositions);
        this.pendingIndex = pendingIndex;
    }

    public static InsertPlan prepare(ReactiveJSqlClientImplementor client, ImmutableSpi entity) {
        return prepare(client, entity, null);
    }

    public static InsertPlan prepare(ReactiveJSqlClientImplementor client, ImmutableSpi entity, @Nullable ImmutableProp pending) {
        return prepare(client, entity, pending, List.of());
    }

    public static InsertPlan prepare(ReactiveJSqlClientImplementor client, ImmutableSpi entity,
                                     @Nullable ImmutableProp pending, List<PropertyGetter> returning) {
        var input = GeneratedIds.forInsert(client, entity);
        // An interceptor may already have received the generated ID.
        var generated = client.getGeneratorContext().getIdGenerator(entity.__type()) instanceof UserIdGenerator<?>;
        var columns = InsertColumns.of(client, input, pending, generated);
        var template = template(client, columns.shape(), pending, returning);
        return new InsertPlan(entity.__type().getIdProp(), template.sql(), template.mapper().variables(input),
                template.variablePositions(), columns.pendingIndex());
    }

    public static Shape batchShape(ReactiveJSqlClientImplementor client, Shape full, ImmutableSpi entity) {
        return InsertColumns.of(client, full, entity, null, true).shape();
    }

    public record Template(String sql, List<Integer> variablePositions, BatchSqlBuilder.VariableMapper mapper) {}

    public static Template batchTemplate(ReactiveJSqlClientImplementor client, Shape shape, List<PropertyGetter> returning) {
        return template(client, shape, null, returning);
    }

    private static Template template(ReactiveJSqlClientImplementor client, Shape shape, @Nullable ImmutableProp pending,
                                     List<PropertyGetter> returning) {
        var strategy = client.getMetadataStrategy();
        var type = shape.getType();
        var builder = BatchSqlBuilder.withVariablePositions(client);
        client.getDialect().insertReturning(new AbstractInsertReturningContext<>(builder, type.getTableName(strategy)) {
            @Override
            public boolean isIdOverridden() {
                return !shape.getIdGetters().isEmpty() &&
                        client.getGeneratorContext().getIdGenerator(type) instanceof IdentityIdGenerator;
            }

            @Override
            public Dialect.InsertReturningContext appendInsertedColumns() {
                for (var getter : shape.getGetters()) {
                    builder.separator().sql(getter);
                }
                return this;
            }

            @Override
            public Dialect.InsertReturningContext appendInsertingValues() {
                builder.enter(BatchSqlBuilder.ScopeType.TUPLE);
                for (var getter : shape.getGetters()) {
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
                for (var getter : returning) builder.sql(", ").sql(prefix).sql(getter);
                return this;
            }
        });
        var result = builder.build();
        return new Template(result.get_1(), List.copyOf(result.get_3()), result.get_2());
    }

    public InsertPlan withForeignKey(long id) {
        return withForeignKey(Long.valueOf(id));
    }

    public InsertPlan withForeignKey(Object id) {
        if (pendingIndex == -1) {
            throw new IllegalStateException("No foreign key to bind");
        }
        var bound = new ArrayList<>(variables);
        bound.set(pendingIndex, id);
        return new InsertPlan(idProp, sql, bound, variablePositions, -1);
    }

    public ImmutableProp idProp() {
        return idProp;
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
