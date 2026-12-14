package org.babyfish.jimmer.sql.ast.impl.mutation;

import java.util.ArrayList;
import java.util.List;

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

/** One INSERT with the ID source chosen before the first write. */
public record InsertPlan(ImmutableProp idProp, String sql, List<Object> variables, List<Integer> variablePositions,
        int pendingIndex, boolean returnsRows, String idColumn, @Nullable Object assignedId, @Nullable String sequenceSql) {

    public InsertPlan {
        variables = List.copyOf(variables);
        variablePositions = List.copyOf(variablePositions);
    }

    public static InsertPlan prepare(ReactiveJSqlClientImplementor client, ImmutableSpi entity) {
        return prepare(client, entity, null);
    }

    public static InsertPlan prepare(ReactiveJSqlClientImplementor client, ImmutableSpi entity,
            @Nullable ImmutableProp pending) {
        return prepare(client, entity, pending, List.of());
    }

    public static InsertPlan prepare(ReactiveJSqlClientImplementor client, ImmutableSpi entity,
            @Nullable ImmutableProp pending, List<PropertyGetter> returning) {
        var input = GeneratedIds.forInsert(client, entity);
        // An interceptor may already have received the generated ID.
        var generated = client.getGeneratorContext().getIdGenerator(entity.__type()) instanceof UserIdGenerator<?>;
        var columns = InsertColumns.of(client, input, pending, pending == null || generated);
        String sequenceSql = GeneratedIds.sequenceSql(client, input);
        var template = template(client, columns.shape(), pending, returning, sequenceSql != null);
        return bind(client, input, template, columns.pendingIndex(), sequenceSql);
    }

    private static InsertPlan bind(ReactiveJSqlClientImplementor client, ImmutableSpi input, Template template,
            int pendingIndex, @Nullable String sequenceSql) {
        var id = input.__type().getIdProp();
        var column = id.<SingleColumn> getStorage(client.getMetadataStrategy()).getName();
        return new InsertPlan(id, template.sql(), template.mapper().variables(input), template.variablePositions(),
                pendingIndex, client.getDialect().isInsertReturningSupported(), column,
                input.__isLoaded(id.getId()) ? GeneratedIds.requireValue(id, input.__get(id.getId())) : null, sequenceSql);
    }

    /** Versioned and intercepted saves use the same insert and key handling with their own column context. */
    public static InsertPlan scalar(ReactiveJSqlClientImplementor client, ImmutableSpi input,
            BatchSqlBuilder builder, Dialect.InsertReturningContext context, @Nullable String sequenceSql) {
        return bind(client, input, render(client.getDialect(), builder, context), -1, sequenceSql);
    }

    public static Shape batchShape(ReactiveJSqlClientImplementor client, Shape full, ImmutableSpi entity) {
        return InsertColumns.of(client, full, entity, null, true).shape();
    }

    public record Template(String sql, List<Integer> variablePositions, BatchSqlBuilder.VariableMapper mapper) {
    }

    public static Template batchTemplate(ReactiveJSqlClientImplementor client, Shape shape, List<PropertyGetter> returning) {
        return template(client, shape, null, returning, false);
    }

    private static Template template(ReactiveJSqlClientImplementor client, Shape shape, @Nullable ImmutableProp pending,
            List<PropertyGetter> returning, boolean sequence) {
        var strategy = client.getMetadataStrategy();
        var type = shape.getType();
        var builder = BatchSqlBuilder.withVariablePositions(client);
        return render(client.getDialect(), builder, new AbstractInsertReturningContext<>(builder, type.getTableName(strategy)) {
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
                    if (getter.prop() == pending || sequence && getter.prop().isId()) {
                        // Reserve a marker for the parent ID or the value of the sequence.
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
                builder.sql(prefix).sql(type.getIdProp().<SingleColumn> getStorage(strategy).getName());
                for (var getter : returning)
                    builder.sql(", ").sql(prefix).sql(getter);
                return this;
            }
        });
    }

    private static Template render(Dialect dialect, BatchSqlBuilder builder, Dialect.InsertReturningContext context) {
        if (dialect.isInsertReturningSupported()) {
            dialect.insertReturning(context);
        } else {
            context.sql("insert into ").appendTableName().enter(BatchSqlBuilder.ScopeType.MULTIPLE_LINE_TUPLE)
                    .appendInsertedColumns().leave();
            String override = context.isIdOverridden() ? dialect.getOverrideIdentityIdSql() : null;
            if (override != null)
                context.sql(" ").sql(override);
            context.sql(" values").appendInsertingValues();
        }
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
        return new InsertPlan(idProp, sql, bound, variablePositions, -1, returnsRows, idColumn, assignedId, sequenceSql);
    }

    public InsertPlan withSequenceId(Object id) {
        if (sequenceSql == null)
            throw new IllegalStateException("No sequence ID to bind");
        var bound = new ArrayList<>(variables);
        bound.set(0, id);
        return new InsertPlan(idProp, sql, bound, variablePositions, pendingIndex, returnsRows, idColumn, id, null);
    }

    public List<Object> variables() {
        if (pendingIndex != -1 || sequenceSql != null)
            throw new IllegalStateException("An insert ID is still pending");
        return variables;
    }
}
