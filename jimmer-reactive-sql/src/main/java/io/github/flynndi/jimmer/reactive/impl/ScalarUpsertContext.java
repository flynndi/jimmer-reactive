package io.github.flynndi.jimmer.reactive.impl;

import java.util.List;

import org.babyfish.jimmer.impl.util.Classes;
import org.babyfish.jimmer.sql.ast.impl.render.AbstractSqlBuilder.ScopeType;
import org.babyfish.jimmer.sql.ast.impl.render.BatchSqlBuilder;
import org.babyfish.jimmer.sql.ast.impl.value.ValueGetter;
import org.babyfish.jimmer.sql.ast.mutation.SaveMode;
import org.babyfish.jimmer.sql.dialect.Dialect;

/** Supplies Jimmer's dialect with the columns and bindings for a single row. */
final class ScalarUpsertContext implements Dialect.UpsertContext, Dialect.InsertReturningContext {
    private final ScalarSaveSql plan;
    private final BatchSqlBuilder builder;
    private final boolean upsert;

    ScalarUpsertContext(ScalarSaveSql plan, BatchSqlBuilder builder, boolean upsert) {
        this.plan = plan;
        this.builder = builder;
        this.upsert = upsert;
    }

    @Override
    public boolean hasUpdatedColumns() {
        return plan.hasAssignments();
    }

    @Override
    public boolean hasUpdateCondition() {
        return plan.expectedVersion != null || plan.discriminatorGuard != null;
    }

    @Override
    public boolean hasGeneratedId() {
        return !plan.hasId;
    }

    @Override
    public boolean isIdOverridden() {
        return plan.overrideIdentity;
    }

    @Override
    public boolean isFakeUpdateRequired() {
        return !isUpdateIgnored() && !hasUpdatedColumns();
    }

    @Override
    public boolean isUpdateIgnored() {
        return plan.mode == SaveMode.INSERT_IF_ABSENT || plan.hasId && !hasUpdatedColumns();
    }

    @Override
    public boolean isComplete() {
        return false;
    }

    @Override
    public boolean isIdInteger() {
        return Classes.INT_TYPES.contains(plan.id.prop().getReturnClass());
    }

    @Override
    public boolean hasConflictPredicate() {
        return false;
    }

    @Override
    public boolean isCurrentRowReturningRequired() {
        return plan.client.getDialect().isUpsertReturningSupported();
    }

    @Override
    public List<ValueGetter> getConflictGetters() {
        return List.of(plan.match);
    }

    @Override
    public ScalarUpsertContext sql(String sql) {
        builder.sql(sql);
        return this;
    }

    @Override
    public ScalarUpsertContext sql(ValueGetter getter) {
        builder.sql(getter);
        return this;
    }

    @Override
    public ScalarUpsertContext enter(ScopeType type) {
        builder.enter(type);
        return this;
    }

    @Override
    public ScalarUpsertContext separator() {
        builder.separator();
        return this;
    }

    @Override
    public ScalarUpsertContext leave() {
        builder.leave();
        return this;
    }

    @Override
    public ScalarUpsertContext appendTableName() {
        return sql(plan.table);
    }

    @Override
    public ScalarUpsertContext appendId() {
        return sql(plan.id);
    }

    @Override
    public ScalarUpsertContext appendGeneratedId() {
        return appendId();
    }

    @Override
    public ScalarUpsertContext appendConflictColumns() {
        return separator().sql(plan.match);
    }

    @Override
    public ScalarUpsertContext appendInsertedColumns() {
        return appendInsertedColumns("");
    }

    @Override
    public ScalarUpsertContext appendInsertedColumns(String prefix) {
        for (var getter : plan.inserted) {
            separator().sql(prefix).sql(getter);
        }
        return this;
    }

    @Override
    public ScalarUpsertContext appendInsertingValues() {
        if (!upsert)
            enter(ScopeType.TUPLE);
        for (var getter : plan.inserted) {
            builder.separator();
            if (getter == plan.id && plan.sequenceSql != null) {
                builder.defaultVariable(getter);
            } else if (getter == plan.version && plan.expectedVersion == null) {
                builder.rawVariable(0);
            } else {
                builder.variable(getter);
            }
        }
        if (!upsert)
            leave();
        return this;
    }

    @Override
    public ScalarUpsertContext appendUpdatingAssignments(
            String targetPrefix, String targetSuffix, String sourcePrefix, String sourceSuffix) {
        for (var getter : plan.updated) {
            separator().sql(getter).sql(" = ").sql(sourcePrefix).sql(getter).sql(sourceSuffix);
        }
        for (var getter : plan.cleared) {
            separator().sql(getter).sql(" = null");
        }
        if (plan.expectedVersion != null) {
            separator().sql(plan.version).sql(" = ").sql(targetPrefix).sql(plan.version).sql(targetSuffix).sql(" + 1");
        }
        return this;
    }

    @Override
    public ScalarUpsertContext appendUpdateCondition(
            String targetPrefix, String targetSuffix, String sourcePrefix, String sourceSuffix) {
        if (plan.discriminatorGuard != null) {
            sql(targetPrefix).sql(plan.discriminatorGuard).sql(targetSuffix)
                    .sql(" = ").sql(sourcePrefix).sql(plan.discriminatorGuard).sql(sourceSuffix);
            if (plan.expectedVersion == null)
                return this;
            sql(" and ");
        }
        return sql(targetPrefix).sql(plan.version).sql(targetSuffix)
                .sql(" = ").sql(sourcePrefix).sql(plan.version).sql(sourceSuffix);
    }

    @Override
    public ScalarUpsertContext appendFakeUpdateAssignment(String targetPrefix, String targetSuffix) {
        return sql(Dialect.FAKE_UPDATE_COMMENT).sql(" ").sql(plan.match).sql(" = ")
                .sql(targetPrefix).sql(plan.match).sql(targetSuffix);
    }

    @Override
    public ScalarUpsertContext appendReturning(String prefix) {
        sql(prefix).sql(plan.id);
        for (var column : plan.returning)
            sql(", ").sql(prefix).sql(column);
        if (plan.returning.isEmpty() && plan.version != null) {
            sql(", ").sql(prefix).sql(plan.version);
        }
        return this;
    }

    @Override
    public ScalarUpsertContext appendConflictPredicate(String alias) {
        throw new UnsupportedOperationException("Partial conflict targets are not supported");
    }

    @Override
    public ScalarUpsertContext appendConditionalUpdatingAssignments(String sourcePrefix, String sourceSuffix,
            String valuePrefix, String valueSuffix) {
        // As in Operator, evaluate the guard against the old version for every column.
        for (var getter : plan.cleared) {
            conditional(getter, sourcePrefix, sourceSuffix, () -> sql("null"));
        }
        for (var getter : plan.updated) {
            conditional(getter, sourcePrefix, sourceSuffix, () -> sql(valuePrefix).sql(getter).sql(valueSuffix));
        }
        if (plan.expectedVersion != null)
            conditional(plan.version, sourcePrefix, sourceSuffix, () -> sql(plan.version).sql(" + 1"));
        return this;
    }

    private void conditional(ValueGetter getter, String sourcePrefix, String sourceSuffix, Runnable assignment) {
        separator().sql(getter).sql(" = if(");
        appendUpdateCondition("", "", sourcePrefix, sourceSuffix).sql(", ");
        assignment.run();
        sql(", ").sql(getter).sql(")");
    }
}
