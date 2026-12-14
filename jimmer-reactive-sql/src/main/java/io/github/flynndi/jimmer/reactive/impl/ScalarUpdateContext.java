package io.github.flynndi.jimmer.reactive.impl;

import org.babyfish.jimmer.impl.util.Classes;
import org.babyfish.jimmer.sql.ast.impl.render.AbstractSqlBuilder.ScopeType;
import org.babyfish.jimmer.sql.ast.impl.render.BatchSqlBuilder;
import org.babyfish.jimmer.sql.ast.impl.value.ValueGetter;
import org.babyfish.jimmer.sql.dialect.Dialect;

/** Update by resolved ID, with an optional key and optimistic version guard. */
record ScalarUpdateContext(ScalarSaveSql plan, BatchSqlBuilder builder, Object resolvedId)
        implements
            Dialect.UpdateContext,
            Dialect.UpdateReturningContext {

    @Override
    public boolean isIdInteger() {
        return Classes.INT_TYPES.contains(plan.id.prop().getReturnClass());
    }

    @Override
    public boolean isUpdatedByKey() {
        return false;
    }

    @Override
    public boolean hasUpdatedColumns() {
        return plan.hasAssignments();
    }

    @Override
    public boolean isFakeUpdateRequired() {
        return false;
    }

    @Override
    public ScalarUpdateContext sql(String sql) {
        builder.sql(sql);
        return this;
    }

    @Override
    public ScalarUpdateContext sql(ValueGetter getter) {
        builder.sql(getter);
        return this;
    }

    @Override
    public ScalarUpdateContext enter(ScopeType type) {
        builder.enter(type);
        return this;
    }

    @Override
    public ScalarUpdateContext separator() {
        builder.separator();
        return this;
    }

    @Override
    public ScalarUpdateContext leave() {
        builder.leave();
        return this;
    }

    @Override
    public ScalarUpdateContext appendTableName() {
        return sql(plan.table);
    }

    @Override
    public ScalarUpdateContext appendId() {
        return sql(plan.id);
    }

    @Override
    public ScalarUpdateContext appendUpdateStatement() {
        plan.client.getDialect().update(this);
        return this;
    }

    @Override
    public ScalarUpdateContext appendUpdateStatementWithReturning() {
        return appendUpdateStatement().sql(" returning ").appendReturningColumns();
    }

    @Override
    public ScalarUpdateContext appendReturningColumns() {
        appendId();
        for (var column : plan.returning)
            sql(", ").sql(column);
        return this;
    }

    @Override
    public ScalarUpdateContext appendAssignments() {
        for (var getter : plan.updated) {
            builder.separator().sql(getter).sql(" = ").variable(getter);
        }
        for (var getter : plan.cleared) {
            builder.separator().sql(getter).sql(" = null");
        }
        if (plan.expectedVersion != null) {
            builder.separator().sql(plan.version).sql(" = ").sql(plan.version).sql(" + 1");
        }
        return this;
    }

    @Override
    public ScalarUpdateContext appendPredicates() {
        builder.separator().sql(plan.id).sql(" = ").rawVariable(resolvedId);
        if (plan.discriminatorGuard != null) {
            builder.separator().sql(plan.discriminatorGuard).sql(" = ").variable(plan.discriminatorGuard);
        }
        // A concurrently renamed key must never update the old owner's row.
        if (!plan.hasId) {
            builder.separator().sql(plan.match);
            if (plan.entity.__get(plan.match.prop().getId()) == null)
                builder.sql(" is null");
            else
                builder.sql(" = ").variable(plan.match);
        }
        if (plan.expectedVersion != null) {
            builder.separator().sql(plan.version).sql(" = ").variable(plan.version);
        }
        return this;
    }
}
