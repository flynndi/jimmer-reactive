// Jimmer Reactive: Share the dialect context for JDBC and reactive insert plans.
package org.babyfish.jimmer.sql.ast.impl.mutation;

import org.babyfish.jimmer.sql.ast.impl.render.AbstractSqlBuilder;
import org.babyfish.jimmer.sql.dialect.Dialect;

abstract class AbstractInsertReturningContext<B extends AbstractSqlBuilder<B>> implements Dialect.InsertReturningContext {

    final B builder;
    private final String tableName;

    AbstractInsertReturningContext(B builder, String tableName) {
        this.builder = builder;
        this.tableName = tableName;
    }

    @Override
    public Dialect.InsertReturningContext sql(String sql) {
        builder.sql(sql);
        return this;
    }

    @Override
    public Dialect.InsertReturningContext enter(AbstractSqlBuilder.ScopeType type) {
        builder.enter(type);
        return this;
    }

    @Override
    public Dialect.InsertReturningContext separator() {
        builder.separator();
        return this;
    }

    @Override
    public Dialect.InsertReturningContext leave() {
        builder.leave();
        return this;
    }

    @Override
    public Dialect.InsertReturningContext appendTableName() {
        builder.sql(tableName);
        return this;
    }
}
