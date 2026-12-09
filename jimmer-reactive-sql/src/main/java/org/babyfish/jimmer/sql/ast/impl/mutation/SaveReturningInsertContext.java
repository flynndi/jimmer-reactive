// Jimmer Reactive: Use the common builder operations for insert-returning dialects.
package org.babyfish.jimmer.sql.ast.impl.mutation;

import org.babyfish.jimmer.runtime.DraftSpi;
import org.babyfish.jimmer.sql.dialect.Dialect;
import org.babyfish.jimmer.sql.runtime.SqlBuilder;

class SaveReturningInsertContext extends AbstractInsertReturningContext<SqlBuilder> {

    private final SaveReturning returning;

    private final EntityCollection<DraftSpi> entities;

    SaveReturningInsertContext(SaveReturning returning, SqlBuilder builder, EntityCollection<DraftSpi> entities) {
        super(builder, returning.tableType.getTableName(returning.ctx.options.getSqlClient().getMetadataStrategy()));
        this.returning = returning;
        this.entities = entities;
    }

    @Override
    public Dialect.InsertReturningContext appendInsertedColumns() {
        SaveReturningSql.appendSourceColumns(returning, builder);
        return this;
    }

    @Override
    public Dialect.InsertReturningContext appendInsertingValues() {
        SaveReturningSql.appendSourceTuples(returning, builder, entities);
        return this;
    }

    @Override
    public Dialect.InsertReturningContext appendReturning(String prefix) {
        SaveReturningSql.appendReturning(returning, builder, prefix);
        return this;
    }
}
