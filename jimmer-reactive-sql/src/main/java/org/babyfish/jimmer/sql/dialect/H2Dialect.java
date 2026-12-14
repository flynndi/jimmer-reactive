// Jimmer Reactive: Use the standard JSON representation in SQL metadata.
package org.babyfish.jimmer.sql.dialect;

import java.math.BigDecimal;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.*;
import java.util.UUID;
import java.util.function.IntSupplier;

import org.babyfish.jimmer.impl.util.Classes;
import org.babyfish.jimmer.sql.ast.impl.Ast;
import org.babyfish.jimmer.sql.ast.impl.query.ForUpdate;
import org.babyfish.jimmer.sql.ast.impl.render.AbstractSqlBuilder;
import org.babyfish.jimmer.sql.ast.impl.value.ValueGetter;
import org.babyfish.jimmer.sql.ast.query.LockWait;
import org.jetbrains.annotations.Nullable;

public class H2Dialect extends DefaultDialect {

    // Jimmer Reactive: provision the log in the caller's schema.
    @Override
    public String transCacheOperatorTableDDL(String table) {
        return "create table if not exists " + table + " (" +
                "id bigint generated always as identity, data_source varchar not null, " +
                "entity_type varchar, property_name varchar, keys_json varchar, reason varchar, primary key(data_source, id))";
    }

    @Override
    public String jdbcParameter(Class<?> sqlType) {
        if (sqlType == byte[].class) {
            return "?::varbinary";
        }
        return "?";
    }

    @Override
    public boolean isIgnoreCaseLikeSupported() {
        return true;
    }

    @Override
    public boolean isArraySupported() {
        return true;
    }

    @Override
    public boolean isAnyEqualityOfArraySupported() {
        // Jimmer Reactive: r2dbc-h2 cannot bind the TypedList used by the ANY optimization.
        return false;
    }

    @Override
    public boolean isRootlessSelectionCastRequired() {
        return true;
    }

    @Override
    public String getRootlessSelectionCastType(Class<?> javaType) {
        // DECIMAL without a scale rounds fractional input to an integer in H2.
        return javaType == BigDecimal.class ? "decfloat" : super.getRootlessSelectionCastType(javaType);
    }

    @Override
    public InsertFromSelectRenderer getInsertFromSelectRenderer() {
        return InsertFromSelectRenderers.H2;
    }

    @Override
    public String arrayTypeSuffix() {
        return " array";
    }

    @Override
    public String sqlType(Class<?> elementType) {
        if (elementType == String.class) {
            return "varchar";
        }
        if (elementType == UUID.class) {
            return "char(36)";
        }
        if (elementType == boolean.class) {
            return "boolean";
        }
        if (elementType == byte.class) {
            return "tinyint";
        }
        if (elementType == short.class) {
            return "smallint";
        }
        if (elementType == int.class) {
            return "int";
        }
        if (elementType == long.class) {
            return "bigint";
        }
        if (elementType == float.class) {
            return "float(24)";
        }
        if (elementType == double.class) {
            return "float(53)";
        }
        if (elementType == BigDecimal.class) {
            return "decimal";
        }
        if (elementType == java.sql.Date.class || elementType == LocalDate.class) {
            return "date";
        }
        if (elementType == java.sql.Time.class || elementType == LocalTime.class) {
            return "time without time zone";
        }
        if (elementType == OffsetTime.class) {
            return "time";
        }
        if (elementType == java.util.Date.class || elementType == java.sql.Timestamp.class) {
            return "timestamp";
        }
        if (elementType == LocalDateTime.class) {
            return "timestamp";
        }
        if (elementType == OffsetDateTime.class || elementType == ZonedDateTime.class || elementType == Instant.class) {
            return "timestamp with time zone";
        }
        return null;
    }

    @Override
    public <T> T[] getArray(ResultSet rs, int col, Class<T[]> arrayType) throws SQLException {
        return rs.getObject(col, arrayType);
    }

    @Override
    public boolean isTupleCountSupported() {
        return true;
    }

    @Override
    public String getSelectIdFromSequenceSql(String sequenceName) {
        return "select nextval('" + sequenceName + "')";
    }

    @Override
    public boolean isIdFetchableByKeyUpdate() {
        return true;
    }

    @Override
    public boolean isUpsertSupported() {
        return true;
    }

    @Override
    public boolean isUpsertWithUpdateWhereSupported() {
        return true;
    }

    @Override
    public boolean isUpsertWithConflictPredicateSupported() {
        return true;
    }

    @Override
    public boolean isUpdateByValuesReturningSupported() {
        return true;
    }

    @Override
    public boolean isUpdateReturningSupported() {
        return true;
    }

    @Override
    public boolean isInsertReturningSupported() {
        return true;
    }

    @Override
    public boolean isUpsertReturningSupported() {
        return true;
    }

    @Override
    public boolean isInsertBatchReturningByOrderSupported() {
        return true;
    }

    @Override
    public void insertReturning(InsertReturningContext ctx) {
        ctx
                .sql("select ")
                .appendReturning("")
                .sql(" from final table (")
                .sql("insert into ")
                .appendTableName()
                .enter(AbstractSqlBuilder.ScopeType.MULTIPLE_LINE_TUPLE)
                .appendInsertedColumns()
                .leave()
                .sql(" values")
                .appendInsertingValues()
                .sql(")");
    }

    @Override
    public void updateByValues(UpdateByValuesContext ctx) {
        ctx
                .sql("select ")
                .appendReturning("")
                .sql(" from final table (")
                .sql("merge into ")
                .appendTableName()
                .sql(" tb_1_ using")
                .appendSource()
                .sql(" tb_2_")
                .enter(AbstractSqlBuilder.ScopeType.TUPLE)
                .appendSourceColumns()
                .leave()
                .sql(" on ")
                .appendPredicates("tb_1_.", "tb_2_.")
                .sql(" when matched then update")
                .enter(AbstractSqlBuilder.ScopeType.SET)
                .appendAssignments("tb_1_.", "tb_2_.")
                .leave()
                .sql(")");
    }

    @Override
    public void updateReturning(UpdateReturningContext ctx) {
        ctx
                .sql("select ")
                .appendReturningColumns()
                .sql(" from final table (")
                .appendUpdateStatement()
                .sql(")");
    }

    @Override
    public void upsert(UpsertContext ctx) {
        if (ctx.isCurrentRowReturningRequired()) {
            ctx
                    .sql("select ")
                    .appendReturning("")
                    .sql(" from final table (");
        }
        if (!ctx.isCurrentRowReturningRequired() &&
                !ctx.hasConflictPredicate() &&
                !ctx.isUpdateIgnored() &&
                !ctx.hasUpdateCondition() &&
                ctx.isComplete()) {
            ctx.sql("merge into ")
                    .appendTableName()
                    .enter(AbstractSqlBuilder.ScopeType.MULTIPLE_LINE_TUPLE)
                    .appendInsertedColumns("")
                    .leave()
                    .sql(" key")
                    .enter(AbstractSqlBuilder.ScopeType.MULTIPLE_LINE_TUPLE)
                    .appendConflictColumns()
                    .leave()
                    .sql(" values")
                    .appendInsertingRows();
            if (ctx.isCurrentRowReturningRequired()) {
                ctx.sql(")");
            }
            return;
        }
        ctx.sql("merge into ")
                .appendTableName()
                .sql(" tb_1_ using(values")
                .appendInsertingRows()
                .sql(")")
                .sql(" tb_2_")
                .enter(AbstractSqlBuilder.ScopeType.MULTIPLE_LINE_TUPLE)
                .appendInsertedColumns("")
                .leave()
                .sql(" on ");

        ctx.enter(AbstractSqlBuilder.ScopeType.AND);
        for (ValueGetter getter : ctx.getConflictGetters()) {
            ctx.separator().sql("tb_1_.").sql(getter).sql(" = ");
            appendConflictValueFromSource(ctx, getter);
        }
        if (ctx.hasConflictPredicate()) {
            ctx.separator().appendConflictPredicate("tb_1_");
        }
        ctx.leave();
        if (!ctx.isUpdateIgnored() &&
                (ctx.hasGeneratedId() || ctx.hasUpdatedColumns() || ctx.isFakeUpdateRequired())) {
            ctx.sql(" when matched");
            if (ctx.hasUpdateCondition()) {
                ctx.sql(" and ").appendUpdateCondition("tb_1_.", "", "tb_2_.", "");
            }
            ctx.sql(" then update").enter(AbstractSqlBuilder.ScopeType.SET);
            if (ctx.hasUpdatedColumns()) {
                ctx.appendUpdatingAssignments("tb_1_.", "", "tb_2_.", "");
            } else {
                ctx.appendFakeUpdateAssignment("tb_1_.", "");
            }
            ctx.leave();
        }
        ctx.sql(" when not matched then insert")
                .enter(AbstractSqlBuilder.ScopeType.MULTIPLE_LINE_TUPLE)
                .appendInsertedColumns("")
                .leave()
                .enter(AbstractSqlBuilder.ScopeType.VALUES)
                .enter(AbstractSqlBuilder.ScopeType.MULTIPLE_LINE_TUPLE)
                .appendInsertedColumns("tb_2_.")
                .leave()
                .leave();
        if (ctx.isCurrentRowReturningRequired()) {
            ctx.sql(")");
        }
    }

    private void appendConflictValueFromSource(UpsertContext ctx, ValueGetter getter) {
        ctx.sql("tb_2_.").sql(getter);
        if (Classes.boxTypeOf(getter.metadata().getSqlType()) != Boolean.class) {
            return;
        }
        String sqlTypeName = getter.metadata().getSqlTypeName();
        if (sqlTypeName == null) {
            sqlTypeName = sqlType(Classes.primitiveTypeOf(getter.metadata().getSqlType()));
        }
        if (sqlTypeName != null) {
            ctx.sql("::").sql(sqlTypeName);
        }
    }

    @Override
    public void renderPosition(
            AbstractSqlBuilder<?> builder,
            int currentPrecedence,
            Ast subStrAst,
            Ast expressionAst,
            @Nullable Ast startAst) {
        builder.sql("locate(")
                .ast(expressionAst, currentPrecedence)
                .sql(", ")
                .ast(subStrAst, currentPrecedence);
        if (startAst != null) {
            builder.sql(", ").ast(startAst, currentPrecedence);
        }
        builder.sql(")");
    }

    @Override
    public void renderForUpdate(AbstractSqlBuilder<?> builder, ForUpdate forUpdate) {
        builder.sql(" for ");
        switch (forUpdate.getLockMode()) {
            case UPDATE:
                builder.sql("update");
                break;
            case SHARE:
                builder.sql("share");
                break;
            default:
                throw new IllegalArgumentException("H2 does not support LockMode." + forUpdate.getLockMode().name());
        }
        LockWait wait = forUpdate.getLockWait();
        if (wait == LockWait.NO_WAIT) {
            builder.sql(" nowait");
        } else if (wait == LockWait.SKIP_LOCKED) {
            if (forUpdate.getLockMode().isShared()) {
                throw new IllegalArgumentException(
                        "H2 does not support LockMode.SHARE and LockWait.SKIP_LOCKED");
            }
            builder.sql(" skip locked");
        } else if (wait instanceof IntSupplier) {
            throw new IllegalArgumentException(
                    "H2 does not support " + wait);
        }
    }
}
