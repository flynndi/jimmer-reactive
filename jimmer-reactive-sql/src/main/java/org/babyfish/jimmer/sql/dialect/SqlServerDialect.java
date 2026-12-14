package org.babyfish.jimmer.sql.dialect;

import java.math.BigDecimal;
import java.time.*;
import java.util.UUID;

import org.babyfish.jimmer.sql.ast.SqlTimeUnit;
import org.babyfish.jimmer.sql.ast.impl.Ast;
import org.babyfish.jimmer.sql.ast.impl.query.ForUpdate;
import org.babyfish.jimmer.sql.ast.impl.render.AbstractSqlBuilder;
import org.babyfish.jimmer.sql.ast.query.LockMode;
import org.babyfish.jimmer.sql.ast.query.LockWait;
import org.jetbrains.annotations.Nullable;

public class SqlServerDialect extends DefaultDialect {

    // Jimmer Reactive: provision the log in the caller's schema.
    @Override
    public String transCacheOperatorTableDDL(String table) {
        return "if object_id(N'" + table.replace("'", "''") + "', 'U') is null create table " + table + " (" +
                "id bigint identity, data_source nvarchar(256) collate Latin1_General_100_BIN2 not null, " +
                "entity_type nvarchar(max), property_name nvarchar(max), keys_json nvarchar(max), " +
                "reason nvarchar(max), primary key(data_source, id))";
    }

    @Override
    public boolean isInsertReturningSupported() {
        return true;
    }

    @Override
    public void insertReturning(InsertReturningContext ctx) {
        // Jimmer Reactive: OUTPUT belongs between the column list and VALUES.
        ctx.sql("insert into ").appendTableName()
                .enter(AbstractSqlBuilder.ScopeType.MULTIPLE_LINE_TUPLE)
                .appendInsertedColumns().leave()
                .sql(" output ").appendReturning("inserted.")
                .sql(" values").appendInsertingValues();
    }

    @Override
    public boolean isTupleSupported() {
        return false;
    }

    @Override
    public boolean isDeletedAliasRequired() {
        return true;
    }

    @Override
    public DeleteJoin getDeleteJoin() {
        return new DeleteJoin(DeleteJoin.From.AS_JOIN);
    }

    @Override
    public boolean isUpdateAliasRequired() {
        return true;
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
            return "float";
        }
        if (elementType == double.class) {
            return "real";
        }
        if (elementType == BigDecimal.class) {
            return "decimal";
        }
        if (elementType == java.sql.Date.class || elementType == LocalDate.class) {
            return "date";
        }
        if (elementType == java.sql.Time.class || elementType == LocalTime.class) {
            return "time";
        }
        if (elementType == OffsetTime.class) {
            return "datetime";
        }
        if (elementType == java.util.Date.class || elementType == java.sql.Timestamp.class) {
            return "datetime";
        }
        if (elementType == LocalDateTime.class) {
            return "datetime";
        }
        if (elementType == OffsetDateTime.class || elementType == ZonedDateTime.class) {
            return "datetime";
        }
        return null;
    }

    // Jimmer Reactive: OFFSET requires ordering, including when an existence probe removes the original sort.
    @Override
    public void renderUnorderedPagination(AbstractSqlBuilder<?> builder, boolean distinct) {
        builder.sql(distinct ? " order by 1" : " order by (select null)");
    }

    @Override
    public void paginate(PaginationContext ctx) {
        ctx
                .origin()
                .sql(" offset ")
                .variable(ctx.getOffset())
                .sql(" rows fetch next ")
                .variable(ctx.getLimit())
                .sql(" rows only");
    }

    @Override
    public void renderLPad(
            AbstractSqlBuilder<?> builder,
            int currentPrecedence,
            Ast expression,
            Ast length,
            Ast padString) {
        //right(replicate(padding, length) + expression, length)
        builder
                .sql("right(replicate(")
                .ast(padString, currentPrecedence)
                .sql(", ")
                .ast(length, currentPrecedence)
                .sql(") + ")
                .ast(expression, currentPrecedence)
                .sql(", ")
                .ast(length, currentPrecedence)
                .sql(")");
    }

    @Override
    public void renderRPad(
            AbstractSqlBuilder<?> builder,
            int currentPrecedence,
            Ast expression,
            Ast length,
            Ast padString) {
        //left(expression + replicate(padding, length), length)
        builder.sql("left(")
                .ast(expression, currentPrecedence)
                .sql(" + replicate(")
                .ast(padString, currentPrecedence)
                .sql(", ")
                .ast(length, currentPrecedence)
                .sql("), ")
                .ast(length, currentPrecedence)
                .sql(")");
    }

    @Override
    public void renderPosition(
            AbstractSqlBuilder<?> builder,
            int currentPrecedence,
            Ast subStrAst,
            Ast expressionAst,
            @Nullable Ast startAst) {
        builder.sql("charindex(")
                .ast(subStrAst, currentPrecedence)
                .sql(", ")
                .ast(expressionAst, currentPrecedence);
        if (startAst != null) {
            builder.sql(", ")
                    .ast(startAst, currentPrecedence);
        }
        builder.sql(")");
    }

    @Override
    public void renderTimeDiff(AbstractSqlBuilder<?> builder, int currentPrecedence, Ast expressionAst, Ast otherAst,
            SqlTimeUnit timeUnit) {
        String op;
        switch (timeUnit) {
            case NANOSECONDS:
                op = " * 1000000";
                break;
            case MICROSECONDS:
                op = " * 1000";
                break;
            case MILLISECONDS:
                op = "";
                break;
            case SECONDS:
                op = " / 1000";
                break;
            case MINUTES:
                op = " / 60000";
                break;
            case HOURS:
                op = " / 3600000";
                break;
            case DAYS:
                op = " / 86400000";
                break;
            case WEEKS:
                op = " / 86400000 / 7.0";
                break;
            case MONTHS:
                op = " / 86400000 / 30.44";
                break;
            case QUARTERS:
                op = " / 86400000 / 91.31";
                break;
            case YEARS:
                op = " / 86400000 / 365.24";
                break;
            case DECADES:
                op = " / 86400000 / 3652.4";
                break;
            case CENTURIES:
                op = " / 86400000 / 36524.0";
                break;
            default:
                throw new IllegalStateException(
                        "Time diff by unit \"" +
                                timeUnit +
                                "\" is not supported by \"" +
                                this.getClass().getName() +
                                "\"");
        }
        builder.sql("datediff(millisecond, ");
        builder.ast(expressionAst, 0);
        builder.sql(", ");
        builder.ast(otherAst, 0);
        builder.sql(")").sql(op);
    }

    @Override
    public boolean isForUpdateTableHint() {
        return true;
    }

    @Override
    public void renderForUpdate(AbstractSqlBuilder<?> builder, ForUpdate forUpdate) {
        if (forUpdate.getLockMode() != LockMode.UPDATE) {
            throw new IllegalArgumentException("SqlServer only supports LockMode.UPDATE");
        }
        LockWait wait = forUpdate.getLockWait();
        if (wait == LockWait.DEFAULT) {
            builder.sql(" with(updlock, rowlock)");
        } else if (wait == LockWait.SKIP_LOCKED) {
            builder.sql(" with(updlock, rowlock, readpast)");
        } else {
            throw new IllegalArgumentException("SqlServer does not support " + wait);
        }
    }
}
