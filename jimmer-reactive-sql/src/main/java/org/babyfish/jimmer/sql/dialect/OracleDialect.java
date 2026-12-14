// Jimmer Reactive: Omit DDL for the JDBC transaction cache.
package org.babyfish.jimmer.sql.dialect;

import java.math.BigDecimal;
import java.time.*;
import java.util.Locale;
import java.util.UUID;
import java.util.function.IntSupplier;

import org.babyfish.jimmer.sql.ast.SqlTimeUnit;
import org.babyfish.jimmer.sql.ast.impl.Ast;
import org.babyfish.jimmer.sql.ast.impl.query.ForUpdate;
import org.babyfish.jimmer.sql.ast.impl.render.AbstractSqlBuilder;
import org.babyfish.jimmer.sql.ast.query.LockMode;
import org.babyfish.jimmer.sql.ast.query.LockWait;
import org.babyfish.jimmer.sql.meta.impl.DatabaseIdentifiers;
import org.jetbrains.annotations.Nullable;

public class OracleDialect extends DefaultDialect {

    // Jimmer Reactive: provision the log in the caller's schema.
    @Override
    public String transCacheOperatorTableDDL(String table) {
        return "create table if not exists " + table + " (" +
                "id number(19) generated always as identity, data_source varchar2(1024) not null, " +
                "entity_type varchar2(4000), property_name varchar2(4000), keys_json varchar2(4000), " +
                "reason varchar2(4000), primary key(data_source, id))";
    }

    public static final String OPTIMIZE_CORE_ROW_NUMBER_ALIAS = "optimize_rn__";

    // Jimmer Reactive: compare result metadata, keeping the SQL spelling for the driver's RETURNING clause.
    public static String generatedKeyColumn(String column) {
        String name = DatabaseIdentifiers.rawIdentifier(column);
        name = name.equals(column) ? name.toUpperCase(Locale.ROOT) : name.replace("\"\"", "\"");
        if (name.isBlank() || "ROWID".equals(name))
            throw new IllegalArgumentException("Oracle generated keys require a physical ID column");
        return name;
    }

    @Override
    public void paginate(PaginationContext ctx) {
        long offset = ctx.getOffset();
        if (offset == 0) {
            limit(ctx);
        } else {
            if (ctx.isIdOnly()) {
                ctx.sql("select limited__.*");
                if (ctx.isIdOnly()) {
                    ctx.sql(", rownum ").sql(OPTIMIZE_CORE_ROW_NUMBER_ALIAS);
                }
            } else {
                ctx.sql("select *");
            }
            ctx.sql(" from (");
            limit(ctx);
            ctx.sql(") limited__ where rn__ > ");
            ctx.variable(offset);
        }
    }

    private void limit(PaginationContext ctx) {
        long offset = ctx.getOffset();
        int limit = ctx.getLimit();
        String rnProjection = offset > 0 ? ", rownum rn__" : "";
        ctx
                .sql("select core__.*" + rnProjection + " from (").newLine()
                .origin()
                .newLine().sql(") core__ where rownum <= ")
                .variable(offset + limit);
    }

    @Override
    public String getSelectIdFromSequenceSql(String sequenceName) {
        return "select " + sequenceName + ".nextval from dual";
    }

    @Nullable
    @Override
    public String getOffsetOptimizationNumField() {
        return "ROWNUM";
    }

    @Override
    public boolean isTupleComparisonSupported() {
        return false;
    }

    @Override
    public boolean isMultiInsertionSupported() {
        return false;
    }

    @Override
    public @Nullable String getConstantTableName() {
        return "dual";
    }

    @Override
    public String sqlType(Class<?> elementType) {
        if (elementType == String.class) {
            return "varchar2";
        }
        if (elementType == UUID.class) {
            return "char(36)";
        }
        if (elementType == boolean.class) {
            return "number";
        }
        if (elementType == byte.class) {
            return "number";
        }
        if (elementType == short.class) {
            return "number";
        }
        if (elementType == int.class) {
            return "number";
        }
        if (elementType == long.class) {
            return "number";
        }
        if (elementType == float.class) {
            return "binary_float";
        }
        if (elementType == double.class) {
            return "binary_double";
        }
        if (elementType == BigDecimal.class) {
            return "number";
        }
        if (elementType == java.sql.Date.class || elementType == LocalDate.class) {
            return "date";
        }
        if (elementType == java.sql.Time.class || elementType == LocalTime.class) {
            return "timestamp with time zone";
        }
        if (elementType == OffsetTime.class) {
            return "timestamp with time zone";
        }
        if (elementType == java.util.Date.class || elementType == java.sql.Timestamp.class) {
            return "timestamp";
        }
        if (elementType == LocalDateTime.class) {
            return "timestamp";
        }
        if (elementType == OffsetDateTime.class || elementType == ZonedDateTime.class) {
            return "timestamp with time zone";
        }
        return null;
    }

    @Override
    public void renderPosition(
            AbstractSqlBuilder<?> builder,
            int currentPrecedence,
            Ast subStrAst,
            Ast expressionAst,
            @Nullable Ast startAst) {
        builder.sql("instr(")
                .ast(expressionAst, currentPrecedence)
                .sql(", ")
                .ast(subStrAst, currentPrecedence);
        if (startAst != null) {
            builder.sql(", ")
                    .ast(startAst, currentPrecedence);
        }
        builder.sql(")");
    }

    @Override
    public void renderLeft(
            AbstractSqlBuilder<?> builder,
            int currentPrecedence,
            Ast expressionAst,
            Ast lengthAst) {
        // case
        //     when lengthAst <= 0 then ''
        //     when lengthAst >= length(expressionAst) then expressionAst
        //     else substring(1, lengthAst)
        // end
        builder.sql("case when ")
                .ast(lengthAst, currentPrecedence)
                .sql(" <= 0 then '' ")
                .sql("when ")
                .ast(lengthAst, currentPrecedence)
                .sql(" >= length(")
                .ast(expressionAst, currentPrecedence)
                .sql(") then ")
                .ast(expressionAst, currentPrecedence)
                .sql(" else substring(1, ")
                .ast(lengthAst, currentPrecedence)
                .sql(") end");
    }

    @Override
    public void renderRight(
            AbstractSqlBuilder<?> builder,
            int currentPrecedence,
            Ast expressionAst,
            Ast lengthAst) {
        // case
        //     when lengthAst <= 0 then ''
        //     when lengthAst >= length(expressionAst) then expressionAst
        //     else substring(1, -lengthAst)
        // end
        builder.sql("case when ")
                .ast(lengthAst, currentPrecedence)
                .sql(" <= 0 then '' ")
                .sql("when ")
                .ast(lengthAst, currentPrecedence)
                .sql(" >= length(")
                .ast(expressionAst, currentPrecedence)
                .sql(") then ")
                .ast(expressionAst, currentPrecedence)
                .sql(" else substring(1, -")
                .ast(lengthAst, currentPrecedence)
                .sql(") end");
    }

    @Override
    public void renderSubString(AbstractSqlBuilder<?> builder, int currentPrecedence, Ast expressionAst, Ast startAst,
            @Nullable Ast lengthAst) {
        builder.sql("substr(")
                .ast(expressionAst, currentPrecedence)
                .sql(", ")
                .ast(startAst, currentPrecedence);
        if (lengthAst != null) {
            builder.sql(", ")
                    .ast(lengthAst, currentPrecedence);
        }
        builder.sql(")");
    }

    @Override
    public void renderTimePlus(
            AbstractSqlBuilder<?> builder,
            int currentPrecedence,
            Ast expressionAst,
            Ast valueAst,
            SqlTimeUnit timeUnit) {
        builder.ast(expressionAst, currentPrecedence);
        builder.sql(" + ");
        switch (timeUnit) {
            case NANOSECONDS:
                builder.sql("numtodsinterval(");
                builder.ast(valueAst, 0);
                builder.sql(" / 1000000000, 'second')");
                break;
            case MICROSECONDS:
                builder.sql("numtodsinterval(");
                builder.ast(valueAst, 0);
                builder.sql(" / 1000000, 'second')");
                break;
            case MILLISECONDS:
                builder.sql("numtodsinterval(");
                builder.ast(valueAst, 0);
                builder.sql(" / 1000, 'second')");
                break;
            case SECONDS:
                builder.sql("numtodsinterval(");
                builder.ast(valueAst, 0);
                builder.sql(", 'second')");
                break;
            case MINUTES:
                builder.sql("numtodsinterval(");
                builder.ast(valueAst, 0);
                builder.sql(", 'minute')");
                break;
            case HOURS:
                builder.sql("numtodsinterval(");
                builder.ast(valueAst, 0);
                builder.sql(", 'hour')");
                break;
            case DAYS:
                builder.ast(valueAst, 0);
                break;
            case WEEKS:
                builder.ast(valueAst, 0);
                builder.sql(" * 7");
                break;
            case MONTHS:
                builder.sql("numtoyminterval(");
                builder.ast(valueAst, 0);
                builder.sql(", 'month')");
                break;
            case QUARTERS:
                builder.sql("numtoyminterval(");
                builder.ast(valueAst, 0);
                builder.sql(" * 3, 'month')");
                break;
            case YEARS:
                builder.sql("numtoyminterval(");
                builder.ast(valueAst, 0);
                builder.sql(", 'year')");
                break;
            case DECADES:
                builder.sql("numtoyminterval(");
                builder.ast(valueAst, 0);
                builder.sql(" * 10, 'year')");
                break;
            case CENTURIES:
                builder.sql("numtoyminterval(");
                builder.ast(valueAst, 0);
                builder.sql(" * 100, 'year')");
                break;
            default:
                throw new IllegalStateException(
                        "Time plus/minus by unit \"" +
                                timeUnit +
                                "\" is not supported by \"" +
                                this.getClass().getName() +
                                "\"");
        }
    }

    @Override
    public void renderForUpdate(AbstractSqlBuilder<?> builder, ForUpdate forUpdate) {
        if (forUpdate.getLockMode() != LockMode.UPDATE) {
            throw new IllegalArgumentException(
                    "Oracle only supports LockMode.UPDATE");
        }
        builder.sql(" for update");
        LockWait wait = forUpdate.getLockWait();
        if (wait == LockWait.NO_WAIT) {
            builder.sql(" nowait");
        } else if (wait == LockWait.SKIP_LOCKED) {
            builder.sql(" skip locked");
        } else if (wait instanceof IntSupplier) {
            IntSupplier supplier = (IntSupplier) wait;
            int seconds = supplier.getAsInt();
            builder.sql(" wait ").sql(Integer.toString(seconds));
        }
    }
}
