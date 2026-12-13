// Jimmer Reactive: Give variadic concat arguments an explicit SQL type when the driver requires it.
package org.babyfish.jimmer.sql.ast.impl;

import java.util.List;
import java.util.Objects;

import org.babyfish.jimmer.sql.ast.Expression;
import org.babyfish.jimmer.sql.ast.impl.render.AbstractSqlBuilder;
import org.jetbrains.annotations.NotNull;

class ConcatExpression
        extends AbstractExpression<String>
        implements StringExpressionImplementor {

    private Expression<String> first;

    private List<Expression<String>> others;

    ConcatExpression(Expression<String> first, List<Expression<String>> others) {
        this.first = first;
        this.others = others;
    }

    @Override
    public void accept(@NotNull AstVisitor visitor) {
        ((Ast) first).accept(visitor);
        for (Expression<?> other : others) {
            ((Ast) other).accept(visitor);
        }
    }

    @Override
    public void renderTo(@NotNull AbstractSqlBuilder<?> builder) {
        builder.sql("concat(");
        renderArgument(first, builder);
        for (Expression<?> other : others) {
            builder.sql(", ");
            renderArgument(other, builder);
        }
        builder.sql(")");
    }

    private void renderArgument(Expression<?> argument, AbstractSqlBuilder<?> builder) {
        String cast = argument instanceof LiteralExpressionImplementor<?>
                ? builder.sqlClient().getDialect().getUntypedParameterCastType(String.class)
                : null;
        if (cast != null) {
            builder.sql("cast(");
        }
        renderChild((Ast) argument, builder);
        if (cast != null) {
            builder.sql(" as ").sql(cast).sql(")");
        }
    }

    @Override
    protected boolean determineHasVirtualPredicate() {
        return hasVirtualPredicate(first) || hasVirtualPredicate(others);
    }

    @Override
    protected Ast onResolveVirtualPredicate(AstContext ctx) {
        this.first = ctx.resolveVirtualPredicate(first);
        this.others = ctx.resolveVirtualPredicates(others);
        return this;
    }

    @Override
    public int precedence() {
        return 0;
    }

    @Override
    public boolean equals(Object o) {
        if (this == o)
            return true;
        if (o == null || getClass() != o.getClass())
            return false;
        ConcatExpression that = (ConcatExpression) o;
        return first.equals(that.first) && others.equals(that.others);
    }

    @Override
    public int hashCode() {
        return Objects.hash(first, others);
    }
}
