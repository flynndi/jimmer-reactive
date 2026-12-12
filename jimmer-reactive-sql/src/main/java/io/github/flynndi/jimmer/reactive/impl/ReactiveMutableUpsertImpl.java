// Jimmer Reactive: Adapt Jimmer insert-select commands to asynchronous execution.
package io.github.flynndi.jimmer.reactive.impl;

import io.github.flynndi.jimmer.reactive.ReactiveMutableUpsert;
import org.babyfish.jimmer.sql.ast.Expression;
import org.babyfish.jimmer.sql.ast.Predicate;
import org.babyfish.jimmer.sql.ast.PropExpression;
import org.babyfish.jimmer.sql.ast.table.spi.TableLike;
import org.babyfish.jimmer.sql.ast.table.spi.TableProxy;

import java.util.ArrayList;
import java.util.List;

final class ReactiveMutableUpsertImpl<S extends TableLike<?>>
        extends ReactiveAbstractInsertFromSelectImpl<S>
        implements ReactiveMutableUpsert<S> {

    private List<Target> keyTargets;

    ReactiveMutableUpsertImpl(QueryExecution execution, TableProxy<?> target, S source) {
        super(execution, target, source);
    }

    @Override
    public <T> ReactiveMutableUpsert<S> key(PropExpression<T> target, Expression<T> source) {
        addAssignment(target, source, null, Role.KEY);
        return this;
    }

    @Override
    public <T> ReactiveMutableUpsert<S> insert(PropExpression<T> target, Expression<T> source) {
        addAssignment(target, source, null, Role.INSERT);
        return this;
    }

    @Override
    public <T> ReactiveMutableUpsert<S> update(PropExpression<T> target, Expression<T> expression) {
        addAssignment(target, null, expression, Role.UPDATE);
        return this;
    }

    @Override
    public <T> ReactiveMutableUpsert<S> merge(PropExpression<T> target, Expression<T> source) {
        addAssignment(target, source, source, Role.MERGE);
        return this;
    }

    @Override
    public <T> ReactiveMutableUpsert<S> merge(
            PropExpression<T> target,
            Expression<T> insertSource,
            Expression<T> updateExpression
    ) {
        addAssignment(target, insertSource, updateExpression, Role.MERGE);
        return this;
    }

    @Override
    public ReactiveMutableUpsert<S> updateWhere(Predicate... predicates) {
        addUpdatePredicates(predicates);
        return this;
    }

    @Override
    void validateSemantics() {
        List<Target> targets = new ArrayList<>();
        for (Assignment assignment : assignments.values()) {
            if (assignment.role == Role.KEY) {
                targets.add(assignment.target);
            }
        }
        if (targets.isEmpty()) {
            throw new IllegalStateException("At least one key assignment is required for upsert");
        }
        keyTargets = validateUniqueTargets(targets, "upsert key");
    }

    @Override
    boolean isUpsert() {
        return true;
    }

    @Override
    boolean isConflictIgnored() {
        return false;
    }

    @Override
    List<Target> conflictTargets() {
        return keyTargets;
    }
}
