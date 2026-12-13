package io.github.flynndi.jimmer.reactive.impl;

import java.util.Objects;
import java.util.concurrent.CompletionStage;
import java.util.function.Function;

import org.babyfish.jimmer.sql.event.*;
import org.jspecify.annotations.Nullable;

import io.github.flynndi.jimmer.reactive.*;

/**
 * Internal execution adapter for frameworks that determine the connection manager at subscription.
 * Keep the statement's original AST, filter configuration, explicit binding and command inputs.
 * Only the execution for this invocation is derived. Never mutate the prepared statement.
 */
public final class ReactiveStatements {

    /** For frameworks whose event publisher needs the transaction of the current subscription. */
    @FunctionalInterface
    public interface ScopedListener extends EntityListener<Object>, AssociationListener {
        void onChange(@Nullable ReactiveConnectionManager manager, DatabaseEvent event);

        @Override
        default void onChange(EntityEvent<Object> event) {
            onChange(null, event);
        }

        @Override
        default void onChange(AssociationEvent event) {
            onChange(null, event);
        }
    }

    private final ReactiveConnectionManager manager;

    public ReactiveStatements(ReactiveConnectionManager manager) {
        this.manager = Objects.requireNonNull(manager, "manager");
    }

    private QueryExecution scope(QueryExecution source) {
        return ReactiveJSqlClientImpl.executionOf(source.client().withConnectionManager(manager));
    }

    public <R> ReactiveTypedRootQuery<R> bind(ReactiveTypedRootQuery<R> query) {
        var impl = (ReactiveTypedRootQueryImpl<R>) query;
        return impl.withExecution(scope(impl.execution));
    }

    public <R> ReactiveConfigurableRootQuery<R> bind(ReactiveConfigurableRootQuery<R> query) {
        var impl = (ReactiveConfigurableRootQueryImpl<?, R>) query;
        return impl.withExecution(scope(impl.execution));
    }

    public CompletionStage<Boolean> exists(ReactiveMutableRootQuery<?> root) {
        var impl = (ReactiveMutableRootQueryImpl<?>) root;
        return impl.exists(scope(impl.execution));
    }

    public ReactiveEntities bind(ReactiveEntities entities) {
        var impl = (ReactiveEntitiesImpl) entities;
        return impl.withExecution(scope(impl.execution));
    }

    public <E> ReactiveSimpleEntitySaveCommand<E> bind(ReactiveSimpleEntitySaveCommand<E> command) {
        var impl = (ReactiveSimpleEntitySaveCommandImpl<E>) command;
        return impl.withExecution(scope(impl.execution));
    }

    public <E> ReactiveBatchEntitySaveCommand<E> bind(ReactiveBatchEntitySaveCommand<E> command) {
        var impl = (ReactiveBatchEntitySaveCommandImpl<E>) command;
        return new ReactiveBatchEntitySaveCommandImpl<>(scope(impl.execution()), impl.entities(), impl.options());
    }

    public ReactiveDeleteCommand bind(ReactiveDeleteCommand command) {
        var impl = (ReactiveDeleteCommandImpl) command;
        return new ReactiveDeleteCommandImpl(scope(impl.execution()), impl.type(), impl.ids(), impl.mode(),
                impl.actions(), impl.transactionRequired());
    }

    public ReactiveAssociations bind(ReactiveAssociations associations) {
        var impl = (ReactiveAssociationsImpl) associations;
        return impl.withExecution(scope(impl.execution()));
    }

    public ReactiveAssociationSaveCommand bind(ReactiveAssociationSaveCommand command) {
        var impl = (ReactiveAssociationSaveCommandImpl) command;
        var associations = impl.associations();
        return new ReactiveAssociationSaveCommandImpl(associations.withExecution(scope(associations.execution())),
                impl.pairs(), impl.ignoreConflict(), impl.deleteUnnecessary());
    }

    public CompletionStage<Integer> execute(ReactiveMutableUpdate<?> update) {
        var impl = (ReactiveMutableUpdateImpl<?>) update;
        return impl.execute(scope(impl.execution));
    }

    public CompletionStage<Integer> execute(ReactiveMutableDelete<?> delete) {
        var impl = (ReactiveMutableDeleteImpl<?>) delete;
        return impl.execute(scope(impl.execution));
    }

    /** Commands returned by RETURNING and middle-table delete operations. */
    public <R> CompletionStage<R> executePrepared(ReactiveExecutable<R> command) {
        if (command instanceof Prepared<R> prepared) {
            return prepared.operation.apply(scope(prepared.execution));
        }
        throw new IllegalArgumentException("Expected a prepared Jimmer command");
    }

    public CompletionStage<Integer> executeInsert(ReactiveReturningSelectable statement) {
        var impl = (ReactiveAbstractInsertFromSelectImpl<?>) statement;
        return impl.execute(scope(impl.execution));
    }

    record Prepared<R>(QueryExecution execution, Function<QueryExecution, CompletionStage<R>> operation)
            implements
                ReactiveExecutable<R> {
        @Override
        public CompletionStage<R> execute() {
            return operation.apply(execution);
        }
    }
}
