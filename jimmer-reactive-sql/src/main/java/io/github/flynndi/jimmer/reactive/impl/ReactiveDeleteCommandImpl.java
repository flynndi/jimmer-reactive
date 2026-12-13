// Jimmer Reactive: Adapt DeleteCommandImpl and AbstractCommandImpl.DissociationActionCfg to a scoped connection.
package io.github.flynndi.jimmer.reactive.impl;

import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;

import org.babyfish.jimmer.meta.ImmutableProp;
import org.babyfish.jimmer.meta.ImmutableType;
import org.babyfish.jimmer.meta.TargetLevel;
import org.babyfish.jimmer.sql.DissociateAction;
import org.babyfish.jimmer.sql.ast.mutation.DeleteMode;
import org.babyfish.jimmer.sql.ast.mutation.DeleteResult;

import io.github.flynndi.jimmer.reactive.ReactiveDeleteCommand;

record ReactiveDeleteCommandImpl(
        QueryExecution execution, ImmutableType type, List<Object> ids, DeleteMode mode,
        Map<ImmutableProp, DissociateAction> actions, boolean transactionRequired) implements ReactiveDeleteCommand {

    ReactiveDeleteCommandImpl(QueryExecution execution, ImmutableType type, List<Object> ids) {
        this(execution, type, ids, DeleteMode.AUTO, Map.of(), execution.client().isMutationTransactionRequired());
    }

    @Override
    public ReactiveDeleteCommand setMode(DeleteMode mode) {
        return new ReactiveDeleteCommandImpl(execution, type, ids, Objects.requireNonNull(mode, "mode"),
                actions, transactionRequired);
    }

    @Override
    public ReactiveDeleteCommand setDissociateAction(ImmutableProp prop, DissociateAction action) {
        if (!prop.isReference(TargetLevel.PERSISTENT) || !prop.isColumnDefinition()) {
            throw new IllegalArgumentException("Expected a reference mapped by a foreign key: " + prop);
        }
        if (action == DissociateAction.SET_NULL && (!prop.isNullable() || prop.isInputNotNull())) {
            throw new IllegalArgumentException("SET_NULL requires a nullable reference accepting null input: " + prop);
        }
        var copy = new HashMap<>(actions);
        copy.put(prop, Objects.requireNonNull(action, "action"));
        return new ReactiveDeleteCommandImpl(execution, type, ids, mode, Map.copyOf(copy), transactionRequired);
    }

    @Override
    public ReactiveDeleteCommand setTransactionRequired(boolean required) {
        return new ReactiveDeleteCommandImpl(execution, type, ids, mode, actions, required);
    }

    @Override
    public CompletionStage<DeleteResult> execute() {
        try {
            var existing = execution.binding() != null ? execution.binding().get() : null;
            if (ids.isEmpty()) {
                return CompletableFuture.completedFuture(new DeleteResult(Map.of()));
            }
            return execution.onConnection(existing, statements -> {
                statements.checkTransaction(transactionRequired);
                return new ReactiveDeleter(execution.client(), statements, mode, actions).execute(type, ids);
            });
        } catch (RuntimeException ex) {
            return CompletableFuture.failedFuture(ex);
        }
    }
}
