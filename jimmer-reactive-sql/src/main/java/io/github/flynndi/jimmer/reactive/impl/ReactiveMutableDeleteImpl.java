package io.github.flynndi.jimmer.reactive.impl;

import io.github.flynndi.jimmer.reactive.ReactiveMutableDelete;
import org.babyfish.jimmer.sql.ast.Predicate;
import org.babyfish.jimmer.sql.ast.impl.mutation.MutationQuerySupport;
import org.babyfish.jimmer.sql.ast.impl.query.MutableRootQueryImpl;
import org.babyfish.jimmer.sql.ast.mutation.DeleteMode;
import org.babyfish.jimmer.sql.ast.mutation.QueryReason;
import org.babyfish.jimmer.sql.ast.table.spi.TableProxy;
import org.babyfish.jimmer.sql.runtime.ExecutionPurpose;

import java.util.List;
import java.util.Objects;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;

/** The directly deletable, single-table branch of Jimmer's MutableDeleteImpl. */
final class ReactiveMutableDeleteImpl<T extends TableProxy<?>> implements ReactiveMutableDelete<T> {

    private final QueryExecution execution;
    private final MutableRootQueryImpl<T> template;
    private DeleteMode mode = DeleteMode.AUTO;

    ReactiveMutableDeleteImpl(QueryExecution execution, T table) {
        this.execution = execution;
        template = MutationQuerySupport.query(execution.client(), table, ExecutionPurpose.delete(QueryReason.NONE));
    }

    @Override
    public T getTable() {
        return template.getTable();
    }

    @Override
    public ReactiveMutableDelete<T> where(Predicate... predicates) {
        template.where(predicates);
        return this;
    }

    @Override
    public ReactiveMutableDelete<T> setMode(DeleteMode mode) {
        template.validateMutable();
        this.mode = Objects.requireNonNull(mode, "mode");
        return this;
    }

    @Override
    public CompletionStage<Integer> execute() {
        try {
            var existing = execution.binding() != null ? execution.binding().get() : null;
            var query = MutationQuerySupport.executionQuery(template);
            validateDirectDelete();
            var client = execution.client();
            var dialect = client.getDialect();
            var tableName = template.getType().getTableName(client.getMetadataStrategy());
            var plan = MutationQuerySupport.render(query, List.of(), (builder, alias) -> {
                var logical = template.getType().getLogicalDeletedInfo();
                if (logical != null && mode != DeleteMode.PHYSICAL) {
                    builder.sql("update ").sql(tableName).sql(" ").sql(alias)
                            .sql(" set ").logicalDeleteAssignment(logical, null, null);
                    return;
                }
                builder.sql("delete");
                if (dialect.isDeletedAliasRequired()) {
                    builder.sql(" ").sql(alias);
                }
                builder.from().sql(tableName).sql(dialect.isDeleteNeedsAsKeyword() ? " as " : " ").sql(alias);
            });
            return execution.onMutationConnection(existing, statements -> {
                statements.checkTransaction(client.isMutationTransactionRequired());
                return statements.update(plan.get_1(), plan.get_3(), plan.get_2(), query.getPurpose());
            });
        } catch (RuntimeException ex) {
            return CompletableFuture.failedFuture(ex);
        }
    }

    private void validateDirectDelete() {
        var client = execution.client();
        var type = template.getType();
        if (mode == DeleteMode.LOGICAL && type.getLogicalDeletedInfo() == null) {
            throw new UnsupportedOperationException("No logical deletion property is declared by " + type);
        }
        if (mode == DeleteMode.PHYSICAL && type.getLogicalDeletedInfo() != null) {
            throw new UnsupportedOperationException("Physical deletion of logically deleted entities is unsupported: " + type);
        }
        if (!client.getEntityListeners(type).isEmpty()) {
            throw new UnsupportedOperationException("Transactional delete events are unsupported for " + type);
        }
        var entities = client.getEntityManager();
        var info = entities.getDissociationInfo(type);
        // The target of a unidirectional join table need not declare an inverse property.
        boolean hasIncomingJoinTable = entities.getAllBackProps(type).stream()
                .anyMatch(prop -> !prop.isRemote() && prop.isMiddleTableDefinition());
        if (hasIncomingJoinTable || info != null &&
                (!info.getProps().isEmpty() || !info.isDirectlyDeletable(client.getMetadataStrategy()))) {
            throw new UnsupportedOperationException("Direct DELETE cannot dissociate dependent rows for " + type);
        }
    }
}
