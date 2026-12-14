// Jimmer Reactive: Adapt MiddleTableOperator and ExclusiveIdPairPredicates for multi-row SQL and reactive execution.
package io.github.flynndi.jimmer.reactive.impl;

import java.sql.SQLException;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.function.Function;
import java.util.function.Supplier;

import org.babyfish.jimmer.meta.ImmutableProp;
import org.babyfish.jimmer.sql.association.meta.AssociationType;
import org.babyfish.jimmer.sql.ast.impl.AstContext;
import org.babyfish.jimmer.sql.ast.impl.Variables;
import org.babyfish.jimmer.sql.ast.impl.query.ForUpdate;
import org.babyfish.jimmer.sql.ast.impl.render.AbstractSqlBuilder;
import org.babyfish.jimmer.sql.ast.impl.render.AbstractSqlBuilder.ScopeType;
import org.babyfish.jimmer.sql.ast.impl.render.ComparisonPredicates;
import org.babyfish.jimmer.sql.ast.impl.table.JoinTableFilters;
import org.babyfish.jimmer.sql.ast.impl.value.GetterMetadata;
import org.babyfish.jimmer.sql.ast.impl.value.ValueGetter;
import org.babyfish.jimmer.sql.ast.tuple.Tuple2;
import org.babyfish.jimmer.sql.dialect.Dialect;
import org.babyfish.jimmer.sql.dialect.MySqlDialect;
import org.babyfish.jimmer.sql.dialect.PostgresDialect;
import org.babyfish.jimmer.sql.exception.ExecutionException;
import org.babyfish.jimmer.sql.meta.MiddleTable;
import org.babyfish.jimmer.sql.runtime.LogicalDeletedBehavior;
import org.babyfish.jimmer.sql.runtime.ReactiveJSqlClientImplementor;
import org.babyfish.jimmer.sql.runtime.Reader;
import org.babyfish.jimmer.sql.runtime.Readers;
import org.babyfish.jimmer.sql.runtime.SqlBuilder;
import org.jspecify.annotations.Nullable;

import io.github.flynndi.jimmer.reactive.ReactiveResultSet;

/** Renders one command without acquiring a connection or retaining a draft context. */
final class ReactiveMiddleTableOperator {

    private final ReactiveJSqlClientImplementor sqlClient;
    private final MiddleTable middleTable;
    private final ImmutableProp prop;
    private final boolean reversed;
    private final boolean observed;
    private final List<ValueGetter> sourceGetters;
    private final List<ValueGetter> targetGetters;
    private final List<ValueGetter> referenceGetters;
    private final List<ValueGetter> getters;

    ReactiveMiddleTableOperator(ReactiveJSqlClientImplementor sqlClient, AssociationType type, boolean reversed) {
        this.sqlClient = sqlClient;
        this.prop = type.getBaseProp();
        this.reversed = reversed;
        this.observed = sqlClient.hasTransactionListeners(prop);
        // AssociationType already resolves mappedBy. reverse() swaps the caller's two endpoints once more.
        var table = type.getMiddleTable(sqlClient.getMetadataStrategy());
        this.middleTable = reversed ? table.getInverse() : table;
        sourceGetters = ValueGetter.valueGetters(sqlClient, reversed ? type.getTargetProp() : type.getSourceProp());
        targetGetters = ValueGetter.valueGetters(sqlClient, reversed ? type.getSourceProp() : type.getTargetProp());
        referenceGetters = ValueGetter.tupleGetters(sourceGetters, targetGetters);
        getters = insertColumns();
    }

    @Nullable
    ImmutableProp observedProperty() {
        return observed && middleTable.getFilterInfo() == null ? prop : null;
    }

    List<Function<StatementExecution, CompletionStage<Integer>>> render(
            List<Tuple2<Object, Object>> pairs, boolean delete, boolean ignoreConflict, boolean deleteUnnecessary) {
        var statements = new ArrayList<Function<StatementExecution, CompletionStage<Integer>>>();
        if (deleteUnnecessary) {
            // Never split the retained targets of a source across DELETE predicates.
            Tuple2.toMultiMap(pairs)
                    .forEach((source, retained) -> statements.add(command(disconnectExcept(source, retained), false, false)));
        }
        var dialect = sqlClient.getDialect();
        // Also bound the number of scalar variables when a pair spans several columns.
        int width = (delete ? referenceGetters : getters).size();
        int batchSize = Math.min(sqlClient.getDefaultBatchSize(), Math.max(1, dialect.getMaxInListSize() / width));
        boolean mysql = dialect instanceof MySqlDialect;
        if ((!delete && !dialect.isMultiInsertionSupported()) || (mysql && observed))
            batchSize = 1;
        for (int start = 0; start < pairs.size();) {
            int end = start + Math.min(batchSize, pairs.size() - start);
            var batch = pairs.subList(start, end);
            SqlBuilder builder;
            if (delete) {
                builder = disconnect(batch);
            } else if (ignoreConflict) {
                builder = connectIfNecessary(batch);
            } else {
                builder = connect(batch);
            }
            statements.add(mysql && (observed || ignoreConflict)
                    ? countedPairs(builder, batch, !delete, ignoreConflict)
                    : command(builder, !delete, false));
            start = end;
        }
        return statements;
    }

    private Function<StatementExecution, CompletionStage<Integer>> countedPairs(SqlBuilder builder,
            List<Tuple2<Object, Object>> pairs, boolean insert, boolean ignoreConflict) {
        if (observed && (middleTable.getFilterInfo() != null || middleTable.getLogicalDeletedInfo() != null))
            throw new UnsupportedOperationException("Cannot identify changed links of " + prop + " from a row count");
        var sql = builder.build();
        return statements -> {
            statements.checkTransaction(observed);
            return statements.update(sql.get_1(), sql.get_3(), sql.get_2()).thenCompose(count -> {
                if (count < 0 || count > pairs.size())
                    throw new ExecutionException("Unexpected affected row count for " + prop + ": " + count);
                if (ignoreConflict && count < pairs.size()) {
                    // MySQL INSERT IGNORE can also suppress unrelated UNIQUE and foreign key violations.
                    var check = SqlBuilder.withVariablePositions(new AstContext(sqlClient));
                    check.sql("select 1 from ").sql(middleTable.getTableName()).enter(ScopeType.WHERE);
                    addFilters(check, true);
                    ComparisonPredicates.renderIn(false, false, referenceGetters, pairs, check.separator());
                    sqlClient.getDialect().renderForUpdate(check.leave(), new ForUpdate(null, null));
                    var probe = check.build();
                    return statements.select(probe.get_1(), probe.get_3(), probe.get_2()).thenApply(rows -> {
                        if (rows.rows().size() != pairs.size())
                            throw new ExecutionException("Some requested links were not saved for " + prop);
                        return count;
                    });
                }
                // Observed pairs are always submitted one by one, in the caller's transaction.
                if (observed && count == 1) {
                    var pair = pairs.getFirst();
                    var source = reversed ? pair.get_2() : pair.get_1();
                    var target = reversed ? pair.get_1() : pair.get_2();
                    var triggers = statements.triggers(sqlClient);
                    if (insert)
                        triggers.fireMiddleTableInsert(prop, source, target, null);
                    else
                        triggers.fireMiddleTableDelete(prop, source, target, null);
                }
                return CompletableFuture.completedFuture(count);
            });
        };
    }

    Function<StatementExecution, CompletionStage<Integer>> command(
            SqlBuilder builder, boolean insert, boolean includeHistory) {
        if (!observed) {
            var sql = builder.build();
            return statements -> statements.update(sql.get_1(), sql.get_3(), sql.get_2());
        }
        if (!(sqlClient.getDialect() instanceof PostgresDialect)) {
            throw new UnsupportedOperationException("Cannot identify changed links of " + prop + " from a row count");
        }
        // RETURNING reports exactly what this statement changed, including ON CONFLICT DO NOTHING.
        builder.sql(" returning ").enter(ScopeType.COMMA);
        // Return columns in property order, even for reverse() and incoming endpoint deletions.
        for (var column : reversed ? targetGetters : sourceGetters)
            builder.separator().sql(column);
        for (var column : reversed ? sourceGetters : targetGetters)
            builder.separator().sql(column);
        var marker = includeHistory ? middleTable.getLogicalDeletedInfo() : null;
        if (marker != null) {
            JoinTableFilters.render(LogicalDeletedBehavior.DEFAULT, marker, null, builder.separator());
        }
        var sql = builder.leave().build();
        var source = sqlClient.getReader(prop.getDeclaringType().getIdProp());
        var target = sqlClient.getReader(prop.getTargetType().getIdProp());
        var reader = Reader.tuple(source, target);
        return statements -> {
            statements.checkTransaction(true);
            return statements.select(sql.get_1(), sql.get_3(), sql.get_2()).thenApply(result -> {
                // Hard deletion clears archived links too. Only live pairs were still attached.
                var live = marker == null ? result
                        : new ReactiveResultSet(result.rows().stream()
                                .filter(row -> Boolean.TRUE.equals(row.get(referenceGetters.size()))).toList());
                var triggers = statements.triggers(sqlClient);
                try {
                    var rows = MemoryResultSet.open(live, sqlClient.getZoneId());
                    for (var pair : Readers.readRows(sqlClient, reader, rows)) {
                        statements.checkCancelled();
                        if (insert)
                            triggers.fireMiddleTableInsert(prop, pair.get_1(), pair.get_2(), null);
                        else
                            triggers.fireMiddleTableDelete(prop, pair.get_1(), pair.get_2(), null);
                    }
                } catch (SQLException ex) {
                    throw new ExecutionException("Cannot read changed associations for " + prop, ex);
                }
                return result.rows().size();
            });
        };
    }

    private SqlBuilder connect(List<Tuple2<Object, Object>> pairs) {
        var builder = SqlBuilder.withVariablePositions(new AstContext(sqlClient));
        var ctx = new UpsertContextImpl(builder, pairs);
        ctx.sql("insert into ").appendTableName().enter(ScopeType.TUPLE).appendInsertedColumns("").leave();
        ctx.sql(" values").appendInsertingRows();
        return builder;
    }

    private SqlBuilder connectIfNecessary(List<Tuple2<Object, Object>> pairs) {
        var dialect = sqlClient.getDialect();
        if (!(dialect instanceof PostgresDialect || dialect instanceof MySqlDialect) || !dialect.isUpsertSupported()) {
            throw new UnsupportedOperationException("Unsupported association conflict handling for " + dialect);
        }
        var builder = SqlBuilder.withVariablePositions(new AstContext(sqlClient));
        dialect.upsert(new UpsertContextImpl(builder, pairs));
        return builder;
    }

    private SqlBuilder disconnect(List<Tuple2<Object, Object>> pairs) {
        var builder = deleteBuilder();
        // Compare complete pairs so a diagonal selection never deletes the cross pairs.
        ComparisonPredicates.renderIn(false, false, referenceGetters, pairs, builder);
        return builder.leave();
    }

    private SqlBuilder disconnectExcept(Object sourceId, Collection<?> targetIds) {
        var builder = deleteBuilder();
        ComparisonPredicates.renderCmp("=", sourceGetters, sourceId, builder);
        ComparisonPredicates.renderIn(false, true, targetGetters, targetIds, builder.separator());
        return builder.leave();
    }

    // Physical removal of an endpoint also removes historical references to its key.
    @Nullable
    SqlBuilder disconnect(Collection<?> ids, boolean logical) {
        var deleted = middleTable.getLogicalDeletedInfo();
        if (middleTable.isReadonly() || (!logical && middleTable.isCascadeDeletedBySource()) ||
                (logical && !middleTable.isDeletedWhenEndpointIsLogicallyDeleted() && deleted == null)) {
            return null;
        }
        if (middleTable.isDeletionBySourcePrevented()) {
            throw new UnsupportedOperationException("Endpoint deletion is prevented by " + middleTable.getTableName());
        }
        var builder = SqlBuilder.withVariablePositions(new AstContext(sqlClient));
        if (logical && !middleTable.isDeletedWhenEndpointIsLogicallyDeleted()) {
            builder.sql("update ").sql(middleTable.getTableName()).sql(" set ")
                    .logicalDeleteAssignment(deleted, null, null);
        } else {
            builder.sql("delete from ").sql(middleTable.getTableName());
        }
        builder.enter(ScopeType.WHERE);
        addFilters(builder, logical);
        ComparisonPredicates.renderIn(false, false, sourceGetters, ids, builder.separator());
        return builder.leave();
    }

    private SqlBuilder deleteBuilder() {
        var builder = SqlBuilder.withVariablePositions(new AstContext(sqlClient));
        builder.sql("delete from ").sql(middleTable.getTableName()).enter(ScopeType.WHERE);
        // Explicit dissociation removes live links only, even when a derived client can query history.
        addFilters(builder, true);
        return builder.separator();
    }

    private void addFilters(SqlBuilder builder, boolean liveOnly) {
        if (liveOnly && middleTable.getLogicalDeletedInfo() != null) {
            JoinTableFilters.render(
                    LogicalDeletedBehavior.DEFAULT, middleTable.getLogicalDeletedInfo(), null, builder.separator());
        }
        if (middleTable.getFilterInfo() != null) {
            JoinTableFilters.render(middleTable.getFilterInfo(), null, builder.separator());
        }
    }

    private List<ValueGetter> insertColumns() {
        var deleted = middleTable.getLogicalDeletedInfo();
        var filter = middleTable.getFilterInfo();
        if (deleted == null && filter == null)
            return referenceGetters;
        var columns = new ArrayList<>(referenceGetters);
        if (deleted != null) {
            columns.add(new ExtraColumn(deleted.getColumnName(), deleted.getType(), deleted::allocateInitializedValue));
        }
        if (filter != null) {
            columns.add(new ExtraColumn(filter.getColumnName(), filter.getType(), filter.getValues()::getFirst));
        }
        return List.copyOf(columns);
    }

    // The full link key is the conflict target. Other unique and foreign key violations must still fail.
    private final class UpsertContextImpl implements Dialect.UpsertContext {
        private final SqlBuilder builder;
        private final List<Tuple2<Object, Object>> rows;

        UpsertContextImpl(SqlBuilder builder, List<Tuple2<Object, Object>> rows) {
            this.builder = builder;
            this.rows = rows;
        }

        @Override
        public boolean hasUpdatedColumns() {
            return false;
        }

        @Override
        public boolean hasUpdateCondition() {
            return false;
        }

        @Override
        public boolean hasGeneratedId() {
            return false;
        }

        @Override
        public boolean isFakeUpdateRequired() {
            return false;
        }

        @Override
        public boolean isUpdateIgnored() {
            return true;
        }

        @Override
        public boolean isComplete() {
            return true;
        }

        @Override
        public boolean isIdInteger() {
            return false;
        }

        @Override
        public boolean hasConflictPredicate() {
            return false;
        }

        @Override
        public List<ValueGetter> getConflictGetters() {
            return getters;
        }

        @Override
        public UpsertContextImpl sql(String sql) {
            builder.sql(sql);
            return this;
        }

        @Override
        public UpsertContextImpl sql(ValueGetter getter) {
            builder.sql(getter);
            return this;
        }

        @Override
        public UpsertContextImpl enter(ScopeType type) {
            builder.enter(type);
            return this;
        }

        @Override
        public UpsertContextImpl separator() {
            builder.separator();
            return this;
        }

        @Override
        public UpsertContextImpl leave() {
            builder.leave();
            return this;
        }

        @Override
        public UpsertContextImpl appendTableName() {
            return sql(middleTable.getTableName());
        }

        @Override
        public UpsertContextImpl appendConflictColumns() {
            return appendInsertedColumns("");
        }

        @Override
        public UpsertContextImpl appendInsertedColumns(String prefix) {
            for (var column : getters)
                separator().sql(prefix).sql(column);
            return this;
        }

        @Override
        public UpsertContextImpl appendInsertingRows() {
            enter(ScopeType.COMMA);
            for (var row : rows) {
                separator().enter(ScopeType.TUPLE);
                appendValues(row);
                leave();
            }
            return leave();
        }

        @Override
        public UpsertContextImpl appendInsertingValues() {
            appendValues(rows.getFirst());
            return this;
        }

        private void appendValues(Tuple2<?, ?> row) {
            for (var column : getters)
                builder.separator().rawVariable(column.get(row));
        }

        @Override
        public UpsertContextImpl appendConflictPredicate(String alias) {
            return this;
        }

        @Override
        public UpsertContextImpl appendGeneratedId() {
            return this;
        }

        @Override
        public UpsertContextImpl appendId() {
            return this;
        }

        @Override
        public UpsertContextImpl appendFakeUpdateAssignment(String prefix, String suffix) {
            return this;
        }

        @Override
        public UpsertContextImpl appendUpdatingAssignments(
                String targetPrefix, String targetSuffix, String sourcePrefix, String sourceSuffix) {
            return this;
        }

        @Override
        public UpsertContextImpl appendConditionalUpdatingAssignments(
                String sourcePrefix, String sourceSuffix, String valuePrefix, String valueSuffix) {
            return this;
        }

        @Override
        public UpsertContextImpl appendUpdateCondition(
                String targetPrefix, String targetSuffix, String sourcePrefix, String sourceSuffix) {
            return this;
        }
    }

    // Like MiddleTableOperator's DeletedGetter and FilterGetter, these columns also participate
    // in the conflict key but have no corresponding property on either endpoint.
    private final class ExtraColumn implements ValueGetter, GetterMetadata {
        private final String name;
        private final Class<?> type;
        private final Supplier<?> value;

        ExtraColumn(String name, Class<?> type, Supplier<?> value) {
            this.name = name;
            this.type = type;
            this.value = value;
        }

        @Override
        public Object get(Object pair) {
            return Variables.process(value.get(), type, sqlClient);
        }

        @Override
        public GetterMetadata metadata() {
            return this;
        }

        @Override
        public ImmutableProp getValueProp() {
            return null;
        }

        @Override
        public String getColumnName() {
            return name;
        }

        @Override
        public boolean isForeignKey() {
            return false;
        }

        @Override
        public boolean isNullable() {
            return false;
        }

        @Override
        public boolean isJson() {
            return false;
        }

        @Override
        public boolean hasDefaultValue() {
            return false;
        }

        @Override
        public Object getDefaultValue() {
            return null;
        }

        @Override
        public Class<?> getSqlType() {
            var provider = sqlClient.getScalarProvider(type);
            return provider != null ? provider.getSqlType() : type;
        }

        @Override
        public String getSqlTypeName() {
            return sqlClient.getMetadataStrategy().getSqlTypeStrategy().sqlType(getSqlType());
        }

        @Override
        public void renderTo(AbstractSqlBuilder<?> builder) {
            builder.sql(name);
        }
    }
}
