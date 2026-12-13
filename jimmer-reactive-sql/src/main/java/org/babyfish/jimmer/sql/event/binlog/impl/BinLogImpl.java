// Jimmer Reactive: Dispatch decoded CDC rows to the external trigger source without a JDBC connection.
package org.babyfish.jimmer.sql.event.binlog.impl;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import org.babyfish.jimmer.jackson.codec.JsonCodec;
import org.babyfish.jimmer.jackson.codec.Node;
import org.babyfish.jimmer.meta.ImmutableProp;
import org.babyfish.jimmer.meta.ImmutableType;
import org.babyfish.jimmer.runtime.ImmutableSpi;
import org.babyfish.jimmer.sql.association.meta.AssociationType;
import org.babyfish.jimmer.sql.ast.impl.mutation.EmbeddableObjects;
import org.babyfish.jimmer.sql.event.binlog.BinLog;
import org.babyfish.jimmer.sql.event.binlog.BinLogPropReader;
import org.babyfish.jimmer.sql.meta.JoinTableFilterInfo;
import org.babyfish.jimmer.sql.meta.impl.DatabaseIdentifiers;
import org.babyfish.jimmer.sql.runtime.ReactiveJSqlClientImplementor;
import org.slf4j.LoggerFactory;

import io.github.flynndi.jimmer.reactive.ReactiveTriggers;
import io.github.flynndi.jimmer.reactive.cache.ReactiveTransactionCacheOperator;

public final class BinLogImpl implements BinLog {

    private final BinLogParser parser;
    private final ReactiveTriggers triggers;

    public BinLogImpl(
            ReactiveJSqlClientImplementor client, JsonCodec<?> codec,
            Map<ImmutableProp, BinLogPropReader> propReaders, Map<Class<?>, BinLogPropReader> typeReaders,
            ReactiveTriggers triggers) {
        this.parser = new BinLogParser(client, codec, propReaders, typeReaders);
        this.triggers = triggers;
    }

    @Override
    public void accept(String tableName, Node oldData, Node newData) {
        accept(tableName, oldData, newData, null);
    }

    @Override
    public void accept(String tableName, Node oldData, Node newData, String reason) {
        if (oldData != null && oldData.isNull())
            oldData = null;
        if (newData != null && newData.isNull())
            newData = null;
        if (oldData == null && newData == null)
            return;

        var client = parser.sqlClient();
        var types = client.getEntityManager().getTypeMapByServiceAndTable(
                client.getMicroServiceName(), tableName, client.getMetadataStrategy());
        if (types.isEmpty()) {
            if (!ReactiveTransactionCacheOperator.TABLE_NAME.equals(DatabaseIdentifiers.comparableIdentifier(tableName))) {
                LoggerFactory.getLogger(BinLog.class).warn("Unmanaged binlog table: {}", tableName);
            }
            return;
        }
        // Several filtered associations can share a table. Decode the whole change before notifying anyone.
        var changes = new ArrayList<Runnable>();
        for (ImmutableType type : types.values()) {
            if (type instanceof AssociationType association) {
                middleChanges(association, oldData, newData, reason, changes);
            } else {
                var before = parser.parseEntity(type, oldData);
                var after = parser.parseEntity(type, newData);
                changes.add(() -> triggers.fireEntityTableChange(before, after, reason));
            }
        }
        changes.forEach(Runnable::run);
    }

    private void middleChanges(
            AssociationType type, Node oldData, Node newData, String reason, List<Runnable> changes) {
        var before = parser.parseMiddleRow(type, oldData);
        var after = MiddleRow.merge(before, parser.parseMiddleRow(type, newData));
        var prop = type.getBaseProp();
        var filter = type.getJoinTableFilterInfo();
        boolean detach = visible(before, filter);
        boolean attach = visible(after, filter);
        if (detach && attach && before.sourceId.equals(after.sourceId) && before.targetId.equals(after.targetId)) {
            return;
        }
        if (detach) {
            changes.add(() -> triggers.fireMiddleTableDelete(prop, before.sourceId, before.targetId, reason));
        }
        if (attach) {
            changes.add(() -> triggers.fireMiddleTableInsert(prop, after.sourceId, after.targetId, reason));
        }
    }

    private static boolean visible(MiddleRow<?, ?> row, JoinTableFilterInfo filter) {
        if (row == null || Boolean.TRUE.equals(row.deleted))
            return false;
        if (!complete(row.sourceId) || !complete(row.targetId)) {
            throw new IllegalArgumentException("A binlog association change requires both IDs");
        }
        return filter == null || row.filteredValue == null || filter.getValues().contains(row.filteredValue);
    }

    private static boolean complete(Object id) {
        return id != null && (!(id instanceof ImmutableSpi) || EmbeddableObjects.isCompleted(id));
    }
}
