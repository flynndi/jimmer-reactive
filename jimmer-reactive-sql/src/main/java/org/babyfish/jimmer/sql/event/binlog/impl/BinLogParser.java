// Jimmer Reactive: Read database columns directly from Node, independent of the Jackson version.
package org.babyfish.jimmer.sql.event.binlog.impl;

import java.util.Iterator;
import java.util.List;
import java.util.Map;

import org.babyfish.jimmer.impl.util.PropCache;
import org.babyfish.jimmer.jackson.codec.JsonCodec;
import org.babyfish.jimmer.jackson.codec.Node;
import org.babyfish.jimmer.meta.*;
import org.babyfish.jimmer.runtime.DraftSpi;
import org.babyfish.jimmer.runtime.ImmutableSpi;
import org.babyfish.jimmer.runtime.Internal;
import org.babyfish.jimmer.sql.InheritanceType;
import org.babyfish.jimmer.sql.association.meta.AssociationType;
import org.babyfish.jimmer.sql.ast.impl.mutation.EmbeddableObjects;
import org.babyfish.jimmer.sql.event.binlog.BinLogPropReader;
import org.babyfish.jimmer.sql.meta.MetadataStrategy;
import org.babyfish.jimmer.sql.meta.SingleColumn;
import org.babyfish.jimmer.sql.meta.impl.DatabaseIdentifiers;
import org.babyfish.jimmer.sql.runtime.ReactiveJSqlClientImplementor;

final class BinLogParser {

    private final ReactiveJSqlClientImplementor sqlClient;
    private final JsonCodec<?> jsonCodec;
    private final PropCache<BinLogPropReader> readerCache;

    BinLogParser(
            ReactiveJSqlClientImplementor sqlClient, JsonCodec<?> jsonCodec,
            Map<ImmutableProp, BinLogPropReader> propReaders, Map<Class<?>, BinLogPropReader> typeReaders) {
        this.sqlClient = sqlClient;
        this.jsonCodec = jsonCodec;
        var byProp = Map.copyOf(propReaders);
        var byType = Map.copyOf(typeReaders);
        readerCache = new PropCache<>(prop -> {
            var reader = reader(prop, byProp);
            return reader != null ? reader : byType.get(prop.getElementClass());
        }, true);
    }

    ReactiveJSqlClientImplementor sqlClient() {
        return sqlClient;
    }

    BinLogPropReader reader(ImmutableProp prop) {
        return readerCache.get(prop);
    }

    JsonCodec<?> codec() {
        return jsonCodec;
    }

    ImmutableSpi parseEntity(ImmutableType type, Node node) {
        if (node == null)
            return null;
        MetadataStrategy strategy = sqlClient.getMetadataStrategy();
        InheritanceInfo inheritanceInfo = type.getInheritanceInfo();
        if (inheritanceInfo != null && inheritanceInfo.getStrategy() != InheritanceType.SINGLE_TABLE) {
            inheritanceInfo = null;
        }
        ImmutableType actualType = inheritanceInfo != null ? concreteType(type, inheritanceInfo, node) : type;
        InheritanceInfo singleTableInfo = inheritanceInfo;
        return (ImmutableSpi) Internal.produce(actualType, null, true, draft -> {
            Iterator<Map.Entry<String, Node>> itr = node.fieldsIterator();
            while (itr.hasNext()) {
                Map.Entry<String, Node> entry = itr.next();
                String columnName = entry.getKey();
                List<ImmutableProp> chain = actualType.getPropChain(columnName, strategy, true);
                if (chain == null) {
                    if (singleTableInfo != null && isSubtypeColumn(singleTableInfo, columnName, strategy)) {
                        continue;
                    }
                    chain = actualType.getPropChain(columnName, strategy);
                }
                ValueParser.addEntityProp((DraftSpi) draft, chain, entry.getValue(), this);
            }
            for (ImmutableProp prop : actualType.getProps().values()) {
                if (prop.isMutable() && prop.isEmbedded(EmbeddedLevel.BOTH) && ((DraftSpi) draft).__isLoaded(prop.getId())) {
                    if (!EmbeddableObjects.isCompleted(((DraftSpi) draft).__get(prop.getId()))) {
                        if (!prop.isNullable()) {
                            throw new IllegalArgumentException(
                                    "Illegal binlog data, the property \"" + prop + "\" is not nullable");
                        }
                        ((DraftSpi) draft).__set(prop.getId(), null);
                    }
                }
            }
        });
    }

    private ImmutableType concreteType(ImmutableType type, InheritanceInfo info, Node node) {
        ImmutableProp discriminatorProp = info.getDiscriminatorProp();
        SingleColumn column = discriminatorProp.getStorage(sqlClient.getMetadataStrategy());
        String columnName = DatabaseIdentifiers.comparableIdentifier(column.getName());
        Object discriminator = null;
        Iterator<Map.Entry<String, Node>> itr = node.fieldsIterator();
        while (itr.hasNext()) {
            Map.Entry<String, Node> entry = itr.next();
            if (DatabaseIdentifiers.comparableIdentifier(entry.getKey()).equals(columnName)) {
                discriminator = ValueParser.parseSingleValue(this, entry.getValue(), discriminatorProp);
                break;
            }
        }
        ImmutableType actualType = info.getDiscriminatorTypeMap(type).get(discriminator);
        if (actualType == null) {
            throw new IllegalArgumentException(
                    "Cannot resolve the concrete type of \"" + type +
                            "\" from binlog data because there is no type mapped by discriminator value \"" + discriminator
                            + "\"");
        }
        return actualType;
    }

    private static boolean isSubtypeColumn(InheritanceInfo info, String columnName, MetadataStrategy strategy) {
        for (ImmutableType subtype : info.getRootType().getAllDerivedTypes()) {
            if (subtype.getPropChain(columnName, strategy, true) != null) {
                return true;
            }
        }
        return false;
    }

    MiddleRow<Object, Object> parseMiddleRow(AssociationType type, Node data) {
        if (data == null)
            return null;
        var deletedInfo = type.getJoinTableDeletedInfo();
        var filterInfo = type.getJoinTableFilterInfo();
        String deletedColumn = deletedInfo != null ? DatabaseIdentifiers.comparableIdentifier(deletedInfo.getColumnName())
                : null;
        String filterColumn = filterInfo != null ? DatabaseIdentifiers.comparableIdentifier(filterInfo.getColumnName()) : null;
        Object sourceId = null, targetId = null, filteredValue = null;
        Boolean deleted = null;
        var fields = data.fieldsIterator();
        while (fields.hasNext()) {
            var field = fields.next();
            String column = DatabaseIdentifiers.comparableIdentifier(field.getKey());
            Node value = field.getValue();
            if (column.equals(deletedColumn)) {
                deleted = deletedInfo.isDeleted(ValueParser.valueOrError(jsonCodec, value, deletedInfo.getType()));
            } else if (column.equals(filterColumn)) {
                filteredValue = ValueParser.valueOrError(jsonCodec, value, filterInfo.getType());
            } else {
                var chain = type.getPropChain(field.getKey(), sqlClient.getMetadataStrategy(), true);
                if (chain == null)
                    continue;
                if (chain.getFirst() == type.getSourceProp()) {
                    sourceId = readId(sourceId, chain, value);
                } else if (chain.getFirst() == type.getTargetProp()) {
                    targetId = readId(targetId, chain, value);
                }
            }
        }
        return new MiddleRow<>(sourceId, targetId, deleted, filteredValue);
    }

    private Object readId(Object base, List<ImmutableProp> chain, Node value) {
        var prop = chain.getFirst().getTargetType().getIdProp();
        if (value.isNull())
            throw new IllegalArgumentException("Null ID in binlog association: " + prop);
        if (!prop.isEmbedded(EmbeddedLevel.SCALAR))
            return ValueParser.parseSingleValue(this, value, prop);
        return Internal.produce(prop.getTargetType(), base, true,
                draft -> ValueParser.addEntityProp((DraftSpi) draft, chain.subList(2, chain.size()), value, this));
    }

    private static BinLogPropReader reader(
            ImmutableProp prop,
            Map<ImmutableProp, BinLogPropReader> configuredReaderMap) {
        BinLogPropReader reader = configuredReaderMap.get(prop);
        if (reader != null) {
            return reader;
        }
        for (ImmutableType superType : prop.getDeclaringType().getSuperTypes()) {
            ImmutableProp superProp = superType.getProps().get(prop.getName());
            if (superProp != null) {
                BinLogPropReader superReader = reader(superProp, configuredReaderMap);
                if (reader == null) {
                    reader = superReader;
                } else if (!reader.equals(superReader)) {
                    throw new ModelException(
                            "Conflict super binlog reader for property \"" +
                                    prop +
                                    "\"");
                }
            }
        }
        return reader;
    }
}
