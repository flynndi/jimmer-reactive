// Jimmer Reactive: Decode BinLog nodes with the configured readers, scalar providers and JSON codec.
package org.babyfish.jimmer.sql.event.binlog.impl;

import java.util.List;

import org.babyfish.jimmer.ImmutableObjects;
import org.babyfish.jimmer.jackson.codec.JsonCodec;
import org.babyfish.jimmer.jackson.codec.Node;
import org.babyfish.jimmer.meta.EmbeddedLevel;
import org.babyfish.jimmer.meta.ImmutableProp;
import org.babyfish.jimmer.meta.TargetLevel;
import org.babyfish.jimmer.runtime.DraftSpi;
import org.babyfish.jimmer.runtime.Internal;
import org.babyfish.jimmer.sql.exception.ExecutionException;

final class ValueParser {

    private ValueParser() {
    }

    static void addEntityProp(DraftSpi draft, List<ImmutableProp> chain, Node node, BinLogParser parser) {
        var first = chain.getFirst();
        if (first.isEmbedded(EmbeddedLevel.BOTH)) {
            for (var prop : chain) {
                var id = prop.getId();
                if (prop.getTargetType() != null) {
                    if (!draft.__isLoaded(id)) {
                        draft.__set(id, Internal.produce(prop.getTargetType(), null, null));
                    }
                    draft = (DraftSpi) draft.__get(id);
                } else {
                    Object value = parseSingleValue(parser, node, prop);
                    if (value != null || prop.isNullable())
                        draft.__set(id, value);
                }
            }
        } else if (first.isAssociation(TargetLevel.PERSISTENT)) {
            var target = first.getTargetType();
            var id = parseSingleValue(parser, node, target.getIdProp());
            draft.__set(first.getId(), ImmutableObjects.makeIdOnly(target, id));
        } else {
            draft.__set(first.getId(), parseSingleValue(parser, node, first));
        }
    }

    static Object parseSingleValue(BinLogParser parser, Node node, ImmutableProp prop) {
        if (node.isNull())
            return null;
        var reader = parser.reader(prop);
        if (reader != null)
            return reader.read(prop, node);
        var provider = parser.sqlClient().getScalarProvider(prop);
        if (provider == null)
            return valueOrError(parser.codec(), node, prop.getReturnClass());
        Object value;
        if (provider.isJsonScalar()) {
            // CDC can supply the JSON value itself or the serialized database text.
            String json = node.toString();
            value = json.startsWith("\"") ? node.castTo(String.class) : json;
        } else {
            value = valueOrError(parser.codec(), node, provider.getSqlType());
        }
        try {
            return provider.toScalar(value);
        } catch (Exception ex) {
            throw new ExecutionException("Cannot decode binlog value for " + prop, ex);
        }
    }

    static Object valueOrError(JsonCodec<?> codec, Node node, Class<?> type) {
        if (node.isNull())
            return null;
        try {
            // Node.castTo can silently coerce malformed numeric IDs to zero.
            return node.convertTo(type, codec.converter());
        } catch (Exception ex) {
            throw new IllegalArgumentException("Cannot convert binlog value to " + type.getName(), ex);
        }
    }
}
