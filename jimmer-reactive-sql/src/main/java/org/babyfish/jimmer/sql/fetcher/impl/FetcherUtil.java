// Jimmer Reactive: Share fetch planning and draft materialization independently of database I/O.
package org.babyfish.jimmer.sql.fetcher.impl;

import org.babyfish.jimmer.meta.EmbeddedLevel;
import org.babyfish.jimmer.meta.ImmutableProp;
import org.babyfish.jimmer.meta.PropId;
import org.babyfish.jimmer.meta.TargetLevel;
import org.babyfish.jimmer.runtime.DraftSpi;
import org.babyfish.jimmer.sql.ast.Selection;
import org.babyfish.jimmer.sql.fetcher.Fetcher;
import org.babyfish.jimmer.sql.fetcher.Field;
import org.babyfish.jimmer.sql.runtime.ReactiveJSqlClientImplementor;
import org.babyfish.jimmer.sql.runtime.TupleCreator;

import java.util.*;
import java.util.function.Function;

public class FetcherUtil {

    private FetcherUtil() {}

    @SuppressWarnings("unchecked")
    public static Object convert(
            List<Selection<?>> selections,
            TupleCreator<?> tupleCreator,
            Object row
    ) {
        Map<Integer, Object> indexValueMap = null;
        for (int i = 0; i < selections.size(); i++) {
            Selection<?> selection = selections.get(i);
            if (selection instanceof FetcherSelection<?>) {
                Function<Object, Object> converter =
                        (Function<Object, Object>) ((FetcherSelection<?>) selection).getConverter();
                if (converter != null) {
                    if (indexValueMap == null) {
                        indexValueMap = new HashMap<>();
                    }
                    Object value = ColumnAccessors.get(row, i, tupleCreator);
                    indexValueMap.put(i, value != null ? converter.apply(value) : null);
                }
            }
        }
        return indexValueMap != null ?
                ColumnAccessors.set(row, indexValueMap, tupleCreator) :
                row;
    }

    static int determineBatchSize(ReactiveJSqlClientImplementor sqlClient, Field field) {
        int size = field.getBatchSize();
        if (size == 0) {
            if (field.getProp().isReferenceList(TargetLevel.PERSISTENT)) {
                return sqlClient.getDefaultListBatchSize();
            }
            return sqlClient.getDefaultBatchSize();
        }
        return size;
    }

    static void setDraftProp(DraftSpi draft, Object value, Field field) {
        PropId propId = field.getProp().getId();
        if (value == null && field.getProp().isReferenceList(TargetLevel.ENTITY)) {
            draft.__set(propId, Collections.emptyList());
        } else {
            draft.__set(propId, value);
        }
        show(draft, field);
    }

    static void show(DraftSpi draft, Field field) {
        if (!field.isImplicit()) {
            ImmutableProp prop = field.getProp();
            draft.__show(prop.getId(), true);
            if (prop.isEmbedded(EmbeddedLevel.SCALAR)) {
                Fetcher<?> childFetcher = field.getChildFetcher(true);
                if (childFetcher != null) {
                    for (Field childField : childFetcher.getFieldMap().values()) {
                        PropId childPropId = childField.getProp().getId();
                        if (draft.__isLoaded(childPropId)) {
                            DraftSpi childDraft = (DraftSpi) draft.__get(childPropId);
                            if (childDraft != null) {
                                show(childDraft, childField);
                            }
                        }
                    }
                }
            }
        }
    }

    static boolean isFetchRequired(ReactiveJSqlClientImplementor sqlClient, Field field) {
        ImmutableProp prop = field.getProp();
        if (!prop.getDependencies().isEmpty()) {
            return false;
        }
        if (!prop.hasTransientResolver() && !prop.isAssociation(TargetLevel.ENTITY)) {
            return false;
        }
        return !field.isSimpleField() || (
                !field.isRawId() &&
                        sqlClient.getFilters().getFilter(field.getProp().getTargetType()) != null
        );
    }
}
