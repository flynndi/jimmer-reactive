package org.babyfish.jimmer.sql.ast.table;

import java.util.function.Function;

import org.babyfish.jimmer.sql.ImmutableProps;
import org.babyfish.jimmer.sql.association.Association;
import org.babyfish.jimmer.sql.association.meta.AssociationType;
import org.babyfish.jimmer.sql.ast.PropExpression;
import org.babyfish.jimmer.sql.ast.impl.table.AssociationTableProxyImpl;

public interface AssociationTable<SE, ST extends Table<SE>, TE, TT extends Table<TE>> extends TableEx<Association<SE, TE>> {

    @SuppressWarnings("unchecked")
    default ST source() {
        return (ST) join("source");
    }

    default <SID> PropExpression<SID> sourceId() {
        return getAssociatedId("source");
    }

    default <TID> PropExpression<TID> targetId() {
        return getAssociatedId("target");
    }

    @SuppressWarnings("unchecked")
    default TT target() {
        return (TT) join("target");
    }

    static <SE, ST extends Table<SE>, TE, TT extends Table<TE>> AssociationTable<SE, ST, TE, TT> of(Class<ST> sourceTableType,
            Function<ST, TT> targetTableGetter) {
        return AssociationTableProxyImpl.table(
                AssociationType.of(
                        ImmutableProps.join(sourceTableType, targetTableGetter)));
    }
}
