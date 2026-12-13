package org.babyfish.jimmer.sql.runtime;

import java.util.List;

import org.babyfish.jimmer.sql.ast.Selection;

public interface TupleMapper<T> extends TupleCreator<T> {

    List<Selection<?>> getSelections();
}
