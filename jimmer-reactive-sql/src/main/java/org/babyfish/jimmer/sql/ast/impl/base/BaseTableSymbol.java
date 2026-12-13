package org.babyfish.jimmer.sql.ast.impl.base;

import java.util.List;

import org.babyfish.jimmer.sql.JoinType;
import org.babyfish.jimmer.sql.ast.Selection;
import org.babyfish.jimmer.sql.ast.impl.query.ConfigurableBaseQueryImpl;
import org.babyfish.jimmer.sql.ast.impl.table.WeakJoinHandle;
import org.babyfish.jimmer.sql.ast.table.BaseTable;
import org.babyfish.jimmer.sql.ast.table.spi.BaseTableFactory;
import org.babyfish.jimmer.sql.ast.table.spi.BaseTableSelectionLayout;
import org.babyfish.jimmer.sql.ast.table.spi.TableLike;

public interface BaseTableSymbol extends BaseTable {

    ConfigurableBaseQueryImpl<?> getQuery();

    List<Selection<?>> getSelections();

    BaseTableSelectionLayout getSelectionLayout();

    BaseTableFactory<?, ?> getBaseTableFactory();

    TableLike<?> getParent();

    WeakJoinHandle getWeakJoinHandle();

    JoinType getJoinType();

    boolean isCte();

    boolean isRecursiveCte();

    BaseTableSymbol getRecursive();
}
