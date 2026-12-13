package org.babyfish.jimmer.sql.ast.query;

import java.util.List;

import org.babyfish.jimmer.sql.ast.Selection;
import org.babyfish.jimmer.sql.ast.table.BaseTable;
import org.babyfish.jimmer.sql.ast.table.spi.BaseTableFactory;

public interface BaseTableProjection<B extends BaseTable> {

    List<Selection<?>> getSelections();

    BaseTableFactory<B, B> getBaseTableFactory();
}
