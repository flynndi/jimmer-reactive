// Jimmer Reactive: Allow existence checks to omit only the root ordering.
package org.babyfish.jimmer.sql.ast.impl.query;

public enum QueryRenderMode {

    NORMAL,

    WITHOUT_ROOT_SORTING,

    WITHOUT_SORTING_AND_PAGING,

    WITHOUT_NESTED_BASE_TABLE_SORTING_AND_PAGING
}
