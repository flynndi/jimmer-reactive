// Jimmer Reactive: Keep query construction and rendering independent of JDBC execution.
package org.babyfish.jimmer.sql.ast.query;

import java.util.function.BiFunction;

import org.babyfish.jimmer.lang.NewChain;
import org.babyfish.jimmer.sql.ast.table.spi.TableLike;
import org.jetbrains.annotations.Nullable;

public interface ConfigurableRootQuery<T extends TableLike<?>, R> extends TypedRootQuery<R> {

    @NewChain
    <X> ConfigurableRootQuery<T, X> reselect(
            BiFunction<MutableRootQuery<T>, T, ConfigurableRootQuery<T, X>> block);

    @NewChain
    ConfigurableRootQuery<T, R> distinct();

    @NewChain
    ConfigurableRootQuery<T, R> limit(int limit);

    @NewChain
    ConfigurableRootQuery<T, R> offset(long offset);

    @NewChain
    ConfigurableRootQuery<T, R> limit(int limit, long offset);

    @NewChain
    ConfigurableRootQuery<T, R> withoutSortingAndPaging();

    /**
     * @return If the original query does not have `order by` clause, returns null
     */
    @NewChain
    @Nullable
    ConfigurableRootQuery<T, R> reverseSorting();

    @NewChain
    ConfigurableRootQuery<T, R> setReverseSortOptimizationEnabled(boolean enabled);

    @NewChain
    default ConfigurableRootQuery<T, R> forUpdate() {
        return forUpdate(true);
    }

    @NewChain
    ConfigurableRootQuery<T, R> forUpdate(boolean forUpdate);

    @NewChain
    ConfigurableRootQuery<T, R> forUpdate(LockMode lockMode, LockWait lockWait);

    /**
     * Set the hint
     *
     * @param hint Optional hint, both <b>/&#42;+ sth &#42;/</b> and <b>sth</b> are OK.
     * @return A new query object
     */
    @NewChain
    ConfigurableRootQuery<T, R> hint(@Nullable String hint);
}
