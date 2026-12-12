package io.github.flynndi.jimmer.reactive;

import org.babyfish.jimmer.Page;
import org.babyfish.jimmer.Slice;
import org.babyfish.jimmer.sql.ast.query.LockMode;
import org.babyfish.jimmer.sql.ast.query.LockWait;

import java.util.concurrent.CompletionStage;
import java.util.function.Function;

public interface ReactiveConfigurableRootQuery<R> extends ReactiveTypedRootQuery<R> {

    ReactiveConfigurableRootQuery<R> limit(int limit);

    ReactiveConfigurableRootQuery<R> offset(long offset);

    ReactiveConfigurableRootQuery<R> limit(int limit, long offset);

    ReactiveConfigurableRootQuery<R> distinct();

    /** Check for matching rows, ignoring the current limit and offset. */
    CompletionStage<Boolean> exists();

    CompletionStage<Long> fetchUnlimitedCount();

    default CompletionStage<Page<R>> fetchPage(int pageIndex, int pageSize) {
        return fetchPage(pageIndex, pageSize, ReactivePageFactory.standard());
    }

    <P> CompletionStage<P> fetchPage(int pageIndex, int pageSize, ReactivePageFactory<R, P> factory);

    CompletionStage<Slice<R>> fetchSlice(int limit, int offset);

    ReactiveConfigurableRootQuery<R> setReverseSortOptimizationEnabled(boolean enabled);

    /** Acquire row locks on the current connection. An external transaction controls their lifetime. */
    default ReactiveConfigurableRootQuery<R> forUpdate() {
        return forUpdate(true);
    }

    ReactiveConfigurableRootQuery<R> forUpdate(boolean forUpdate);

    ReactiveConfigurableRootQuery<R> forUpdate(LockMode mode, LockWait wait);

    /** Replace only the projection. Capture the original table in the callback. */
    <X> ReactiveConfigurableRootQuery<X> reselect(
            Function<ReactiveRootSelectable, ReactiveConfigurableRootQuery<X>> block
    );
}
