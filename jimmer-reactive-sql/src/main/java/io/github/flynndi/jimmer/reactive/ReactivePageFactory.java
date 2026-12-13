package io.github.flynndi.jimmer.reactive;

import java.util.List;

import org.babyfish.jimmer.Page;

@FunctionalInterface
public interface ReactivePageFactory<R, P> {

    P create(List<R> rows, long totalCount, ReactivePageSource source);

    static <R> ReactivePageFactory<R, Page<R>> standard() {
        return (rows, total, source) -> new Page<>(rows, total,
                source.pageSize() == Integer.MAX_VALUE ? 1 : Math.ceilDiv(total, source.pageSize()));
    }
}
