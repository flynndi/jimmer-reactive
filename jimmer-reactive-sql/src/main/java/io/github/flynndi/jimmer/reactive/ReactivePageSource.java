package io.github.flynndi.jimmer.reactive;

/** Pagination metadata available to a custom page factory. The first page has index zero. */
public record ReactivePageSource(int pageIndex, int pageSize) {
}
