package io.github.flynndi.jimmer.reactive.quarkus.it.postgres.cache;

import org.babyfish.jimmer.meta.ImmutableProp;
import org.babyfish.jimmer.meta.ImmutableType;

import io.github.flynndi.jimmer.reactive.cache.ReactiveCache;
import io.github.flynndi.jimmer.reactive.cache.ReactiveCacheFactory;
import io.github.flynndi.jimmer.reactive.quarkus.it.model.FilterFolderProps;
import io.github.flynndi.jimmer.reactive.quarkus.it.model.TempBook;
import io.github.flynndi.jimmer.reactive.quarkus.it.support.TestCache;

record BookCacheFactory(TestCache cache) implements ReactiveCacheFactory {
    @Override
    public ReactiveCache<?, ?> createObjectCache(ImmutableType type) {
        return type.getJavaClass() == TempBook.class ? cache : null;
    }

    @Override
    public ReactiveCache<?, ?> createAssociatedIdListCache(ImmutableProp prop) {
        return prop.equals(FilterFolderProps.CHILDREN.unwrap()) ? new TestCache() : null;
    }
}
