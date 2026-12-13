package io.github.flynndi.jimmer.reactive.di;

import org.babyfish.jimmer.sql.meta.LogicalDeletedValueGenerator;

public interface ReactiveLogicalDeletedValueGeneratorProvider
        extends ReactiveStrategyProvider<LogicalDeletedValueGenerator<?>> {
    ReactiveLogicalDeletedValueGeneratorProvider DEFAULT = new ReactiveLogicalDeletedValueGeneratorProvider() {
    };
}
