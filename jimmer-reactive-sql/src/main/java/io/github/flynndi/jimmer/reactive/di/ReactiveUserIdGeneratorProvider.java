package io.github.flynndi.jimmer.reactive.di;

import org.babyfish.jimmer.sql.meta.UserIdGenerator;

public interface ReactiveUserIdGeneratorProvider extends ReactiveStrategyProvider<UserIdGenerator<?>> {
    ReactiveUserIdGeneratorProvider DEFAULT = new ReactiveUserIdGeneratorProvider() {
    };
}
