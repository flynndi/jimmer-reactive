package io.github.flynndi.jimmer.reactive.quarkus.runtime.di;

import io.github.flynndi.jimmer.reactive.ReactiveJSqlClient;
import io.github.flynndi.jimmer.reactive.ReactiveTransientResolver;
import io.github.flynndi.jimmer.reactive.di.ReactiveLogicalDeletedValueGeneratorProvider;
import io.github.flynndi.jimmer.reactive.di.ReactiveStrategyProvider;
import io.github.flynndi.jimmer.reactive.di.ReactiveTransientResolverProvider;
import io.github.flynndi.jimmer.reactive.di.ReactiveUserIdGeneratorProvider;
import io.quarkus.reactive.datasource.ReactiveDataSource.ReactiveDataSourceLiteral;
import jakarta.enterprise.context.Dependent;
import jakarta.enterprise.inject.Any;
import jakarta.enterprise.inject.Default;
import jakarta.enterprise.inject.Instance;
import jakarta.enterprise.inject.literal.NamedLiteral;
import jakarta.inject.Inject;
import org.babyfish.jimmer.sql.meta.LogicalDeletedValueGenerator;
import org.babyfish.jimmer.sql.meta.UserIdGenerator;

/** CDI owns the instances selected for the lifetime of each managed client. */
@Dependent
public class JimmerProviderBeans {
    @Inject @Any Instance<ReactiveUserIdGeneratorProvider> idProviders;
    @Inject @Any Instance<ReactiveLogicalDeletedValueGeneratorProvider> deleteProviders;
    @Inject @Any Instance<ReactiveTransientResolverProvider> resolverProviders;
    @Inject @Any Instance<UserIdGenerator<?>> ids;
    @Inject @Any Instance<LogicalDeletedValueGenerator<?>> deletes;
    @Inject @Any Instance<ReactiveTransientResolver<?, ?>> resolvers;

    public void configure(String name, ReactiveJSqlClient.Builder builder) {
        var id = select(idProviders, name);
        var deleted = select(deleteProviders, name);
        var resolver = select(resolverProviders, name);
        builder.setUserIdGeneratorProvider(id.isUnsatisfied() ? new Ids(ids, name) : id.get());
        builder.setLogicalDeletedValueGeneratorProvider(deleted.isUnsatisfied() ? new Deleted(deletes, name) : deleted.get());
        builder.setTransientResolverProvider(resolver.isUnsatisfied() ? new Resolvers(resolvers, name) : resolver.get());
    }

    private static <T> Instance<T> select(Instance<T> beans, String name) {
        var scoped = beans.select(new ReactiveDataSourceLiteral(name));
        return scoped.isUnsatisfied() ? beans.select(Default.Literal.INSTANCE) : scoped;
    }

    private abstract static class Strategies<T> implements ReactiveStrategyProvider<T> {
        private final Instance<T> beans;
        private final String source;

        Strategies(Instance<T> beans, String source) {
            this.beans = beans;
            this.source = source;
        }

        @Override
        public T get(Class<? extends T> type, ReactiveJSqlClient client) throws Exception {
            var selected = select(beans.select(type), source);
            return selected.isUnsatisfied() ? ReactiveStrategyProvider.super.get(type, client) : selected.get();
        }

        @Override
        public T get(String ref, ReactiveJSqlClient client) {
            var bean = select(beans.select(NamedLiteral.of(ref)), source);
            if (bean.isUnsatisfied()) {
                throw new IllegalArgumentException("No Jimmer bean named '" + ref + "' for data source '" + source + "'");
            }
            return bean.get();
        }
    }

    private static final class Ids extends Strategies<UserIdGenerator<?>> implements ReactiveUserIdGeneratorProvider {
        Ids(Instance<UserIdGenerator<?>> beans, String source) { super(beans, source); }
    }

    private static final class Deleted extends Strategies<LogicalDeletedValueGenerator<?>> implements ReactiveLogicalDeletedValueGeneratorProvider {
        Deleted(Instance<LogicalDeletedValueGenerator<?>> beans, String source) { super(beans, source); }
    }

    private static final class Resolvers extends Strategies<ReactiveTransientResolver<?, ?>> implements ReactiveTransientResolverProvider {
        Resolvers(Instance<ReactiveTransientResolver<?, ?>> beans, String source) { super(beans, source); }
    }
}
