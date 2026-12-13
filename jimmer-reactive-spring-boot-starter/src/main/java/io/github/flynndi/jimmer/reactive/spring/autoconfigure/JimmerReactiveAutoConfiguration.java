package io.github.flynndi.jimmer.reactive.spring.autoconfigure;

import io.github.flynndi.jimmer.reactive.ReactiveExecutor;
import io.github.flynndi.jimmer.reactive.ReactiveJSqlClient;
import io.github.flynndi.jimmer.reactive.cache.ReactiveCacheFactory;
import io.github.flynndi.jimmer.reactive.cache.ReactiveTransactionCacheOperator;
import io.github.flynndi.jimmer.reactive.r2dbc.R2dbcReactiveConnection;
import io.github.flynndi.jimmer.reactive.r2dbc.R2dbcReactiveExecutor;
import io.github.flynndi.jimmer.reactive.runtime.ReactiveCustomizer;
import io.github.flynndi.jimmer.reactive.runtime.ReactiveExceptionTranslator;
import io.github.flynndi.jimmer.reactive.runtime.ReactiveInitializer;
import io.github.flynndi.jimmer.reactive.spring.ReactorJSqlClient;
import io.r2dbc.spi.ConnectionFactory;
import org.babyfish.jimmer.sql.DraftInterceptor;
import org.babyfish.jimmer.sql.DraftPreProcessor;
import org.babyfish.jimmer.sql.cache.CacheAbandonedCallback;
import org.babyfish.jimmer.sql.di.AopProxyProvider;
import org.babyfish.jimmer.sql.filter.Filter;
import org.babyfish.jimmer.sql.runtime.SqlFormatter;
import org.springframework.aop.support.AopUtils;
import org.springframework.beans.factory.config.ConfigurableListableBeanFactory;
import org.springframework.boot.autoconfigure.AutoConfiguration;
import org.springframework.boot.autoconfigure.condition.ConditionalOnBooleanProperty;
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean;
import org.springframework.boot.autoconfigure.condition.ConditionalOnSingleCandidate;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.boot.r2dbc.autoconfigure.R2dbcAutoConfiguration;
import org.springframework.context.annotation.Bean;
import org.springframework.util.ClassUtils;

@AutoConfiguration(after = R2dbcAutoConfiguration.class)
@ConditionalOnBooleanProperty(prefix = "jimmer.reactive", name = "enabled", matchIfMissing = true)
@ConditionalOnSingleCandidate(ConnectionFactory.class)
@EnableConfigurationProperties(JimmerReactiveProperties.class)
public final class JimmerReactiveAutoConfiguration {

    @Bean
    @ConditionalOnMissingBean
    ReactorJSqlClient reactorJSqlClient(
            ConnectionFactory factory, JimmerReactiveProperties properties, ConfigurableListableBeanFactory beanFactory
    ) {
        var beans = new SqlClientBeans(beanFactory);
        if (properties.language() == JimmerReactiveProperties.Language.KOTLIN &&
                !ClassUtils.isPresent("io.github.flynndi.jimmer.reactive.kt.ReactiveKSqlClient", beans.classLoader())) {
            throw new IllegalStateException("jimmer.reactive.language=kotlin requires io.github.flynndi:jimmer-reactive-sql-kotlin");
        }
        var builder = ReactiveJSqlClient.newBuilder();
        properties.configure(builder);
        JimmerMetadataBeans.configure(beans, builder, properties);
        JimmerProviderBeans.configure(beans, builder);
        configureExtensions(beans, builder);
        if (properties.transactionCache().enabled()) {
            builder.setTransactionCacheOperator(beans.optional(ReactiveTransactionCacheOperator.class));
        }

        // Keep both ordinary and cache-backed reads on Spring's selected factory after customization.
        builder.addCustomizers(b -> b.setConnectionManager(R2dbcReactiveConnection.manager(factory))
                .setSlaveConnectionManager(null));
        return ReactorJSqlClient.create(factory, builder.build());
    }

    private static void configureExtensions(SqlClientBeans beans, ReactiveJSqlClient.Builder builder) {
        var aop = beans.optional(AopProxyProvider.class);
        builder.setAopProxyProvider(aop != null ? aop : AopUtils::getTargetClass);
        beans.matching(Filter.class).forEach(builder::addFilters);
        beans.matching(DraftPreProcessor.class).forEach(builder::addDraftPreProcessor);
        beans.matching(DraftInterceptor.class).forEach(builder::addDraftInterceptor);
        beans.matching(ReactiveExceptionTranslator.class).forEach(builder::addExceptionTranslator);

        var executor = beans.optional(ReactiveExecutor.class);
        builder.setExecutor(executor == null ? R2dbcReactiveExecutor.INSTANCE :
                executor instanceof R2dbcReactiveExecutor ? executor : new R2dbcReactiveExecutor(executor));
        var formatter = beans.optional(SqlFormatter.class);
        if (formatter != null) builder.setSqlFormatter(formatter);

        var cache = beans.optional(ReactiveCacheFactory.class);
        if (cache != null) builder.setCacheFactory(cache);
        builder.addCacheAbandonedCallbacks(beans.matching(CacheAbandonedCallback.class));
        builder.addCustomizers(beans.matching(ReactiveCustomizer.class));
        builder.addInitializers(beans.matching(ReactiveInitializer.class));
    }
}
