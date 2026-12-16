package io.github.flynndi.jimmer.reactive.spring.autoconfigure;

import org.babyfish.jimmer.jackson.v2.ImmutableModuleV2;
import org.babyfish.jimmer.jackson.v3.ImmutableModuleV3;
import org.babyfish.jimmer.sql.DraftInterceptor;
import org.babyfish.jimmer.sql.DraftPreProcessor;
import org.babyfish.jimmer.sql.cache.CacheAbandonedCallback;
import org.babyfish.jimmer.sql.di.AopProxyProvider;
import org.babyfish.jimmer.sql.filter.Filter;
import org.babyfish.jimmer.sql.kt.filter.KFilter;
import org.babyfish.jimmer.sql.runtime.DatabaseValidationMode;
import org.babyfish.jimmer.sql.runtime.SqlFormatter;
import org.slf4j.LoggerFactory;
import org.springframework.aop.support.AopUtils;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.beans.factory.config.ConfigurableListableBeanFactory;
import org.springframework.boot.autoconfigure.AutoConfiguration;
import org.springframework.boot.autoconfigure.condition.ConditionalOnBooleanProperty;
import org.springframework.boot.autoconfigure.condition.ConditionalOnClass;
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean;
import org.springframework.boot.autoconfigure.condition.ConditionalOnSingleCandidate;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.boot.context.properties.bind.Binder;
import org.springframework.boot.r2dbc.autoconfigure.R2dbcAutoConfiguration;
import org.springframework.boot.sql.init.dependency.DependsOnDatabaseInitialization;
import org.springframework.context.ConfigurableApplicationContext;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Condition;
import org.springframework.context.annotation.ConditionContext;
import org.springframework.context.annotation.Conditional;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.ImportRuntimeHints;
import org.springframework.core.type.AnnotatedTypeMetadata;
import org.springframework.r2dbc.connection.R2dbcTransactionManager;
import org.springframework.util.ClassUtils;

import io.github.flynndi.jimmer.reactive.ReactiveExecutor;
import io.github.flynndi.jimmer.reactive.ReactiveJSqlClient;
import io.github.flynndi.jimmer.reactive.cache.ReactiveCacheFactory;
import io.github.flynndi.jimmer.reactive.cache.ReactiveCacheInvalidator;
import io.github.flynndi.jimmer.reactive.cache.ReactiveCaches;
import io.github.flynndi.jimmer.reactive.cache.ReactiveTransactionCacheOperator;
import io.github.flynndi.jimmer.reactive.cache.TransactionCacheTargets;
import io.github.flynndi.jimmer.reactive.kt.runtime.KotlinFilters;
import io.github.flynndi.jimmer.reactive.r2dbc.R2dbcDriver;
import io.github.flynndi.jimmer.reactive.r2dbc.R2dbcReactiveConnection;
import io.github.flynndi.jimmer.reactive.r2dbc.R2dbcReactiveExecutor;
import io.github.flynndi.jimmer.reactive.runtime.ReactiveCustomizer;
import io.github.flynndi.jimmer.reactive.runtime.ReactiveDatabaseValidator;
import io.github.flynndi.jimmer.reactive.runtime.ReactiveExceptionTranslator;
import io.github.flynndi.jimmer.reactive.runtime.ReactiveInitializer;
import io.github.flynndi.jimmer.reactive.spring.ReactorJSqlClient;
import io.github.flynndi.jimmer.reactive.spring.ReactorKCustomizer;
import io.github.flynndi.jimmer.reactive.spring.ReactorKInitializer;
import io.github.flynndi.jimmer.reactive.spring.ReactorKSqlClient;
import io.github.flynndi.jimmer.reactive.spring.cache.ReactorCacheFlusher;
import io.r2dbc.spi.ConnectionFactory;
import reactor.core.publisher.Mono;

@AutoConfiguration(after = R2dbcAutoConfiguration.class)
@ConditionalOnBooleanProperty(prefix = "jimmer.reactive", name = "enabled", matchIfMissing = true)
@ConditionalOnSingleCandidate(ConnectionFactory.class)
@EnableConfigurationProperties(JimmerReactiveProperties.class)
@ImportRuntimeHints(JimmerRuntimeHints.class)
public final class JimmerReactiveAutoConfiguration {

    static final String KOTLIN_CLIENT = "io.github.flynndi.jimmer.reactive.kt.ReactiveKSqlClient";

    @Bean
    @ConditionalOnMissingBean
    @DependsOnDatabaseInitialization
    ReactorJSqlClient reactorJSqlClient(
            ConnectionFactory factory, JimmerReactiveProperties properties, ConfigurableApplicationContext context) {
        var beans = new SqlClientBeans(context.getBeanFactory());
        if (properties.language() == JimmerReactiveProperties.Language.KOTLIN &&
                !ClassUtils.isPresent(KOTLIN_CLIENT, beans.classLoader())) {
            throw new IllegalStateException(
                    "jimmer.reactive.language=kotlin requires io.github.flynndi:jimmer-reactive-sql-kotlin");
        }
        var builder = ReactiveJSqlClient.newBuilder();
        properties.configure(builder);
        var driver = R2dbcDriver.from(factory);
        JimmerMetadataBeans.configure(beans, builder, properties, driver);
        JimmerProviderBeans.configure(beans, builder);
        configureExtensions(beans, builder, properties.language());
        var operator = properties.transactionCache().enabled() ? beans.optional(ReactiveTransactionCacheOperator.class) : null;

        // Keep both ordinary and cache-backed reads on Spring's selected factory after customization.
        var connections = R2dbcReactiveConnection.manager(factory, driver);
        builder.addCustomizers(b -> {
            b.setConnectionManager(connections).setSlaveConnectionManager(null);
            if (operator != null)
                b.setTransactionCacheOperator(operator);
        });
        ReactiveJSqlClient client;
        try {
            client = builder.build();
        } catch (ReactiveTransactionCacheOperator.DialectMismatchException ex) {
            throw new IllegalStateException("jimmer.reactive.transaction-cache.enabled: " + ex.getMessage(), ex);
        }
        var mode = properties.databaseValidationMode();
        if (mode != DatabaseValidationMode.NONE) {
            // Wait on the startup thread, including lease release, before the cache log can be created.
            try {
                Mono.fromCompletionStage(connections.execute(c -> ReactiveDatabaseValidator.validate(client, c))).block();
            } catch (RuntimeException ex) {
                if (mode == DatabaseValidationMode.ERROR)
                    throw ex;
                LoggerFactory.getLogger(JimmerReactiveAutoConfiguration.class).warn("Jimmer database validation failed: {}",
                        ex.toString());
            }
        }
        SpringEventDispatcher.register(context, client);
        return ReactorJSqlClient.create(factory, client);
    }

    private static void configureExtensions(
            SqlClientBeans beans, ReactiveJSqlClient.Builder builder, JimmerReactiveProperties.Language language) {
        var aop = beans.optional(AopProxyProvider.class);
        if (aop == null)
            aop = AopUtils::getTargetClass;
        builder.setAopProxyProvider(aop);
        beans.matching(DraftPreProcessor.class).forEach(builder::addDraftPreProcessor);
        beans.matching(DraftInterceptor.class).forEach(builder::addDraftInterceptor);
        beans.matching(ReactiveExceptionTranslator.class).forEach(builder::addExceptionTranslator);

        var executor = beans.optional(ReactiveExecutor.class);
        builder.setExecutor(executor == null ? R2dbcReactiveExecutor.INSTANCE
                : executor instanceof R2dbcReactiveExecutor ? executor : new R2dbcReactiveExecutor(executor));
        var formatter = beans.optional(SqlFormatter.class);
        if (formatter != null)
            builder.setSqlFormatter(formatter);

        var cache = beans.optional(ReactiveCacheFactory.class);
        if (cache != null)
            builder.setCacheFactory(cache);
        builder.addCacheAbandonedCallbacks(beans.matching(CacheAbandonedCallback.class));
        if (language == JimmerReactiveProperties.Language.KOTLIN) {
            KotlinConfiguration.configure(beans, builder, aop);
        } else {
            beans.matching(Filter.class).forEach(builder::addFilters);
            builder.addCustomizers(beans.matching(ReactiveCustomizer.class));
            builder.addInitializers(beans.matching(ReactiveInitializer.class));
        }
    }

    // Boot collects module beans when building its HTTP mappers. Keep both Jackson versions optional.
    @Configuration(proxyBeanMethods = false)
    @ConditionalOnClass(name = "tools.jackson.databind.json.JsonMapper")
    static class Jackson3Configuration {
        @Bean
        @ConditionalOnMissingBean
        ImmutableModuleV3 immutableModuleV3() {
            return new ImmutableModuleV3();
        }
    }

    @Configuration(proxyBeanMethods = false)
    @ConditionalOnClass(name = "com.fasterxml.jackson.databind.ObjectMapper")
    static class Jackson2Configuration {
        @Bean
        @ConditionalOnMissingBean
        ImmutableModuleV2 immutableModuleV2() {
            return new ImmutableModuleV2();
        }
    }

    @Configuration(proxyBeanMethods = false)
    @ConditionalOnBooleanProperty(prefix = "jimmer.reactive.transaction-cache", name = "enabled")
    @ConditionalOnMissingBean({ ReactiveTransactionCacheOperator.class, ReactorJSqlClient.class })
    static class TransactionCacheConfiguration {

        private final TransactionCacheTargets targets;

        TransactionCacheConfiguration(
                ObjectProvider<ReactorJSqlClient> clients, ObjectProvider<ReactiveCacheInvalidator> invalidators) {
            var sink = invalidators.getIfAvailable();
            targets = new TransactionCacheTargets(() -> clients.getObject().getCaches(), sink == null ? null : () -> sink);
        }

        @Bean
        ReactiveTransactionCacheOperator transactionCacheOperator(
                JimmerReactiveProperties properties, ConfigurableListableBeanFactory factory, ConnectionFactory connections) {
            return new ReactiveTransactionCacheOperator(R2dbcDriver.from(connections).product(),
                    ReactiveCaches.DEFAULT_DATA_SOURCE, properties.defaultSchema(),
                    properties.transactionCache().batchSize(), targets, JimmerJsonBeans.codec(new SqlClientBeans(factory)));
        }

        @Bean
        ReactorCacheFlusher reactorCacheFlusher(
                ReactorJSqlClient client, ReactiveTransactionCacheOperator operator,
                ConnectionFactory factory, R2dbcTransactionManager manager, JimmerReactiveProperties properties) {
            if (targets.isEmpty()) {
                throw new IllegalStateException("Transaction cache requires a ReactiveCacheFactory supplying caches " +
                        "or a ReactiveCacheInvalidator");
            }
            if (manager.getConnectionFactory() != factory) {
                throw new IllegalStateException("Transaction cache requires the client's R2dbcTransactionManager");
            }
            return new ReactorCacheFlusher(manager, operator, properties.transactionCache().flushInterval());
        }
    }

    // Match the enum binding used by JimmerReactiveProperties, including case and whitespace.
    static class KotlinLanguage implements Condition {
        @Override
        public boolean matches(ConditionContext context, AnnotatedTypeMetadata metadata) {
            return Binder.get(context.getEnvironment())
                    .bind("jimmer.reactive.language", JimmerReactiveProperties.Language.class)
                    .orElse(JimmerReactiveProperties.Language.JAVA) == JimmerReactiveProperties.Language.KOTLIN;
        }
    }

    @Configuration(proxyBeanMethods = false)
    @ConditionalOnClass(name = KOTLIN_CLIENT)
    @Conditional(KotlinLanguage.class)
    static class KotlinConfiguration {

        static void configure(SqlClientBeans beans, ReactiveJSqlClient.Builder builder, AopProxyProvider aop) {
            beans.matching(KFilter.class).forEach(filter -> builder.addFilters(KotlinFilters.toJavaFilter(filter, aop)));
            beans.matching(ReactorKCustomizer.class).forEach(customizer -> builder.addCustomizers(customizer::customize));
        }

        @Bean
        @ConditionalOnMissingBean
        ReactorKSqlClient reactorKSqlClient(ReactorJSqlClient client, ConfigurableListableBeanFactory factory) {
            var kotlin = new ReactorKSqlClient(client);
            new SqlClientBeans(factory).matching(ReactorKInitializer.class).forEach(it -> it.initialize(kotlin));
            return kotlin;
        }
    }
}
