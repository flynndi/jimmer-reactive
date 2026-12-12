package io.github.flynndi.jimmer.reactive.quarkus.runtime;

import io.github.flynndi.jimmer.reactive.ReactiveJSqlClient;
import io.github.flynndi.jimmer.reactive.quarkus.cache.ReactiveCacheFlusher;
import io.github.flynndi.jimmer.reactive.quarkus.runtime.di.JimmerProviderBeans;
import io.github.flynndi.jimmer.reactive.vertx.VertxPostgresDialect;
import io.github.flynndi.jimmer.reactive.vertx.VertxReactiveConnection;
import io.quarkus.arc.ActiveResult;
import io.quarkus.arc.BeanCreator;
import io.quarkus.arc.InjectableInstance;
import io.quarkus.arc.SyntheticCreationalContext;
import io.quarkus.reactive.datasource.runtime.ReactiveDataSourceUtil;
import io.quarkus.runtime.configuration.ConfigurationException;
import io.smallrye.config.Config;
import io.vertx.sqlclient.Pool;
import jakarta.enterprise.util.TypeLiteral;
import java.util.Set;
import org.babyfish.jimmer.sql.dialect.Dialect;
import org.babyfish.jimmer.sql.dialect.PostgresDialect;
import org.babyfish.jimmer.sql.meta.DefaultDatabaseSchemaStrategy;
import org.babyfish.jimmer.sql.runtime.SqlFormatter;

public final class ReactiveSqlClientCreator implements BeanCreator<ReactiveJSqlClient> {
    public static final String DATA_SOURCE_NAME = "dataSourceName";
    private static final TypeLiteral<InjectableInstance<Pool>> POOL_INSTANCE = new TypeLiteral<>() {};

    private static final TypeLiteral<InjectableInstance<ReactiveCacheFlusher>> FLUSHER = new TypeLiteral<>() {};

    public static ActiveResult checkActive(String name) {
        var config = Config.get().getConfigMapping(JimmerReactiveConfig.class).dataSources().get(name);
        if (!config.active()) {
            return ActiveResult.inactive("Jimmer was deactivated by setting '" +
                    JimmerConfigValidator.property(name, "active") + "' to false.");
        }
        return ReactiveDataSourceUtil.dataSourceInstance(name).getHandle().getBean().checkActive();
    }

    @Override
    public ReactiveJSqlClient create(SyntheticCreationalContext<ReactiveJSqlClient> context) {
        var name = (String) context.getParams().get(DATA_SOURCE_NAME);
        var config = context.getInjectedReference(JimmerReactiveConfig.class).dataSources().get(name);
        JimmerConfigValidator.validate(name, config);
        var pool = pool(context, name);
        var builder = ReactiveJSqlClient.newBuilder().setDialect(dialect(name, config))
                .setConnectionManager(VertxReactiveConnection.manager(new JimmerTransactionalPool(pool, name)));
        configure(builder, config);
        context.getInjectedReference(JimmerProviderBeans.class).configure(name, builder);
        if (config.transactionCache().enabled()) {
            var flusher = context.getInjectedReference(FLUSHER, ReactiveDataSourceUtil.qualifier(name)).get();
            builder.setTransactionCacheOperator(flusher.operator());
        }
        return builder.build();
    }

    public static Pool pool(SyntheticCreationalContext<?> context, String name) {
        return context.getInjectedReference(POOL_INSTANCE, ReactiveDataSourceUtil.qualifier(name)).get();
    }

    static void configure(ReactiveJSqlClient.Builder builder, JimmerDataSourceRuntimeConfig config) {
        builder.setDefaultReferenceFetchType(config.defaultReferenceFetchType())
                .setDefaultEnumStrategy(config.defaultEnumStrategy())
                .setForeignKeyEnabledByDefault(config.isForeignKeyEnabledByDefault())
                .setReverseSortOptimizationEnabled(config.reverseSortOptimizationEnabled())
                .setDefaultDissociateActionCheckable(config.defaultDissociationActionCheckable())
                .setIdOnlyTargetCheckingLevel(config.idOnlyTargetCheckingLevel())
                .setTargetTransferable(config.targetTransferable())
                .setDissociationLogicalDeleteEnabled(config.dissociationLogicalDeleteEnabled())
                .setMaxCommandJoinCount(config.maxCommandJoinCount())
                .setSqlLoggingEnabled(config.showSql())
                .setInListPaddingEnabled(config.inListPaddingEnabled())
                .setExpandedInListPaddingEnabled(config.expandedInListPaddingEnabled())
                .setMutationTransactionRequired(config.mutationTransactionRequired())
                .setConstraintViolationTranslatable(config.constraintViolationTranslatable());
        config.maxJoinFetchDepth().ifPresent(builder::setMaxJoinFetchDepth);
        config.defaultBatchSize().ifPresent(builder::setDefaultBatchSize);
        config.defaultListBatchSize().ifPresent(builder::setDefaultListBatchSize);
        config.offsetOptimizingThreshold().ifPresent(builder::setOffsetOptimizingThreshold);
        config.defaultSchema().ifPresent(schema -> builder.setDatabaseSchemaStrategy(new DefaultDatabaseSchemaStrategy(schema)));
        config.executorContextPrefixes().ifPresent(builder::setExecutorContextPrefixes);
        if (config.prettySql()) {
            builder.setSqlFormatter(config.inlineSqlVariables() ? SqlFormatter.INLINE_PRETTY : SqlFormatter.PRETTY);
        }
    }

    private static Dialect dialect(String name, JimmerDataSourceRuntimeConfig config) {
        var configured = config.dialect();
        if (configured.isEmpty() || PostgresDialect.class.getName().equals(configured.get())) {
            return new VertxPostgresDialect();
        }
        try {
            return Class.forName(configured.get(), false, Thread.currentThread().getContextClassLoader())
                    .asSubclass(Dialect.class).getConstructor().newInstance();
        } catch (ReflectiveOperationException | ClassCastException | LinkageError ex) {
            var key = JimmerConfigValidator.property(name, "dialect");
            throw new ConfigurationException(key + " cannot instantiate " + configured.get(), ex, Set.of(key));
        }
    }
}
