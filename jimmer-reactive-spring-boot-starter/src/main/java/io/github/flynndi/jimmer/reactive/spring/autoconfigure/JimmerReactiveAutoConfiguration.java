package io.github.flynndi.jimmer.reactive.spring.autoconfigure;

import io.github.flynndi.jimmer.reactive.ReactiveJSqlClient;
import io.github.flynndi.jimmer.reactive.r2dbc.R2dbcPostgresDialect;
import io.github.flynndi.jimmer.reactive.r2dbc.R2dbcReactiveConnection;
import io.github.flynndi.jimmer.reactive.r2dbc.R2dbcReactiveExecutor;
import io.github.flynndi.jimmer.reactive.spring.ReactorJSqlClient;
import io.r2dbc.spi.ConnectionFactory;
import org.babyfish.jimmer.sql.runtime.EntityManager;
import org.jspecify.annotations.Nullable;
import org.springframework.boot.autoconfigure.AutoConfiguration;
import org.springframework.boot.autoconfigure.condition.ConditionalOnBooleanProperty;
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean;
import org.springframework.boot.autoconfigure.condition.ConditionalOnSingleCandidate;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.boot.r2dbc.autoconfigure.R2dbcAutoConfiguration;
import org.springframework.context.annotation.Bean;

@AutoConfiguration(after = R2dbcAutoConfiguration.class)
@ConditionalOnBooleanProperty(prefix = "jimmer.reactive", name = "enabled", matchIfMissing = true)
@ConditionalOnSingleCandidate(ConnectionFactory.class)
@EnableConfigurationProperties(JimmerReactiveProperties.class)
public final class JimmerReactiveAutoConfiguration {

    @Bean
    @ConditionalOnMissingBean
    ReactorJSqlClient reactorJSqlClient(
            ConnectionFactory factory, JimmerReactiveProperties properties, @Nullable EntityManager entities
    ) {
        var builder = ReactiveJSqlClient.newBuilder()
                .setDialect(new R2dbcPostgresDialect())
                .setConnectionManager(R2dbcReactiveConnection.manager(factory))
                .setExecutor(R2dbcReactiveExecutor.INSTANCE)
                .setMutationTransactionRequired(properties.mutationTransactionRequired());
        if (entities != null) {
            builder.setEntityManager(entities);
        }
        return ReactorJSqlClient.create(factory, builder.build());
    }
}
