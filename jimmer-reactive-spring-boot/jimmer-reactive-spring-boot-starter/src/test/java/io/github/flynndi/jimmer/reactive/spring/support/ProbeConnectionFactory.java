package io.github.flynndi.jimmer.reactive.spring.support;

import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.babyfish.jimmer.sql.model.SysUser;
import org.springframework.context.annotation.AnnotationConfigApplicationContext;
import org.springframework.core.NestedExceptionUtils;

import io.github.flynndi.jimmer.reactive.ReactiveJSqlClient;
import io.github.flynndi.jimmer.reactive.spring.ReactorJSqlClient;
import io.r2dbc.spi.Connection;
import io.r2dbc.spi.ConnectionFactory;
import io.r2dbc.spi.ConnectionFactoryMetadata;
import reactor.core.publisher.Mono;
import reactor.test.StepVerifier;

public final class ProbeConnectionFactory implements ConnectionFactory {
    public final RuntimeException failure = new IllegalStateException("factory probe");

    private final String product;
    public int borrows;

    public ProbeConnectionFactory() {
        this("PostgreSQL");
    }

    public ProbeConnectionFactory(String product) {
        this.product = product;
    }

    @Override
    public Mono<Connection> create() {
        borrows++;
        return Mono.error(failure);
    }

    @Override
    public ConnectionFactoryMetadata getMetadata() {
        return () -> product;
    }

    public void assertSelected(AnnotationConfigApplicationContext context) {
        assertSame(this, context.getBean(ConnectionFactory.class));
        assertTrue(context.getBeansOfType(ReactiveJSqlClient.class).isEmpty());
        var query = context.getBean(ReactorJSqlClient.class).findById(SysUser.class, 1L);
        StepVerifier.create(query)
                .expectErrorSatisfies(error -> assertSame(failure, NestedExceptionUtils.getMostSpecificCause(error)))
                .verify();
    }
}
