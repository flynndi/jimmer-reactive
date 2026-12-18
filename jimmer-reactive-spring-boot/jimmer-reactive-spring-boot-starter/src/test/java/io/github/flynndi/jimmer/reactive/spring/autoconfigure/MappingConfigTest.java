package io.github.flynndi.jimmer.reactive.spring.autoconfigure;

import static io.github.flynndi.jimmer.reactive.spring.support.SpringClientTestSupport.application;
import static io.github.flynndi.jimmer.reactive.spring.support.SpringClientTestSupport.runtime;
import static org.junit.jupiter.api.Assertions.*;

import java.time.ZoneId;

import org.babyfish.jimmer.sql.dialect.Dialect;
import org.babyfish.jimmer.sql.dialect.PostgresDialect;
import org.babyfish.jimmer.sql.meta.DatabaseNamingStrategy;
import org.babyfish.jimmer.sql.meta.DatabaseSchemaStrategy;
import org.babyfish.jimmer.sql.meta.DefaultDatabaseSchemaStrategy;
import org.babyfish.jimmer.sql.runtime.DefaultDatabaseNamingStrategy;
import org.junit.jupiter.api.Test;
import org.springframework.beans.BeansException;
import org.springframework.beans.factory.NoUniqueBeanDefinitionException;
import org.springframework.core.NestedExceptionUtils;

import io.github.flynndi.jimmer.reactive.r2dbc.R2dbcPostgresDialect;
import io.github.flynndi.jimmer.reactive.spring.model.ld.LifecycleItem;
import io.github.flynndi.jimmer.reactive.spring.model.ld.LifecycleItemProps;

class MappingConfigTest {

    public static class CustomDialect extends R2dbcPostgresDialect {
    }

    @Test
    void explicitDialectWinsAndPostgresClassUsesTheDriverAdapter() {
        try (var ctx = application(c -> {
        })) {
            assertEquals(R2dbcPostgresDialect.class, runtime(ctx).getDialect().getClass());
        }
        try (var ctx = application(c -> c.registerBean(Dialect.class, PostgresDialect::new),
                "dialect", CustomDialect.class.getName())) {
            assertInstanceOf(CustomDialect.class, runtime(ctx).getDialect());
        }
        try (var ctx = application(c -> {
            c.registerBean("first", Dialect.class, CustomDialect::new);
            c.registerBean("second", Dialect.class, PostgresDialect::new);
        }, "dialect", PostgresDialect.class.getName())) {
            assertEquals(R2dbcPostgresDialect.class, runtime(ctx).getDialect().getClass());
        }
        var ex = assertThrows(BeansException.class, () -> application(c -> {
        }, "dialect", "java.lang.String"));
        assertTrue(ex.getMessage().contains("jimmer.reactive.dialect"), ex::getMessage);
    }

    @Test
    void honorsPrimaryAndRejectsAmbiguousBeans() {
        var selected = new PostgresDialect();
        try (var ctx = application(c -> {
            c.registerBean("first", Dialect.class, CustomDialect::new);
            c.registerBean("second", Dialect.class, () -> selected, bd -> bd.setPrimary(true));
        })) {
            assertSame(selected, runtime(ctx).getDialect());
        }
        var ex = assertThrows(BeansException.class, () -> application(c -> {
            c.registerBean("first", Dialect.class, CustomDialect::new);
            c.registerBean("second", Dialect.class, PostgresDialect::new);
        }));
        assertInstanceOf(NoUniqueBeanDefinitionException.class, NestedExceptionUtils.getMostSpecificCause(ex));
    }

    @Test
    void appliesSchemaTimeZoneAndEnumStrategyAndPreservesMetadataBeans() throws Exception {
        try (var ctx = application(c -> {
        }, "default-schema", "catalog", "default-enum-strategy", "ordinal",
                "zone-id", "Europe/Paris")) {
            var client = runtime(ctx);
            assertEquals("catalog", client.getMetadataStrategy().getSchemaStrategy().systemTableSchema());
            assertEquals(ZoneId.of("Europe/Paris"), client.getZoneId());
            var provider = client.<LifecycleItem.Status, Object> getScalarProvider(LifecycleItemProps.STATUS.unwrap());
            assertEquals(1, provider.toSql(LifecycleItem.Status.RUNNING));
        }
        var strategy = new DefaultDatabaseSchemaStrategy("custom");
        var naming = DefaultDatabaseNamingStrategy.LOWER_CASE;
        try (var ctx = application(c -> {
            c.registerBean(DatabaseNamingStrategy.class, () -> naming);
            c.registerBean(DatabaseSchemaStrategy.class, () -> strategy);
            c.registerBean(ZoneId.class, () -> ZoneId.of("UTC"));
        }, "default-schema", "ignored", "zone-id", "Europe/Paris")) {
            var client = runtime(ctx);
            assertSame(strategy, client.getMetadataStrategy().getSchemaStrategy());
            assertSame(naming, client.getMetadataStrategy().getNamingStrategy());
            assertEquals(ZoneId.of("UTC"), client.getZoneId());
        }
    }
}
