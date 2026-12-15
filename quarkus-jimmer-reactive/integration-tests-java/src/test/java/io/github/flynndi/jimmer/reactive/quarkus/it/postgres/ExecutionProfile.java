package io.github.flynndi.jimmer.reactive.quarkus.it.postgres;

import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;

import jakarta.enterprise.inject.Produces;
import jakarta.inject.Singleton;

import org.babyfish.jimmer.jackson.codec.JsonCodec;
import org.babyfish.jimmer.jackson.v3.JsonCodecV3;
import org.babyfish.jimmer.sql.dialect.PostgresDialect;
import org.babyfish.jimmer.sql.runtime.SqlFormatter;

import com.fasterxml.jackson.databind.ObjectMapper;

import io.github.flynndi.jimmer.reactive.ReactiveConnection;
import io.github.flynndi.jimmer.reactive.ReactiveExecutor;
import io.quarkus.reactive.datasource.ReactiveDataSource;
import io.quarkus.test.junit.QuarkusTestProfile;
import tools.jackson.databind.JavaType;
import tools.jackson.databind.PropertyNamingStrategies;
import tools.jackson.databind.json.JsonMapper;

public class ExecutionProfile implements QuarkusTestProfile {
    @Override
    public Map<String, String> getConfigOverrides() {
        return Map.of(
                "quarkus.datasource.\"inventory\".db-kind", "postgresql",
                "quarkus.datasource.\"inventory\".reactive.max-size", "1",
                "quarkus.jimmer-reactive.\"inventory\".show-sql", "true",
                "quarkus.jimmer-reactive.\"inventory\".pretty-sql", "true",
                "quarkus.datasource.\"custom\".db-kind", "postgresql",
                "quarkus.datasource.\"custom\".reactive.url", "${quarkus.datasource.reactive.url}",
                "quarkus.datasource.\"custom\".username", "${quarkus.datasource.username:}",
                "quarkus.datasource.\"custom\".password", "${quarkus.datasource.password:}",
                "quarkus.datasource.\"custom\".reactive.max-size", "1",
                "quarkus.jimmer-reactive.\"custom\".dialect", PostgresDialect.class.getName());
    }

    static final class Calls {
        final List<ReactiveConnection> connections = new CopyOnWriteArrayList<>();
    }

    @Produces
    @Singleton
    Calls calls() {
        return new Calls();
    }

    @Produces
    @ReactiveDataSource("inventory")
    ReactiveExecutor executor(Calls calls) {
        return (connection, sql, args) -> {
            calls.connections.add(connection);
            return ReactiveExecutor.DEFAULT.select(connection, sql, args);
        };
    }

    @Produces
    @ReactiveDataSource("inventory")
    SqlFormatter formatter() {
        return SqlFormatter.SIMPLE;
    }

    @Produces
    @Singleton
    ObjectMapper mapper2() {
        return new ObjectMapper().setPropertyNamingStrategy(
                com.fasterxml.jackson.databind.PropertyNamingStrategies.SNAKE_CASE);
    }

    @Produces
    @Singleton
    @ReactiveDataSource("inventory")
    JsonMapper mapper3() {
        return JsonMapper.builder().propertyNamingStrategy(PropertyNamingStrategies.KEBAB_CASE).build();
    }

    @Produces
    @ReactiveDataSource("custom")
    JsonCodec<JavaType> codec() {
        var mapper = JsonMapper.builder().propertyNamingStrategy(PropertyNamingStrategies.UPPER_CAMEL_CASE).build();
        return new JsonCodecV3(mapper);
    }

    @Produces
    @ReactiveDataSource("custom")
    JsonMapper unused() {
        throw new AssertionError("An explicit JsonCodec should bypass mapper discovery");
    }
}
