package io.github.flynndi.jimmer.reactive.quarkus.runtime.di;

import java.util.List;

import jakarta.annotation.Priority;
import jakarta.enterprise.util.TypeLiteral;
import jakarta.inject.Inject;

import org.babyfish.jimmer.jackson.codec.JsonCodec;
import org.babyfish.jimmer.sql.runtime.SqlFormatter;
import org.jspecify.annotations.Nullable;

import io.github.flynndi.jimmer.reactive.ReactiveExecutor;
import io.github.flynndi.jimmer.reactive.ReactiveJSqlClient;
import io.github.flynndi.jimmer.reactive.runtime.JacksonCodecs;
import io.quarkus.arc.All;

public final class JimmerExecutionBeans {
    private static final TypeLiteral<JsonCodec<?>> CODEC = new TypeLiteral<>() {
    };

    @Inject
    @All
    List<Mapper> mappers;

    public void configure(SqlClientBeans beans, ReactiveJSqlClient.Builder builder) {
        // The client logs each statement before delegating to the executor.
        var executor = beans.optional(ReactiveExecutor.class);
        if (executor != null)
            builder.setExecutor(executor);
        var formatter = beans.optional(SqlFormatter.class);
        if (formatter != null)
            builder.setSqlFormatter(formatter);

        var codec = beans.optional(CODEC);
        for (var mapper : mappers) {
            if (codec != null)
                break;
            codec = mapper.codec(beans);
        }
        if (codec != null)
            builder.setJsonCodec(codec);
    }

    // Quarkus registers only adapters whose Jackson version is present at runtime.
    interface Mapper {
        @Nullable
        JsonCodec<?> codec(SqlClientBeans beans);
    }

    @Priority(3)
    public static final class Jackson3 implements Mapper {
        @Override
        public @Nullable JsonCodec<?> codec(SqlClientBeans beans) {
            return JacksonCodecs.V3.from(beans.optional(tools.jackson.databind.json.JsonMapper.class));
        }
    }

    @Priority(2)
    public static final class Jackson2 implements Mapper {
        @Override
        public @Nullable JsonCodec<?> codec(SqlClientBeans beans) {
            return JacksonCodecs.V2.from(beans.optional(com.fasterxml.jackson.databind.ObjectMapper.class));
        }
    }
}
