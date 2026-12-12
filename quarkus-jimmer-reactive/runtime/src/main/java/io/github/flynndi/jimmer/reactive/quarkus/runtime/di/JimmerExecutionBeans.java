package io.github.flynndi.jimmer.reactive.quarkus.runtime.di;

import io.github.flynndi.jimmer.reactive.ReactiveExecutor;
import io.github.flynndi.jimmer.reactive.ReactiveJSqlClient;
import io.quarkus.arc.All;
import jakarta.annotation.Priority;
import jakarta.enterprise.util.TypeLiteral;
import jakarta.inject.Inject;
import org.babyfish.jimmer.jackson.codec.ImmutableModuleCustomization;
import org.babyfish.jimmer.jackson.codec.JsonCodec;
import org.babyfish.jimmer.jackson.v2.ImmutableModuleV2;
import org.babyfish.jimmer.jackson.v2.JsonCodecV2;
import org.babyfish.jimmer.jackson.v3.ImmutableModuleV3;
import org.babyfish.jimmer.jackson.v3.JsonCodecV3;
import org.babyfish.jimmer.sql.runtime.SqlFormatter;
import org.jspecify.annotations.Nullable;

import java.util.List;

public final class JimmerExecutionBeans {
    private static final TypeLiteral<JsonCodec<?>> CODEC = new TypeLiteral<>() {};

    @Inject @All List<Mapper> mappers;

    public void configure(SqlClientBeans beans, ReactiveJSqlClient.Builder builder) {
        // The client logs each statement before delegating to the executor.
        var executor = beans.optional(ReactiveExecutor.class);
        if (executor != null) builder.setExecutor(executor);
        var formatter = beans.optional(SqlFormatter.class);
        if (formatter != null) builder.setSqlFormatter(formatter);

        var codec = beans.optional(CODEC);
        for (var mapper : mappers) {
            if (codec != null) break;
            codec = mapper.codec(beans);
        }
        if (codec != null) builder.setJsonCodec(codec);
    }

    // Quarkus registers only adapters whose Jackson version is present at runtime.
    interface Mapper {
        @Nullable JsonCodec<?> codec(SqlClientBeans beans);
    }

    @Priority(3)
    public static final class Jackson3 implements Mapper {
        @Override
        public @Nullable JsonCodec<?> codec(SqlClientBeans beans) {
            var mapper = beans.optional(tools.jackson.databind.json.JsonMapper.class);
            if (mapper == null) return null;
            var codec = new JsonCodecV3(mapper);
            boolean registered = mapper.registeredModules().stream()
                    .anyMatch(m -> ImmutableModuleV3.MODULE_ID.equals(m.getRegistrationId()));
            return registered ? codec : codec.withCustomizations(new ImmutableModuleCustomization());
        }
    }

    @Priority(2)
    public static final class Jackson2 implements Mapper {
        @Override
        public @Nullable JsonCodec<?> codec(SqlClientBeans beans) {
            var mapper = beans.optional(com.fasterxml.jackson.databind.ObjectMapper.class);
            if (mapper == null) return null;
            var codec = new JsonCodecV2(mapper);
            return mapper.getRegisteredModuleIds().contains(ImmutableModuleV2.MODULE_ID)
                    ? codec : codec.withCustomizations(new ImmutableModuleCustomization());
        }
    }
}
