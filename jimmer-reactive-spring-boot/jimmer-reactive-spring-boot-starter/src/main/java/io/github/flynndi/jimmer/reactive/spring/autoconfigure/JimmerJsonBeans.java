package io.github.flynndi.jimmer.reactive.spring.autoconfigure;

import org.babyfish.jimmer.jackson.codec.JsonCodec;
import org.jspecify.annotations.Nullable;
import org.springframework.util.ClassUtils;

import com.fasterxml.jackson.databind.ObjectMapper;

import io.github.flynndi.jimmer.reactive.ReactiveJSqlClient;
import io.github.flynndi.jimmer.reactive.runtime.JacksonCodecs;
import tools.jackson.databind.json.JsonMapper;

final class JimmerJsonBeans {

    private JimmerJsonBeans() {
    }

    static void configure(SqlClientBeans beans, ReactiveJSqlClient.Builder builder) {
        var codec = codec(beans);
        if (codec != null)
            builder.setJsonCodec(codec);
    }

    static @Nullable JsonCodec<?> codec(SqlClientBeans beans) {
        JsonCodec<?> codec = beans.optional(JsonCodec.class);
        if (codec == null && ClassUtils.isPresent("tools.jackson.databind.json.JsonMapper", beans.classLoader())) {
            codec = JacksonCodecs.V3.from(beans.optional(JsonMapper.class));
        }
        if (codec == null && ClassUtils.isPresent("com.fasterxml.jackson.databind.ObjectMapper", beans.classLoader())) {
            codec = JacksonCodecs.V2.from(beans.optional(ObjectMapper.class));
        }
        return codec;
    }
}
