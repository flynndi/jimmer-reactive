package io.github.flynndi.jimmer.reactive.runtime;

import org.babyfish.jimmer.jackson.codec.ImmutableModuleCustomization;
import org.babyfish.jimmer.jackson.codec.JsonCodec;
import org.babyfish.jimmer.jackson.v2.ImmutableModuleV2;
import org.babyfish.jimmer.jackson.v2.JsonCodecV2;
import org.babyfish.jimmer.jackson.v3.ImmutableModuleV3;
import org.babyfish.jimmer.jackson.v3.JsonCodecV3;
import org.jspecify.annotations.Nullable;

import com.fasterxml.jackson.databind.ObjectMapper;

import tools.jackson.databind.json.JsonMapper;

/** Keep optional Jackson versions isolated and leave application-owned mappers untouched. */
public final class JacksonCodecs {

    private JacksonCodecs() {
    }

    public static final class V3 {
        private V3() {
        }

        public static @Nullable JsonCodec<?> from(@Nullable JsonMapper mapper) {
            if (mapper == null)
                return null;
            var codec = new JsonCodecV3(mapper);
            boolean registered = mapper.registeredModules().stream()
                    .anyMatch(m -> ImmutableModuleV3.MODULE_ID.equals(m.getRegistrationId()));
            return registered ? codec : codec.withCustomizations(new ImmutableModuleCustomization());
        }
    }

    public static final class V2 {
        private V2() {
        }

        public static @Nullable JsonCodec<?> from(@Nullable ObjectMapper mapper) {
            if (mapper == null)
                return null;
            var codec = new JsonCodecV2(mapper);
            return mapper.getRegisteredModuleIds().contains(ImmutableModuleV2.MODULE_ID)
                    ? codec
                    : codec.withCustomizations(new ImmutableModuleCustomization());
        }
    }
}
