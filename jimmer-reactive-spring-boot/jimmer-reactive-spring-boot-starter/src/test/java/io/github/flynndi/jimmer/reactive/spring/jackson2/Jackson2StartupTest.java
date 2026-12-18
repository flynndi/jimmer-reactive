package io.github.flynndi.jimmer.reactive.spring.jackson2;

import static org.junit.jupiter.api.Assertions.assertFalse;

import org.babyfish.jimmer.jackson.v2.ImmutableModuleV2;
import org.junit.jupiter.api.Test;
import org.springframework.util.ClassUtils;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.PropertyNamingStrategies;

import io.github.flynndi.jimmer.reactive.spring.support.SpringClientTestSupport;

class Jackson2StartupTest {

    @Test
    void providesTheImmutableModuleUnlessTheApplicationSuppliesOne() {
        SpringClientTestSupport.assertJsonModule(ImmutableModuleV2.class, new ImmutableModuleV2());
    }

    @Test
    void usesTheApplicationMapperWithoutJacksonThree() throws Exception {
        assertFalse(ClassUtils.isPresent("tools.jackson.databind.json.JsonMapper", getClass().getClassLoader()));
        var mapper = new ObjectMapper().setPropertyNamingStrategy(PropertyNamingStrategies.UPPER_CAMEL_CASE);
        SpringClientTestSupport.assertJsonMapping(ObjectMapper.class, mapper, "Name");
    }
}
