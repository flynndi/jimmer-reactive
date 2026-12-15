package io.github.flynndi.jimmer.reactive.spring.jackson3;

import static org.junit.jupiter.api.Assertions.assertFalse;

import org.junit.jupiter.api.Test;
import org.springframework.util.ClassUtils;

import io.github.flynndi.jimmer.reactive.spring.SpringClientTestSupport;
import tools.jackson.databind.PropertyNamingStrategies;
import tools.jackson.databind.json.JsonMapper;

class Jackson3StartupTest {

    @Test
    void usesTheApplicationMapperWithoutJacksonTwo() throws Exception {
        assertFalse(ClassUtils.isPresent("com.fasterxml.jackson.databind.ObjectMapper", getClass().getClassLoader()));
        var mapper = JsonMapper.builder().propertyNamingStrategy(PropertyNamingStrategies.UPPER_SNAKE_CASE).build();
        SpringClientTestSupport.assertJsonMapping(JsonMapper.class, mapper, "NAME");
    }
}
