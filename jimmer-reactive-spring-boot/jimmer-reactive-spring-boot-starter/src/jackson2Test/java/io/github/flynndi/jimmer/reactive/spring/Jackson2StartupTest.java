package io.github.flynndi.jimmer.reactive.spring;

import static org.junit.jupiter.api.Assertions.assertFalse;

import org.junit.jupiter.api.Test;
import org.springframework.util.ClassUtils;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.PropertyNamingStrategies;

class Jackson2StartupTest {

    @Test
    void usesTheApplicationMapperWithoutJacksonThree() throws Exception {
        assertFalse(ClassUtils.isPresent("tools.jackson.databind.json.JsonMapper", getClass().getClassLoader()));
        var mapper = new ObjectMapper().setPropertyNamingStrategy(PropertyNamingStrategies.UPPER_CAMEL_CASE);
        SpringClientTestSupport.assertJsonMapping(ObjectMapper.class, mapper, "Name");
    }
}
