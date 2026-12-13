package org.babyfish.jimmer.support;

import static org.babyfish.jimmer.jackson.codec.JsonCodec.jsonCodec;

import org.babyfish.jimmer.jackson.codec.JsonReader;
import org.junit.jupiter.api.Assertions;

public class JsonAssertions {
    private static final JsonReader<?> READER = jsonCodec().treeReader();

    public static void assertJsonEquals(String expected, String actual) {
        try {
            Assertions.assertEquals(READER.read(expected), READER.read(actual));
        } catch (Exception e) {
            throw new IllegalArgumentException("Input strings are not json", e);
        }
    }
}
