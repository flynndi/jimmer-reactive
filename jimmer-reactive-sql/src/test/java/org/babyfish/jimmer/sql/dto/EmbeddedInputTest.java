// Jimmer Reactive: Exercise shared model and metadata behavior independently of JDBC.
package org.babyfish.jimmer.sql.dto;

import static org.babyfish.jimmer.jackson.codec.JsonCodec.jsonCodec;
import static org.junit.jupiter.api.Assertions.*;

import java.util.stream.Stream;

import org.babyfish.jimmer.ImmutableObjects;
import org.babyfish.jimmer.Input;
import org.babyfish.jimmer.sql.model.embedded.ContactInfo;
import org.babyfish.jimmer.sql.model.embedded.ContactRecord;
import org.babyfish.jimmer.sql.model.embedded.dto.*;
import org.babyfish.jimmer.sql.model.embedded.dto.shared.ContactInfoInput;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

public class EmbeddedInputTest {

    static Stream<Arguments> inputs() {
        return Stream.of(
                cases(ContactRecordInput.class, false, true),
                cases(DynamicContactRecordInput.class, false, true),
                cases(FuzzyContactRecordInput.class, false, true),
                cases(ExplicitContactRecordInput.class, true, true),
                cases(DynamicExplicitContactRecordInput.class, false, true),
                cases(FuzzyExplicitContactRecordInput.class, false, false),
                cases(ReusableContactRecordInput.class, true, true),
                cases(DynamicReusableContactRecordInput.class, true, true)).flatMap(it -> it);
    }

    private static Stream<Arguments> cases(Class<? extends Input<ContactRecord>> type, boolean missingLoaded,
            boolean nullLoaded) {
        return Stream.of(
                Arguments.of(type, "", missingLoaded, null),
                Arguments.of(type, ",\"email\":null", nullLoaded, null),
                Arguments.of(type, ",\"email\":\"new@example.com\"", true, "new@example.com"));
    }

    @ParameterizedTest
    @MethodSource("inputs")
    public void testNullableFieldLoadedState(
            Class<? extends Input<ContactRecord>> inputType,
            String emailJson,
            boolean emailLoaded,
            String email) throws Exception {
        ContactRecord entity = jsonCodec().readerFor(inputType)
                .read("{\"id\":1,\"contact\":{\"name\":\"Bob\"" + emailJson + "}}")
                .toEntity();
        assertEquals(emailLoaded, ImmutableObjects.isLoaded(entity.contact(), "email"));
        if (emailLoaded) {
            assertEquals(email, entity.contact().email());
        }
    }

    @Test
    public void testGeneratedPropertyTypes() throws Exception {
        assertEquals(ContactInfo.class, ContactRecordInput.class.getMethod("getContact").getReturnType());
        assertEquals(ExplicitContactRecordInput.TargetOf_contact.class,
                ExplicitContactRecordInput.class.getMethod("getContact").getReturnType());
        assertEquals(ContactInfoInput.class, ReusableContactRecordInput.class.getMethod("getContact").getReturnType());
        assertEquals(ContactInfoInput.class, DynamicReusableContactRecordInput.class.getMethod("getContact").getReturnType());
    }

    @Test
    public void testFixedNestedInputRequiresNullableField() {
        RuntimeException ex = assertThrows(RuntimeException.class,
                () -> jsonCodec().readerFor(FixedExplicitContactRecordInput.class)
                        .read("{\"id\":1,\"contact\":{\"name\":\"Alice\"}}"));
        assertTrue(ex.getMessage().contains("email"));
        assertTrue(ex.getMessage().contains("not specified by JSON explicitly"));
    }

    @Test
    public void testFixedNestedInputAcceptsExplicitNull() throws Exception {
        ContactRecord entity = jsonCodec().readerFor(FixedExplicitContactRecordInput.class)
                .read("{\"id\":1,\"contact\":{\"name\":\"Alice\",\"email\":null}}")
                .toEntity();
        assertTrue(ImmutableObjects.isLoaded(entity.contact(), "email"));
        assertNull(entity.contact().email());
    }
}
