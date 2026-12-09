// Jimmer Reactive: Exercise shared model and metadata behavior independently of JDBC.
package org.babyfish.jimmer.sql.dto;

import org.babyfish.jimmer.sql.model.dto.PersonalPhoneInput;
import org.junit.jupiter.api.Test;

public class JsonConverterTest {
    @Test
    public void testInput() {
        // Converter does not support the `input` method
        final PersonalPhoneInput employeePhoneInput = new PersonalPhoneInput();
        employeePhoneInput.setPhone("12345678910");
        employeePhoneInput.toEntity();
    }

}
