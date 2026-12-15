// Jimmer Reactive: Move the test model to its consuming module.
package io.github.flynndi.jimmer.reactive.vertx.model.offline.inheritance;

import java.time.LocalDateTime;

import org.babyfish.jimmer.jackson.JsonConverter;
import org.babyfish.jimmer.sql.*;
import org.babyfish.jimmer.sql.model.hr.ConverterForIssue937;

import com.fasterxml.jackson.annotation.JsonFormat;

@MappedSuperclass
public interface NamedEntity {

    @Key
    @JsonConverter(ConverterForIssue937.class)
    String getName();

    @LogicalDeleted(value = "true")
    boolean getDeleted();

    @JsonFormat(pattern = "yyyy-MM-dd HH:mm:ss")
    LocalDateTime getCreatedTime();

    @JsonFormat(pattern = "yyyy-MM-dd HH:mm:ss")
    LocalDateTime getModifiedTime();
}
