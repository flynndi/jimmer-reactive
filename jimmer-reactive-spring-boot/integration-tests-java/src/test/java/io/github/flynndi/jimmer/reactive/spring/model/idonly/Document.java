// Jimmer Reactive: Use JSpecify for nullable properties.
package io.github.flynndi.jimmer.reactive.spring.model.idonly;

import java.util.List;
import java.util.UUID;

import org.babyfish.jimmer.sql.*;
import org.babyfish.jimmer.sql.meta.UUIDIdGenerator;
import org.jspecify.annotations.Nullable;

@Entity
@Table(name = "ID_ONLY_DOCUMENT")
public interface Document {

    @Id
    @GeneratedValue(generatorType = UUIDIdGenerator.class)
    UUID id();

    @Nullable
    String name();

    @OneToMany(mappedBy = "document")
    List<File> files();
}
