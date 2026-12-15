// Jimmer Reactive: Use the mapping without serialization test annotations.
package org.babyfish.jimmer.sql.model.filter;

import java.time.LocalDateTime;
import java.util.List;

import org.babyfish.jimmer.sql.*;
import org.jspecify.annotations.Nullable;

@Entity
@Table(name = "file_user")
public interface User {

    @Id
    long id();

    @Key
    String name();

    @ManyToMany(mappedBy = "users")
    List<File> files();

    @LogicalDeleted(value = "now")
    @Nullable
    LocalDateTime deletedTime();
}
