package org.babyfish.jimmer.sql.model.mysql;

import org.babyfish.jimmer.sql.*;
import org.jspecify.annotations.Nullable;

@Entity
@DatabaseValidationIgnore
@Table(name = "MYSQL_BOOK")
@KeyUniqueConstraint(noMoreUniqueConstraints = true)
public interface Book {
    @Id
    @GeneratedValue(strategy = GenerationType.IDENTITY)
    long id();

    @Key
    String name();

    int edition();

    byte @Nullable [] cover();
}
