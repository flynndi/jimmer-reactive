package org.babyfish.jimmer.sql.model.provider;

import java.util.UUID;

import org.babyfish.jimmer.sql.*;

@Entity
@KeyUniqueConstraint
public interface GeneratedUuidItem {
    @Id
    @GeneratedValue(generatorRef = "itemIds")
    UUID id();

    @Key
    String code();

    String value();
}
