package org.babyfish.jimmer.sql.model.provider;

import org.babyfish.jimmer.sql.*;

import java.util.UUID;

@Entity
@KeyUniqueConstraint
public interface GeneratedUuidItem {
    @Id @GeneratedValue(generatorRef = "itemIds")
    UUID id();

    @Key String code();
    String value();
}
