package org.babyfish.jimmer.sql.model;

import java.math.BigDecimal;
import java.time.LocalDateTime;
import java.util.List;

import org.babyfish.jimmer.sql.*;
import org.jspecify.annotations.Nullable;

/** One generated table, fetcher and draft shared by all database contracts. */
@Entity
public interface DatabaseItem {

    @Id
    long id();

    @Key
    String code();

    @Nullable
    Boolean enabled();

    @Nullable
    Long quantity();

    @Nullable
    BigDecimal amount();

    @Nullable
    LocalDateTime changedAt();

    byte @Nullable [] payload();

    @Nullable
    @ManyToOne
    @OnDissociate(DissociateAction.DELETE)
    DatabaseItem parent();

    @OneToMany(mappedBy = "parent")
    List<DatabaseItem> children();

    @ManyToMany
    @JoinTable(joinColumnName = "SOURCE_ID", inverseJoinColumnName = "TARGET_ID")
    List<DatabaseItem> links();
}
