package io.github.flynndi.jimmer.reactive.quarkus.example.entity;

import java.math.BigDecimal;
import java.util.List;

import org.babyfish.jimmer.sql.*;
import org.jspecify.annotations.Nullable;

@Entity
public interface Book extends BaseEntity {
    @Key
    String name();

    @Key
    int edition();

    BigDecimal price();

    @Nullable
    @ManyToOne
    BookStore store();

    @Nullable
    @IdView
    Long storeId();

    @ManyToMany
    @JoinTable(name = "BOOK_AUTHOR_MAPPING", joinColumnName = "BOOK_ID", inverseJoinColumnName = "AUTHOR_ID")
    List<Author> authors();

    @IdView("authors")
    List<Long> authorIds();
}
