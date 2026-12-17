package io.github.flynndi.jimmer.reactive.quarkus.example.entity;

import java.math.BigDecimal;
import java.util.List;

import org.babyfish.jimmer.sql.Entity;
import org.babyfish.jimmer.sql.Key;
import org.babyfish.jimmer.sql.OneToMany;
import org.babyfish.jimmer.sql.OrderedProp;
import org.babyfish.jimmer.sql.Transient;
import org.jspecify.annotations.Nullable;

import io.github.flynndi.jimmer.reactive.quarkus.example.resolver.BookStoreAvgPriceResolver;

@Entity
public interface BookStore extends BaseEntity {
    @Key
    String name();

    @Nullable
    String website();

    @Transient(BookStoreAvgPriceResolver.class)
    BigDecimal avgPrice();

    @OneToMany(mappedBy = "store", orderedProps = { @OrderedProp("name"), @OrderedProp(value = "edition", desc = true) })
    List<Book> books();
}
