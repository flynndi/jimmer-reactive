// Jimmer Reactive: Move the test model to its consuming module.
package io.github.flynndi.jimmer.reactive.spring.model.issue888;

import java.util.List;

import org.babyfish.jimmer.sql.*;
import org.jspecify.annotations.Nullable;

@Entity
@Table(name = "issue888_item")
public interface Item {

    @Id
    long id();

    @Column
    String name();

    @Nullable
    @ManyToOne
    Structure structure();

    @Nullable
    @ManyToOne
    Item parent();

    @OneToMany(mappedBy = "parent", orderedProps = @OrderedProp("id"))
    List<Item> childItems();
}
