// Jimmer Reactive: Move the test model to its consuming module.
package io.github.flynndi.jimmer.reactive.vertx.model.postgres.ld;

import java.util.List;
import java.util.UUID;

import org.babyfish.jimmer.sql.*;

@Entity
@Table(name = "post_2")
public interface Post {

    @Id
    @GeneratedValue(strategy = GenerationType.IDENTITY)
    long id();

    String name();

    @LogicalDeleted
    UUID deletedUUID();

    @ManyToMany
    @JoinTable(name = "post_2_category_2_mapping", joinColumns = @JoinColumn(foreignKeyType = ForeignKeyType.FAKE), inverseJoinColumns = @JoinColumn(foreignKeyType = ForeignKeyType.FAKE), logicalDeletedFilter = @JoinTable.LogicalDeletedFilter(columnName = "DELETED_UUID", type = UUID.class))
    List<Category> categories();
}
