// Jimmer Reactive: Move the test model to its consuming module.
package io.github.flynndi.jimmer.reactive.spring.model.issue888;

import java.util.List;

import org.babyfish.jimmer.sql.Entity;
import org.babyfish.jimmer.sql.Id;
import org.babyfish.jimmer.sql.OneToMany;
import org.babyfish.jimmer.sql.Table;

@Entity
@Table(name = "issue888_structure")
public interface Structure {

    @Id
    long id();

    String name();

    @OneToMany(mappedBy = "structure")
    List<Item> items();
}
