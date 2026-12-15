// Jimmer Reactive: Move the test model to its consuming module.
package io.github.flynndi.jimmer.reactive.vertx.model.offline.generic;

import org.babyfish.jimmer.sql.Entity;
import org.babyfish.jimmer.sql.Id;
import org.babyfish.jimmer.sql.Table;

@Entity
@Table(name = "GENERIC_TREE_NODE")
public interface GenericTreeNode extends GenericBaseTreeEntity<GenericTreeNode> {

    @Id
    long getId();

    String getName();
}
