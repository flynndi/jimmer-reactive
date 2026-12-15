// Jimmer Reactive: Move the test model to its consuming module.
package io.github.flynndi.jimmer.reactive.vertx.model.offline.generic;

import java.util.List;

import org.babyfish.jimmer.sql.IdView;
import org.babyfish.jimmer.sql.ManyToOne;
import org.babyfish.jimmer.sql.MappedSuperclass;
import org.babyfish.jimmer.sql.OneToMany;
import org.jspecify.annotations.Nullable;

@MappedSuperclass
public interface GenericBaseTreeEntity<T extends GenericBaseTreeEntity<T>> {

    @ManyToOne
    @Nullable
    T getParent();

    @IdView("parent")
    @Nullable
    Long getParentKey();

    @OneToMany(mappedBy = "parent")
    List<T> getChildren();
}
