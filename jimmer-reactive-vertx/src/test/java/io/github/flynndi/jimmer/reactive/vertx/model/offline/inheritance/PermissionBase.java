// Jimmer Reactive: Move the test model to its consuming module.
package io.github.flynndi.jimmer.reactive.vertx.model.offline.inheritance;

import org.babyfish.jimmer.sql.ManyToOne;
import org.babyfish.jimmer.sql.MappedSuperclass;
import org.jspecify.annotations.Nullable;

@MappedSuperclass
public interface PermissionBase extends NamedEntity {

    @ManyToOne
    @Nullable
    Role getRole();
}
