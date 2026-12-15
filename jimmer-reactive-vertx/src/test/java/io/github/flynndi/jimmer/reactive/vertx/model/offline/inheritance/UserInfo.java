// Jimmer Reactive: Move the test model to its consuming module.
package io.github.flynndi.jimmer.reactive.vertx.model.offline.inheritance;

import org.babyfish.jimmer.sql.MappedSuperclass;

@MappedSuperclass
public interface UserInfo {

    String name();
}
