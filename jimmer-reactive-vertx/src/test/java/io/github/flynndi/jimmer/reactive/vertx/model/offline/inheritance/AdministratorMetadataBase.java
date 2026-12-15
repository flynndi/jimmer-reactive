// Jimmer Reactive: Move the test model to its consuming module.
package io.github.flynndi.jimmer.reactive.vertx.model.offline.inheritance;

import org.babyfish.jimmer.sql.*;
import org.jspecify.annotations.Nullable;

@MappedSuperclass
public interface AdministratorMetadataBase extends NamedEntity {

    String getEmail();

    String getWebsite();

    @OneToOne(inputNotNull = true)
    @Nullable
    @OnDissociate(DissociateAction.DELETE)
    Administrator getAdministrator();
}
