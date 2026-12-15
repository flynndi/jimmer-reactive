// Jimmer Reactive: Move the test model to its consuming module.
package io.github.flynndi.jimmer.reactive.vertx.model.postgres.steam;

import org.babyfish.jimmer.sql.*;

@Entity
@Table(name = "STEAM_GAME")
@KeyUniqueConstraint
public interface Game {

    @Id
    String id();

    @Key
    int appId();
}
