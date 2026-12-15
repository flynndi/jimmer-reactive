// Jimmer Reactive: Move the test model to its consuming module.
package io.github.flynndi.jimmer.reactive.vertx.model.flat;

import java.util.List;

import org.babyfish.jimmer.sql.*;
import org.jspecify.annotations.Nullable;

@Entity
public interface Province {

    @Id
    long id();

    String provinceName();

    @Nullable
    @ManyToOne
    @OnDissociate(DissociateAction.DELETE)
    Country country();

    @OneToMany(mappedBy = "province")
    List<City> cities();
}
