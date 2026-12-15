// Jimmer Reactive: Move the test model to its consuming module.
package io.github.flynndi.jimmer.reactive.vertx.model.flat;

import java.util.List;

import org.babyfish.jimmer.sql.*;

@Entity
@DatabaseValidationIgnore
public interface Country {

    @Id
    @Column(name = "code")
    long id();

    String countryName();

    @OneToMany(mappedBy = "country")
    List<Province> provinces();
}
