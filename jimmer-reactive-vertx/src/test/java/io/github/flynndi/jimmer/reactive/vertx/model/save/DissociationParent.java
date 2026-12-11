package io.github.flynndi.jimmer.reactive.vertx.model.save;

import org.babyfish.jimmer.sql.Entity;
import org.babyfish.jimmer.sql.Id;
import org.babyfish.jimmer.sql.OneToMany;

import java.util.List;

@Entity
public interface DissociationParent {

    @Id long id();
    String name();

    @OneToMany(mappedBy = "parent")
    List<DissociationChild> children();
}
