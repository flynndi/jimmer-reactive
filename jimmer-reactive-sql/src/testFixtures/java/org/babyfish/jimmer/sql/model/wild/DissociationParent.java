package org.babyfish.jimmer.sql.model.wild;

import java.util.List;

import org.babyfish.jimmer.sql.Entity;
import org.babyfish.jimmer.sql.Id;
import org.babyfish.jimmer.sql.OneToMany;

@Entity
public interface DissociationParent {

    @Id
    long id();

    String name();

    @OneToMany(mappedBy = "parent")
    List<DissociationChild> children();
}
