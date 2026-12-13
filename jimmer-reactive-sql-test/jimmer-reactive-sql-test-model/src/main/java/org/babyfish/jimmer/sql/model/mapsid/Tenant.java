package org.babyfish.jimmer.sql.model.mapsid;

import java.util.List;

import org.babyfish.jimmer.sql.Entity;
import org.babyfish.jimmer.sql.Id;
import org.babyfish.jimmer.sql.OneToMany;

@Entity
public interface Tenant {

    @Id
    long id();

    String name();

    @OneToMany(mappedBy = "tenant")
    List<TenantDocument> documents();
}
