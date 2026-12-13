package org.babyfish.jimmer.sql.model.inheritance.joinedtable;

import java.util.List;

import org.babyfish.jimmer.sql.*;

@Entity
@Table(name = "JOINED_ORGANIZATION")
@DiscriminatorValue("ORG")
public interface Organization extends Client {

    String taxCode();

    @DatabaseDefault("'DEFAULT_ORGANIZATION_STATUS'")
    String status();

    @OneToMany(mappedBy = "organization")
    List<OrganizationProject> projects();
}
