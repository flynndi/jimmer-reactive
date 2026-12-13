package org.babyfish.jimmer.sql.model.inheritance.joinedtable.upsert;

import java.util.List;

import org.babyfish.jimmer.sql.*;

@Entity
@Table(name = "JOINED_UPSERT_CLIENT")
@Inheritance(strategy = InheritanceType.JOINED)
public interface Client {

    @Id
    long id();

    @Discriminator
    @Column(name = "CLIENT_TYPE")
    String type();

    String name();

    @OneToMany(mappedBy = "client")
    List<ClientContact> contacts();
}
