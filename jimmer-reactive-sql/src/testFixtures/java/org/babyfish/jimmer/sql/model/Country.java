package org.babyfish.jimmer.sql.model;

import java.util.List;

import org.babyfish.jimmer.sql.*;

@Entity
@Table(name = "AUTHOR_COUNTRY")
public interface Country {

    @Id
    String code();

    String name();

    @OneToMany(mappedBy = "country")
    List<Author> authors();
}
