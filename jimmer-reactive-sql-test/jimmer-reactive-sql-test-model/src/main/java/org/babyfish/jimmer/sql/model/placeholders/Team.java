package org.babyfish.jimmer.sql.model.placeholders;

import java.util.List;

import org.babyfish.jimmer.sql.*;

@Entity
@Table(name = "TEAMS")
public interface Team {
    @Id
    long id();

    @Column(name = "TEAM_NAME")
    String name();

    @OneToMany(mappedBy = "team")
    List<Player> players();
}
