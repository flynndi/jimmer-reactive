package io.github.flynndi.jimmer.reactive.vertx.model.save;

import org.babyfish.jimmer.sql.*;
import org.jspecify.annotations.Nullable;

import java.util.List;

@Entity
public interface Folder {
    @Id @GeneratedValue(strategy = GenerationType.IDENTITY)
    long id();

    String name();

    @Nullable @ManyToOne @OnDissociate(DissociateAction.SET_NULL)
    Folder parent();

    @OneToMany(mappedBy = "parent")
    List<Folder> children();
}
