// Jimmer Reactive: Move the test model to its consuming module.
package io.github.flynndi.jimmer.reactive.r2dbc.model.pg;

import java.util.List;

import org.babyfish.jimmer.sql.*;

@DatabaseValidationIgnore
@Entity
public interface PgArrayModel {

    @Id
    long id();

    int[] intArr();

    Integer[] integerArr();

    @Column(sqlElementType = "text")
    String[] textArr();

    @Column(sqlElementType = "text")
    List<String> textList();

    @Column(sqlElementType = "varchar")
    String[] varcharArr();

    @Column(sqlElementType = "varchar")
    List<String> varcharList();
}
