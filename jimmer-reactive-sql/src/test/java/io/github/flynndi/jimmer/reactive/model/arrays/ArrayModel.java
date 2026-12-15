// Jimmer Reactive: Move the test model to its consuming module.
package io.github.flynndi.jimmer.reactive.model.arrays;

import java.util.UUID;

import org.babyfish.jimmer.sql.*;
import org.babyfish.jimmer.sql.meta.UUIDIdGenerator;

/**
 * Testing different array types
 */
@Entity
public interface ArrayModel {

    @Id
    @GeneratedValue(generatorType = UUIDIdGenerator.class)
    UUID id();

    String[] strings();

    Byte[] bytes();

    int[] ints();

    Integer[] integers();

    Long[] longs();

    UUID[] uuids();

    Float[] floats();

    @Serialized // Issue#1293
    Byte[] serializedArr();
}
