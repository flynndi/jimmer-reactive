package org.babyfish.jimmer.sql.tuple;

import java.util.UUID;

import org.babyfish.jimmer.sql.TypedTuple;

import lombok.Data;

@TypedTuple
@Data
public class BookUpdateReturningTuple {

    private final UUID id;

    private final String name;
}
