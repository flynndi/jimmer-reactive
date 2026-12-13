package org.babyfish.jimmer.sql.tuple;

import org.babyfish.jimmer.sql.TypedTuple;
import org.babyfish.jimmer.sql.model.Book;

import lombok.Data;

@Data
@TypedTuple
public class LombokEntityTuple {

    private final Book book;

    private final long authorCount;
}
