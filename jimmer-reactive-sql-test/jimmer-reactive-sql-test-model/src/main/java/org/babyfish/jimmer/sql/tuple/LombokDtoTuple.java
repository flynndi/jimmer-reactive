package org.babyfish.jimmer.sql.tuple;

import org.babyfish.jimmer.sql.TypedTuple;
import org.babyfish.jimmer.sql.model.dto.BookViewForTupleTest;

import lombok.Data;

@Data
@TypedTuple
public class LombokDtoTuple {

    private BookViewForTupleTest book;

    private long authorCount;
}
