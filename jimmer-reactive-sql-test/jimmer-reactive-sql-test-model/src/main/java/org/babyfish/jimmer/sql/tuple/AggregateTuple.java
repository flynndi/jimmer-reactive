package org.babyfish.jimmer.sql.tuple;

import java.math.BigDecimal;
import java.util.UUID;

import org.babyfish.jimmer.sql.TypedTuple;

import lombok.Data;

@TypedTuple
@Data
public class AggregateTuple {

    private final UUID storeId;

    private final long bookCount;

    private final BigDecimal minPrice;

    private final BigDecimal maxPrice;

    private final BigDecimal avgPrice;
}
