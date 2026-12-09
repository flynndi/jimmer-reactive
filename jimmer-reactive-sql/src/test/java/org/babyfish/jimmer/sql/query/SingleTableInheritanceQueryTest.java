// Jimmer Reactive: Exercise shared model and metadata behavior independently of JDBC.
package org.babyfish.jimmer.sql.query;

import org.babyfish.jimmer.sql.ast.table.PolymorphicTable;
import org.babyfish.jimmer.sql.model.inheritance.enumdiscriminator.*;
import org.babyfish.jimmer.sql.model.inheritance.singletable.*;
import org.junit.jupiter.api.Test;


import static org.junit.jupiter.api.Assertions.*;

public class SingleTableInheritanceQueryTest {

    @Test
    public void testRootFetcherWithSelfDerivedTypeIsRejected() {
        IllegalArgumentException ex = assertThrows(
                IllegalArgumentException.class,
                () -> ClientFetcher.$.forType(ClientFetcher.$.name())
        );
        assertTrue(ex.getMessage().contains("only strict derived type branch fetchers are supported currently"));
    }

    @Test
    public void testPolymorphicTableScope() {
        assertTrue(ClientTable.$ instanceof PolymorphicTable<?>);
        assertFalse(OrganizationTable.$ instanceof PolymorphicTable<?>);
    }
}
