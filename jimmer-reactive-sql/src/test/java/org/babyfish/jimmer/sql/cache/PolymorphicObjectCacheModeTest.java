// Jimmer Reactive: Exercise shared model and metadata behavior independently of JDBC.
package org.babyfish.jimmer.sql.cache;

import org.babyfish.jimmer.ImmutableObjects;
import org.babyfish.jimmer.sql.model.inheritance.enumdiscriminator.ClientType;
import org.babyfish.jimmer.sql.model.inheritance.enumdiscriminator.EnumOrganization;
import org.babyfish.jimmer.sql.model.inheritance.enumdiscriminator.EnumOrganizationDraft;
import org.babyfish.jimmer.sql.model.inheritance.singletable.*;
import org.junit.jupiter.api.Test;

import java.util.*;

import static org.junit.jupiter.api.Assertions.*;

public class PolymorphicObjectCacheModeTest {

    @Test
    public void testDiscriminatorCanBeDerivedWhenPropertyIsUnloaded() {
        Organization organization = OrganizationDraft.$.produce(draft -> draft.setId(1L));
        assertFalse(ImmutableObjects.isLoaded(organization, "type"));
        assertEquals("ORG", ImmutableObjects.getDiscriminator(organization));

        EnumOrganization enumOrganization = EnumOrganizationDraft.$.produce(draft -> draft.setId(2L));
        assertFalse(ImmutableObjects.isLoaded(enumOrganization, "type"));
        assertEquals(ClientType.ORG, ImmutableObjects.getDiscriminator(enumOrganization));
    }
}
