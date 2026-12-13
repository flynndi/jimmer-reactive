// Jimmer Reactive: Exercise shared model and metadata behavior independently of JDBC.
package org.babyfish.jimmer.sql.cache;

import static org.babyfish.jimmer.sql.common.Constants.*;
import static org.junit.jupiter.api.Assertions.*;

import java.util.*;

import org.babyfish.jimmer.Draft;
import org.babyfish.jimmer.jackson.codec.ImmutableModuleCustomization;
import org.babyfish.jimmer.jackson.codec.JacksonVersion;
import org.babyfish.jimmer.jackson.codec.JsonCodec;
import org.babyfish.jimmer.jackson.v2.JsonCodecProviderV2;
import org.babyfish.jimmer.jackson.v3.JsonCodecProviderV3;
import org.babyfish.jimmer.meta.ImmutableProp;
import org.babyfish.jimmer.runtime.ImmutableSpi;
import org.babyfish.jimmer.runtime.Internal;
import org.babyfish.jimmer.sql.model.*;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

public class DraftIsolationTest {

    @Test
    public void testUnresolvedForeignDraftIsStillRejected() {
        BookStore foreignDraft = Internal
                .requiresNewDraftContext(ctx -> BookStoreDraft.$.produce(draft -> draft.setId(manningId)));
        IllegalArgumentException ex = assertThrows(IllegalArgumentException.class,
                () -> BookDraft.$.produce(draft -> draft.setId(graphQLInActionId1).setStore(foreignDraft)));
        assertEquals("Cannot resolve the draft object because it belong to another draft context", ex.getMessage());
    }

    @ParameterizedTest
    @EnumSource(JacksonVersion.class)
    public void testDeserializedIdViewSurvivesDraftContext(JacksonVersion version) throws Exception {
        JsonCodec<?> codec = (version == JacksonVersion.V2 ? new JsonCodecProviderV2().create()
                : new JsonCodecProviderV3().create())
                .withCustomizations(new ImmutableModuleCustomization());
        byte[] bytes = codec.writer().writeAsBytes(new BookDraft.Builder().id(graphQLInActionId1).name("GraphQL in Action")
                .storeId(manningId).authorIds(Collections.singletonList(sammerId)).build());
        Book cached = Internal.requiresNewDraftContext(ctx -> {
            try {
                return ctx.resolveObject(codec.readerFor(Book.class).read(bytes));
            } catch (Exception ex) {
                throw new AssertionError(ex);
            }
        });
        Book reshaped = BookDraft.$.produce(cached, draft -> draft.setName("Changed"));
        assertEquals(manningId, reshaped.store().id());
        assertEquals(sammerId, reshaped.authors().get(0).id());
        assertGraph(cached);
    }

    private static void assertGraph(Object value) {
        assertGraph(value, Collections.newSetFromMap(new IdentityHashMap<>()));
    }

    private static void assertGraph(Object value, Set<Object> visited) {
        if (value == null || !visited.add(value)) {
            return;
        }
        assertFalse(value instanceof Draft, "A cached or returned graph must not contain drafts");
        if (value instanceof ImmutableSpi) {
            ImmutableSpi spi = (ImmutableSpi) value;
            for (ImmutableProp prop : spi.__type().getProps().values()) {
                if (!prop.isView() && spi.__isLoaded(prop.getId())) {
                    assertGraph(spi.__get(prop.getId()), visited);
                }
            }
        } else if (value instanceof Iterable<?>) {
            for (Object item : (Iterable<?>) value) {
                assertGraph(item, visited);
            }
        }
    }

}
