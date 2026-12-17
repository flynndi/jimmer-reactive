package io.github.flynndi.jimmer.reactive.quarkus.it.postgres.filter;

import static io.github.flynndi.jimmer.reactive.quarkus.it.support.TestUtils.await;
import static org.babyfish.jimmer.sql.ast.mutation.SaveMode.UPDATE_ONLY;
import static org.junit.jupiter.api.Assertions.*;

import java.time.Duration;
import java.util.List;
import java.util.Map;

import jakarta.annotation.Priority;
import jakarta.enterprise.inject.Alternative;
import jakarta.enterprise.inject.Produces;
import jakarta.inject.Inject;

import org.babyfish.jimmer.sql.DissociateAction;
import org.babyfish.jimmer.sql.filter.Filter;
import org.babyfish.jimmer.sql.filter.FilterArgs;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import io.github.flynndi.jimmer.reactive.ReactiveJSqlClient;
import io.github.flynndi.jimmer.reactive.quarkus.MutinyJSqlClient;
import io.github.flynndi.jimmer.reactive.quarkus.it.model.FilterFolder;
import io.github.flynndi.jimmer.reactive.quarkus.it.model.FilterFolderDraft;
import io.github.flynndi.jimmer.reactive.quarkus.it.model.FilterFolderFetcher;
import io.github.flynndi.jimmer.reactive.quarkus.it.model.FilterFolderProps;
import io.quarkus.reactive.datasource.ReactiveDataSource;
import io.quarkus.test.junit.QuarkusTest;
import io.quarkus.test.junit.QuarkusTestProfile;
import io.quarkus.test.junit.TestProfile;
import io.vertx.sqlclient.Pool;

@QuarkusTest
@TestProfile(JavaFilterTest.Profile.class)
class JavaFilterTest {

    private static final Duration TIMEOUT = Duration.ofSeconds(10);
    private static final FilterFolderFetcher TREE = FilterFolderFetcher.$.name().children(FilterFolderFetcher.$.name());

    @Inject
    Pool pool;
    @Inject
    ReactiveJSqlClient client;
    @Inject
    @ReactiveDataSource("inventory")
    Pool inventoryPool;
    @Inject
    @ReactiveDataSource("inventory")
    ReactiveJSqlClient inventory;
    @Inject
    @ReactiveDataSource("inventory")
    MutinyJSqlClient inventoryMutiny;

    @BeforeEach
    void createFolders() throws Exception {
        for (Pool source : List.of(pool, inventoryPool)) {
            source.query("""
                    create temporary table jr_filter_folder(id bigint primary key, name text, parent_id bigint);
                    insert into pg_temp.jr_filter_folder values
                        (1, 'root', null), (2, 'visible', 1), (3, 'hidden', 1), (4, 'catalog', 1)
                    """).execute().await(TIMEOUT);
        }
    }

    @AfterEach
    void dropFolders() throws Exception {
        for (Pool source : List.of(pool, inventoryPool)) {
            source.query("drop table if exists pg_temp.jr_filter_folder").execute().await(TIMEOUT);
        }
    }

    @Test
    void combinesGlobalAndLocalFiltersForRootsAndChildren() throws Exception {
        assertNull(await(client.findById(FilterFolder.class, 3L)));
        assertNull(await(inventory.findById(FilterFolder.class, 4L)));
        assertEquals(List.of("catalog", "visible"), childNames(await(client.findById(TREE, 1L))));
        assertEquals(List.of("visible"), childNames(await(inventory.findById(TREE, 1L))));
    }

    @Test
    void derivedMutinyClientCanDisableFiltersWithoutChangingTheNamedClient() {
        var unfiltered = inventoryMutiny.filters(cfg -> cfg.disableAll());
        assertSame(inventory.getFilters(), inventoryMutiny.getFilters());
        assertNotSame(inventory.getFilters(), unfiltered.getFilters());
        var query = unfiltered.findById(TREE, 1L);
        assertEquals(List.of("catalog", "hidden", "visible"), childNames(query.await().atMost(TIMEOUT)));
        assertEquals(List.of("visible"), childNames(inventoryMutiny.findById(TREE, 1L).await().atMost(TIMEOUT)));
        assertEquals(List.of("catalog", "hidden", "visible"), childNames(query.await().atMost(TIMEOUT)));
    }

    @Test
    void deletingFromTheNamedDataSourceDetachesEvenFilteredChildren() throws Exception {
        var delete = inventoryMutiny.getEntities().deleteCommand(FilterFolder.class, 1L)
                .setDissociateAction(FilterFolderProps.PARENT, DissociateAction.SET_NULL)
                .execute();
        assertEquals(4, await(delete.subscribeAsCompletionStage()).getAffectedRowCount(FilterFolder.class));
        var children = inventoryPool.query("select id from pg_temp.jr_filter_folder where parent_id is null")
                .execute().await(TIMEOUT);
        assertEquals(3, children.size());
        assertNull(await(inventory.findById(FilterFolder.class, 1L)));
        assertEquals(List.of("catalog", "visible"), childNames(await(client.findById(TREE, 1L))));
    }

    @Test
    void saveReloadIgnoresOnlyTheRootUserFilters() throws Exception {
        var input = FilterFolderDraft.$.produce(d -> d.setId(1L).setName("catalog"));
        var saved = await(inventory.saveCommand(input).setMode(UPDATE_ONLY).execute(TREE)).getModifiedEntity();
        assertEquals("catalog", saved.name());
        assertEquals(List.of("visible"), childNames(saved));
        assertNull(await(inventory.findById(TREE, saved.id())));
    }

    private static List<String> childNames(FilterFolder folder) {
        return folder.children().stream().map(FilterFolder::name).sorted().toList();
    }

    public static class Profile implements QuarkusTestProfile {
        @Override
        public Map<String, String> getConfigOverrides() {
            return Map.of(
                    "quarkus.datasource.\"inventory\".db-kind", "postgresql",
                    "quarkus.datasource.\"inventory\".reactive.max-size", "1");
        }

        @Produces
        Filter<FilterFolderProps> global() {
            return new Filter<>() {
                public void filter(FilterArgs<FilterFolderProps> args) {
                    args.where(args.getTable().name().ne("hidden"));
                }
            };
        }

        @Produces
        @ReactiveDataSource("inventory")
        Filter<FilterFolderProps> inventory() {
            return new Filter<>() {
                public void filter(FilterArgs<FilterFolderProps> args) {
                    args.where(args.getTable().name().ne("catalog"));
                }
            };
        }

        @Produces
        @Alternative
        @Priority(10)
        @ReactiveDataSource("unrelated")
        Filter<FilterFolderProps> unrelated() {
            throw new AssertionError("An unrelated data source's filter was created");
        }
    }
}
