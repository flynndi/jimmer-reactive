package io.github.flynndi.jimmer.reactive.quarkus.it.transaction;

import static io.github.flynndi.jimmer.reactive.quarkus.it.support.TestUtils.await;
import static io.github.flynndi.jimmer.reactive.quarkus.it.support.TransactionTestSupport.onContext;
import static io.github.flynndi.jimmer.reactive.quarkus.it.support.TransactionTestSupport.safeContext;
import static org.junit.jupiter.api.Assertions.*;

import java.util.List;
import java.util.concurrent.ExecutionException;

import jakarta.inject.Inject;

import org.junit.jupiter.api.Test;

import io.github.flynndi.jimmer.reactive.quarkus.MutinyJSqlClient;
import io.github.flynndi.jimmer.reactive.quarkus.example.entity.Book;
import io.github.flynndi.jimmer.reactive.quarkus.example.entity.BookTable;
import io.github.flynndi.jimmer.reactive.quarkus.example.entity.UserRole;
import io.github.flynndi.jimmer.reactive.quarkus.it.resource.JimmerHttpTest;
import io.github.flynndi.jimmer.reactive.quarkus.it.support.TransactionTestSupport;
import io.quarkus.reactive.datasource.ReactiveDataSource;
import io.quarkus.test.junit.QuarkusTest;
import io.quarkus.test.junit.TestProfile;
import io.vertx.core.Vertx;

@QuarkusTest
@TestProfile(JimmerHttpTest.Example.class)
class H2TransactionTest {
    @Inject
    Vertx vertx;
    @Inject
    TransactionTestSupport.Boundary transaction;
    @Inject
    MutinyJSqlClient books;
    @Inject
    @ReactiveDataSource("roles")
    MutinyJSqlClient roles;

    @Test
    void jdbcBridgeRejectsBothStreamOverloadsButAllowsListQueries() throws Exception {
        var book = BookTable.$;
        var ids = books.createQuery(book).where(book.id().between(1L, 3L)).orderBy(book.id()).select(book.id());
        for (var stream : List.of(ids.stream(), ids.stream(1))) {
            var result = onContext(safeContext(vertx), () -> transaction.run(() -> stream.collect().asList()));
            var error = assertThrows(ExecutionException.class, () -> await(result));
            var cause = assertInstanceOf(UnsupportedOperationException.class, error.getCause());
            assertTrue(cause.getMessage().contains("Vert.x JDBC bridge for H2"), cause::getMessage);
        }
        assertEquals(List.of(1L, 2L, 3L), await(ids.execute()));
    }

    @Test
    void switchingDataSourcesRejectsTheSecondQueryAndRollsBackTheFirstWrite() throws Exception {
        var book = BookTable.$;
        var result = onContext(safeContext(vertx),
                () -> transaction
                        .run(() -> books.createUpdate(book).set(book.name(), "uncommitted").where(book.id().eq(1L)).execute()
                                .invoke(count -> assertEquals(1, count))
                                .chain(() -> roles.findById(UserRole.class, 1L))));
        var error = assertThrows(ExecutionException.class, () -> await(result));
        assertTrue(error.getCause().getMessage().contains("Cannot use Jimmer data source 'roles'"), error::toString);
        assertEquals("Learning GraphQL", await(books.findOneById(Book.class, 1L)).name());
        assertEquals("admin", await(roles.findOneById(UserRole.class, 1L)).roleId());
    }
}
