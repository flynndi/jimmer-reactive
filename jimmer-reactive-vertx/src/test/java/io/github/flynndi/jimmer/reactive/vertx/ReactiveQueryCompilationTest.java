package io.github.flynndi.jimmer.reactive.vertx;

import static org.junit.jupiter.api.Assertions.*;

import java.net.URISyntaxException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;

import javax.tools.Diagnostic;
import javax.tools.DiagnosticCollector;
import javax.tools.JavaFileObject;
import javax.tools.StandardLocation;
import javax.tools.ToolProvider;

import org.babyfish.jimmer.sql.Entity;
import org.babyfish.jimmer.sql.ast.Selection;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import io.github.flynndi.jimmer.reactive.ReactiveJSqlClient;
import io.github.flynndi.jimmer.reactive.vertx.model.BookTable;

class ReactiveQueryCompilationTest {

    @TempDir
    Path directory;

    @Test
    void returnsListStage() throws Exception {
        compile("CompletionStage<List<Long>> ids = query.execute();");
    }

    @Test
    void returnsBooleanStage() throws Exception {
        compile("CompletionStage<Boolean> exists = root.exists();");
    }

    @Test
    void rejectsSynchronousList() throws Exception {
        compile("List<Long> ids = query.execute();", "compiler.err.prob.found.req");
    }

    @Test
    void rejectsJdbcConnection() throws Exception {
        compile("query.execute(connection);", "compiler.err.cant.apply.symbol");
    }

    @Test
    void streamsRowsAsFlowPublishersOnly() throws Exception {
        compile("java.util.concurrent.Flow.Publisher<Long> ids = query.stream();");
        compile("java.util.concurrent.Flow.Publisher<Long> ids = query.stream(8);");
        compile("java.util.stream.Stream<Long> ids = query.stream();", "compiler.err.prob.found.req");
        compile("query.stream(connection);", "compiler.err.prob.found.req");
    }

    @Test
    void saveReturnsOnlyAStage() throws Exception {
        compile("CompletionStage<SimpleSaveResult<Book>> result = client.save(entity, INSERT_ONLY, APPEND);");
        compile("SimpleSaveResult<Book> result = client.saveCommand(entity).setMode(INSERT_ONLY).execute();",
                "compiler.err.prob.found.req");
        compile("CompletionStage<SimpleSaveResult<Book>> result = client.save(entity);");
        compile("client.saveCommand(entity).execute(connection);", "compiler.err.prob.found.req");
    }

    @Test
    void directMutationsAcceptGeneratedPropertiesAndExposeOnlyReactiveExecution() throws Exception {
        compile("""
                var update = client.createUpdate(book).set(book.name(), "new").where(book.id().eq(1L));
                org.babyfish.jimmer.sql.ast.query.Filterable filters = update;
                CompletionStage<Integer> updated = update.execute();
                CompletionStage<Integer> deleted = client.createDelete(book).where(book.id().eq(1L)).execute();
                org.babyfish.jimmer.sql.event.EntityListener<Book> listener = e -> e.isChanged(BookProps.NAME);
                client.getTriggers().addEntityListener(Book.class, listener);
                client.getTriggers().removeEntityListener(Book.class, listener);
                """);
        compile("int n = client.createUpdate(book).set(book.name(), \"x\").execute();", "compiler.err.prob.found.req");
        compile("client.createUpdate(book).execute(connection);", "compiler.err.cant.apply.symbol");
        compile("int n = client.createDelete(book).execute();", "compiler.err.prob.found.req");
        compile("client.createDelete(book).execute(connection);", "compiler.err.cant.apply.symbol");
    }

    @Test
    void exposesUpstreamStyleReactiveEntityOperations() throws Exception {
        compile("""
                io.github.flynndi.jimmer.reactive.ReactiveEntities entities = client.getEntities();
                CompletionStage<Book> byId = entities.findById(Book.class, 1L);
                io.github.flynndi.jimmer.reactive.ReactiveSimpleEntitySaveCommand<Book> command = entities.saveCommand(entity);
                CompletionStage<SimpleSaveResult<Book>> saved = command.setMode(INSERT_ONLY).execute();
                """);
        compile("client.getEntities().forConnection(connection);", "compiler.err.cant.resolve.location.args");
    }

    @Test
    void pageFactoryCanBuildACustomResultWithoutAccessToTheClient() throws Exception {
        compile("""
                record CustomPage(List<Long> rows, long total, int index, int size) {}
                CompletionStage<CustomPage> result = query.fetchPage(2, 5, (rows, total, source) ->
                        new CustomPage(rows, total, source.pageIndex(), source.pageSize()));
                """);
        compile("query.fetchPage(2, 5, (rows, total, source) -> source.getSqlClient());",
                "compiler.err.cant.resolve.location.args");
    }

    @Test
    void reselectExposesOnlyProjections() throws Exception {
        compile("CompletionStage<List<String>> rows = query.reselect(q -> q.select(book.name())).execute();");
        compile("query.reselect(q -> { q.getSqlClient(); return q.selectCount(); });",
                "compiler.err.cant.resolve.location.args");
        compile("query.reselect(q -> { q.exists(connection); return q.selectCount(); });",
                "compiler.err.cant.resolve.location.args");
        compile("query.reselect(q -> { q.selectCount().execute(connection); return q.selectCount(); });",
                "compiler.err.cant.apply.symbol");
    }

    @Test
    void acceptsPredicatesButDoesNotExposeSpecificationArgs() throws Exception {
        compile("root.where(book.id().gt(1L), book.name().eq(\"x\"));");
        compile("root.where((org.babyfish.jimmer.Specification<Book>) null);",
                "compiler.err.cant.apply.symbol");
        compile("root.where((org.babyfish.jimmer.sql.ast.query.specification.JSpecification<Book, BookTable>) null);",
                "compiler.err.cant.apply.symbol");
    }

    private void compile(String statement, String... expectedErrors) throws Exception {
        String source = """
                import io.github.flynndi.jimmer.reactive.ReactiveJSqlClient;
                import io.github.flynndi.jimmer.reactive.vertx.model.Book;
                import io.github.flynndi.jimmer.reactive.vertx.model.BookTable;
                import io.github.flynndi.jimmer.reactive.vertx.model.BookProps;
                import org.babyfish.jimmer.sql.ast.mutation.SimpleSaveResult;
                import static org.babyfish.jimmer.sql.ast.mutation.AssociatedSaveMode.APPEND;
                import static org.babyfish.jimmer.sql.ast.mutation.SaveMode.INSERT_ONLY;
                import java.util.List;
                import java.util.concurrent.CompletionStage;

                class Consumer {
                    void run(ReactiveJSqlClient client, Book entity, java.sql.Connection connection) {
                        var book = BookTable.$;
                        var root = client.createQuery(book).where(book.name().eq("Jimmer"));
                        var query = root.select(book.id());
                        %s
                    }
                }
                """.formatted(statement);
        var file = Files.writeString(directory.resolve("Consumer.java"), source);
        var compiler = ToolProvider.getSystemJavaCompiler();
        var diagnostics = new DiagnosticCollector<JavaFileObject>();
        try (var files = compiler.getStandardFileManager(diagnostics, null, null)) {
            // The Gradle worker's java.class.path may contain only its bootstrap jar.
            files.setLocationFromPaths(StandardLocation.CLASS_PATH, List.of(
                    location(BookTable.class), location(ReactiveJSqlClient.class),
                    location(Selection.class), location(Entity.class)));
            var task = compiler.getTask(null, files, diagnostics,
                    List.of("-proc:none", "--release", "21", "-d", directory.toString()),
                    null, files.getJavaFileObjects(file));
            assertEquals(expectedErrors.length == 0, task.call(), () -> diagnostics.getDiagnostics().toString());
        }
        var errors = diagnostics.getDiagnostics().stream()
                .filter(d -> d.getKind() == Diagnostic.Kind.ERROR).toList();
        assertEquals(List.of(expectedErrors), errors.stream().map(Diagnostic::getCode).toList(), errors::toString);
        for (var error : errors) {
            assertTrue(error.getPosition() >= source.indexOf(statement) &&
                    error.getPosition() < source.indexOf(statement) + statement.length(), error::toString);
        }
    }

    private static Path location(Class<?> type) throws URISyntaxException {
        return Path.of(type.getProtectionDomain().getCodeSource().getLocation().toURI());
    }
}
