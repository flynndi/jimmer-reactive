package io.github.flynndi.jimmer.reactive.r2dbc.postgres;

import static org.junit.jupiter.api.Assertions.*;

import java.util.List;
import java.util.UUID;
import java.util.concurrent.ExecutionException;

import org.babyfish.jimmer.sql.exception.DatabaseValidationException;
import org.babyfish.jimmer.sql.meta.DefaultDatabaseSchemaStrategy;
import org.babyfish.jimmer.sql.model.wild.Task;
import org.babyfish.jimmer.sql.model.wild.Worker;
import org.junit.jupiter.api.Test;

import io.github.flynndi.jimmer.reactive.ReactiveJSqlClient;
import io.github.flynndi.jimmer.reactive.runtime.PostgresDatabaseValidator;
import reactor.core.publisher.Mono;

class PostgresDatabaseValidationTest extends PostgresTestSupport {

    @Test
    void validatesTheCurrentSchemaAndForeignKeyTargetInsideTheCallersTransaction() throws Exception {
        var schema = "jr_" + UUID.randomUUID().toString().replace("-", "");
        var other = schema + "_other";
        var client = mappings().build();
        var explicit = mappings().setDatabaseSchemaStrategy(new DefaultDatabaseSchemaStrategy(schema)).build();
        await(Mono.from(connection.beginTransaction()).toFuture());
        try {
            await(db.update("""
                    create schema %1$s;
                    create schema %2$s;
                    create table %2$s.worker(id bigint primary key, name text not null);
                    set local search_path to %1$s;
                    create table worker(id bigint primary key);
                    create table task(id bigint primary key, name text not null,
                        owner_id bigint constraint wrong_owner references %2$s.worker)
                    """.formatted(schema, other), List.of()));
            var issues = failure(client);
            assertEquals(2, issues.getItems().size(), issues::getMessage);
            assertTrue(issues.getMessage().contains("Missing column NAME on " + schema + ".worker"));
            assertTrue(issues.getMessage().contains("wrong_owner referencing " + other + ".worker"));

            await(db.update("""
                    alter table worker add column name text not null;
                    alter table task drop constraint wrong_owner;
                    alter table task add foreign key (owner_id) references worker;
                    set local search_path to %s
                    """.formatted(other), List.of()));
            assertTrue(failure(client).getMessage().contains("Missing table TASK"));
            await(PostgresDatabaseValidator.validate(explicit, db));
            assertTrue(db.isTransactionActive());
        } finally {
            await(Mono.from(connection.rollbackTransaction()).toFuture());
        }
    }

    private ReactiveJSqlClient.Builder mappings() {
        return clientBuilder(Worker.class, Task.class).setForeignKeyEnabledByDefault(true);
    }

    private DatabaseValidationException failure(ReactiveJSqlClient client) {
        var error = assertThrows(ExecutionException.class, () -> await(PostgresDatabaseValidator.validate(client, db)));
        return assertInstanceOf(DatabaseValidationException.class, error.getCause());
    }
}
