package io.github.flynndi.jimmer.reactive.vertx;

import static java.util.concurrent.CompletableFuture.completedFuture;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;

import org.babyfish.jimmer.sql.dialect.Dialect;
import org.babyfish.jimmer.sql.model.DatabaseItem;
import org.babyfish.jimmer.sql.runtime.EntityManager;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;

import io.github.flynndi.jimmer.reactive.ReactiveConnection;
import io.github.flynndi.jimmer.reactive.ReactiveConnectionManager;
import io.github.flynndi.jimmer.reactive.ReactiveJSqlClient;
import io.github.flynndi.jimmer.reactive.testing.DatabaseTests;
import io.vertx.sqlclient.*;

public abstract class VertxContractTestSupport extends VertxTestSupport implements DatabaseTests {

    private final Dialect dialect;
    private SqlConnection raw;
    private VertxReactiveConnection db;
    private Transaction tx;

    protected VertxContractTestSupport(Dialect dialect) {
        this.dialect = dialect;
    }

    @Override
    protected int poolSize() {
        return 2;
    }

    @BeforeEach
    protected void acquire() throws Exception {
        raw = await(pool.getConnection());
        db = new VertxReactiveConnection(raw);
    }

    @AfterEach
    protected void release() throws Exception {
        if (raw != null)
            await(raw.close());
    }

    @Override
    public ReactiveConnection session() {
        return db;
    }

    @Override
    public Peer peer() throws Exception {
        var other = await(pool.getConnection());
        try {
            var transaction = await(other.begin());
            return new Peer(new VertxReactiveConnection(other), () -> {
                try {
                    await(transaction.rollback());
                } finally {
                    await(other.close());
                }
            });
        } catch (Exception failure) {
            await(other.close());
            throw failure;
        }
    }

    @Override
    public ReactiveJSqlClient.Builder itemBuilder() {
        return ReactiveJSqlClient.newBuilder().setDialect(dialect)
                .setEntityManager(new EntityManager(DatabaseItem.class))
                .setConnectionManager(ReactiveConnectionManager.of(() -> completedFuture(db), c -> completedFuture(null)));
    }

    @Override
    public void begin() throws Exception {
        tx = await(raw.begin());
    }

    @Override
    public void commit() throws Exception {
        await(tx.commit());
    }

    @Override
    public void rollback() throws Exception {
        await(tx.rollback());
    }

    @Override
    public void assertDriverFailure(Throwable failure) {
        assertInstanceOf(DatabaseException.class, failure);
    }
}
