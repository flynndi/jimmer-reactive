package io.github.flynndi.jimmer.reactive.testing;

import java.util.List;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

import io.github.flynndi.jimmer.reactive.ReactiveConnection;

/** NOCACHE lets another session count projection evaluations without fetching from the cursor. */
public final class OracleDemand implements AutoCloseable {
    private final ReactiveConnection observer;
    private final String sequence = "JR_DEMAND_" + UUID.randomUUID().toString().substring(0, 8).toUpperCase();

    public OracleDemand(ReactiveConnection observer) throws Exception {
        this.observer = observer;
        execute("create sequence " + sequence + " nocache");
    }

    public String sql(String limit) {
        return "select " + sequence + ".nextval from dual connect by level <= " + limit;
    }

    public int count() throws Exception {
        var sql = "select last_number - 1 from user_sequences where sequence_name = '" + sequence + "'";
        var result = observer.select(sql, List.of()).toCompletableFuture().get(10, TimeUnit.SECONDS);
        return ((Number) result.rows().getFirst().get(0)).intValue();
    }

    private void execute(String sql) throws Exception {
        observer.update(sql, List.of()).toCompletableFuture().get(10, TimeUnit.SECONDS);
    }

    @Override
    public void close() throws Exception {
        execute("drop sequence " + sequence);
    }
}
