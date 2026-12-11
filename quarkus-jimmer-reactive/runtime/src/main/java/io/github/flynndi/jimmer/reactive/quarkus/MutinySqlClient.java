package io.github.flynndi.jimmer.reactive.quarkus;

import io.github.flynndi.jimmer.reactive.ReactiveJSqlClient;
import io.smallrye.mutiny.Uni;
import org.babyfish.jimmer.sql.ast.mutation.AssociatedSaveMode;
import org.babyfish.jimmer.sql.ast.mutation.SaveMode;
import org.babyfish.jimmer.sql.ast.mutation.SimpleSaveResult;
import org.babyfish.jimmer.sql.fetcher.Fetcher;
import org.jspecify.annotations.Nullable;

import java.util.List;
import java.util.Objects;
import java.util.concurrent.CompletionStage;
import java.util.function.Function;

/** Each subscription starts a new operation on the underlying data source's client. */
public final class MutinySqlClient {

    private final ReactiveJSqlClient client;

    public MutinySqlClient(ReactiveJSqlClient client) {
        this.client = Objects.requireNonNull(client, "client");
    }

    /** Build and execute a Jimmer query or command inside the callback on each subscription. */
    public <R> Uni<R> execute(Function<? super ReactiveJSqlClient, ? extends CompletionStage<R>> operation) {
        Objects.requireNonNull(operation, "operation");
        return Uni.createFrom().completionStage(() -> operation.apply(client));
    }

    public <E> Uni<@Nullable E> findById(Class<E> type, Object id) {
        return execute(sql -> sql.findById(type, id));
    }

    public <E> Uni<@Nullable E> findById(Fetcher<E> fetcher, Object id) {
        return execute(sql -> sql.findById(fetcher, id));
    }

    public <E> Uni<List<E>> findByIds(Class<E> type, Iterable<?> ids) {
        return execute(sql -> sql.findByIds(type, ids));
    }

    public <E> Uni<List<E>> findByIds(Fetcher<E> fetcher, Iterable<?> ids) {
        return execute(sql -> sql.findByIds(fetcher, ids));
    }

    public <E> Uni<SimpleSaveResult<E>> save(E entity) {
        return execute(sql -> sql.save(entity));
    }

    public <E> Uni<SimpleSaveResult<E>> save(E entity, SaveMode mode, AssociatedSaveMode associatedMode) {
        return execute(sql -> sql.save(entity, mode, associatedMode));
    }
}
