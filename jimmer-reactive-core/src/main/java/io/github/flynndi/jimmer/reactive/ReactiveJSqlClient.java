package io.github.flynndi.jimmer.reactive;

import io.github.flynndi.jimmer.reactive.impl.ReactiveJSqlClientBuilder;
import org.babyfish.jimmer.sql.ast.query.MutableSubQuery;
import org.babyfish.jimmer.sql.ast.table.spi.TableProxy;
import org.babyfish.jimmer.sql.dialect.Dialect;
import org.babyfish.jimmer.sql.filter.Filter;
import org.babyfish.jimmer.sql.runtime.EntityManager;

import java.util.concurrent.CompletionStage;
import java.util.function.Function;

/** Entry point for queries whose terminal operations return completion stages. */
public interface ReactiveJSqlClient {

    static Builder newBuilder() {
        return new ReactiveJSqlClientBuilder();
    }

    <T extends TableProxy<?>> ReactiveMutableRootQuery<T> createQuery(T table);

    MutableSubQuery createSubQuery(TableProxy<?> table);

    /** The callback's client uses the supplied connection until its stage settles.
     * The caller retains ownership of both the transaction and the connection.
     */
    <R> CompletionStage<R> withConnection(
            ReactiveConnection connection, Function<ReactiveJSqlClient, CompletionStage<R>> work
    );

    interface Builder {
        Builder setConnectionManager(ReactiveConnectionManager manager);
        Builder setExecutor(ReactiveExecutor executor);
        Builder setDialect(Dialect dialect);
        Builder setEntityManager(EntityManager entityManager);
        Builder addFilters(Filter<?>... filters);
        ReactiveJSqlClient build();
    }
}
