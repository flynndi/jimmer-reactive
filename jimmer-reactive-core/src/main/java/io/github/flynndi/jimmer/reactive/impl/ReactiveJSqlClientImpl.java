package io.github.flynndi.jimmer.reactive.impl;

import io.github.flynndi.jimmer.reactive.*;
import org.babyfish.jimmer.sql.ast.Expression;
import org.babyfish.jimmer.sql.ast.Predicate;
import org.babyfish.jimmer.sql.ast.impl.query.QueryRenderMode;
import org.babyfish.jimmer.sql.ast.query.MutableRootQuery;
import org.babyfish.jimmer.sql.ast.query.MutableSubQuery;
import org.babyfish.jimmer.sql.ast.query.Order;
import org.babyfish.jimmer.sql.ast.table.spi.TableProxy;
import org.babyfish.jimmer.sql.fetcher.Fetcher;
import org.babyfish.jimmer.sql.runtime.TupleMapper;
import org.jspecify.annotations.Nullable;

import java.util.List;
import java.util.Objects;
import java.util.concurrent.CompletionStage;
import java.util.function.Function;

final class ReactiveJSqlClientImpl implements ReactiveJSqlClient {

    private final QueryExecution execution;

    ReactiveJSqlClientImpl(QueryExecution execution) {
        this.execution = execution;
    }

    @Override
    public <T extends TableProxy<?>> ReactiveMutableRootQuery<T> createQuery(T table) {
        return new Root<>(execution.client().createQuery(table));
    }

    @Override
    public MutableSubQuery createSubQuery(TableProxy<?> table) {
        return execution.client().createSubQuery(table);
    }

    @Override
    public <E> CompletionStage<@Nullable E> findById(Class<E> type, Object id) {
        return IdQueries.one(execution, type, null, id);
    }

    @Override
    public <E> CompletionStage<@Nullable E> findById(Fetcher<E> fetcher, Object id) {
        return IdQueries.one(execution, fetcher.getJavaClass(), fetcher, id);
    }

    @Override
    public <E> CompletionStage<List<E>> findByIds(Class<E> type, Iterable<?> ids) {
        return IdQueries.many(execution, type, null, ids);
    }

    @Override
    public <E> CompletionStage<List<E>> findByIds(Fetcher<E> fetcher, Iterable<?> ids) {
        return IdQueries.many(execution, fetcher.getJavaClass(), fetcher, ids);
    }

    @Override
    public <E> ReactiveEntitySaveCommand<E> saveCommand(E entity) {
        return new ReactiveEntitySaveCommandImpl<>(execution, entity, execution.client().saveCommand(entity));
    }

    @Override
    public <R> CompletionStage<R> withConnection(
            ReactiveConnection connection, Function<ReactiveJSqlClient, CompletionStage<R>> work
    ) {
        Objects.requireNonNull(connection, "connection");
        Objects.requireNonNull(work, "work");
        return execution.manager().executeCancellable(connection, (c, cancelled) -> {
            var scope = new QueryExecution.Binding(c, cancelled);
            var bound = new QueryExecution(execution.client(), execution.manager(), execution.executor(), scope);
            try {
                return work.apply(new ReactiveJSqlClientImpl(bound)).whenComplete((value, error) -> scope.close());
            } catch (RuntimeException | Error failure) {
                scope.close();
                throw failure;
            }
        });
    }

    private final class Root<T extends TableProxy<?>> extends Selections<T> implements ReactiveMutableRootQuery<T> {

        Root(MutableRootQuery<T> query) {
            super(ReactiveJSqlClientImpl.this.execution, query);
        }

        @Override
        public Root<T> where(Predicate... predicates) {
            query.where(predicates);
            return this;
        }

        @Override
        public Root<T> orderBy(Order... orders) {
            query.orderBy(orders);
            return this;
        }

        @Override
        public Root<T> orderBy(Expression<?>... expressions) {
            query.orderBy(expressions);
            return this;
        }

        @Override
        public Root<T> orderBy(List<Order> orders) {
            query.orderBy(orders);
            return this;
        }

        @Override
        public Root<T> groupBy(Expression<?>... expressions) {
            query.groupBy(expressions);
            return this;
        }

        @Override
        public Root<T> having(Predicate... predicates) {
            query.having(predicates);
            return this;
        }

        @Override
        public CompletionStage<Boolean> exists() {
            var probe = query.select(Expression.constant(1)).limit(1);
            return execution.execute(probe, QueryRenderMode.WITHOUT_ROOT_SORTING, rows -> !rows.isEmpty());
        }

        @Override
        public <R> ReactiveConfigurableRootQuery<R> select(TupleMapper<R> mapper) {
            return new ConfiguredQuery<>(this, query.select(mapper));
        }
    }
}
