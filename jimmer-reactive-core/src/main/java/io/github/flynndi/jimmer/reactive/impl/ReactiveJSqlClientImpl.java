package io.github.flynndi.jimmer.reactive.impl;

import io.github.flynndi.jimmer.reactive.*;
import org.babyfish.jimmer.sql.ast.Expression;
import org.babyfish.jimmer.sql.ast.Predicate;
import org.babyfish.jimmer.sql.ast.Selection;
import org.babyfish.jimmer.sql.ast.impl.query.QueryRenderMode;
import org.babyfish.jimmer.sql.ast.query.ConfigurableRootQuery;
import org.babyfish.jimmer.sql.ast.query.MutableRootQuery;
import org.babyfish.jimmer.sql.ast.query.MutableSubQuery;
import org.babyfish.jimmer.sql.ast.query.Order;
import org.babyfish.jimmer.sql.ast.table.spi.TableProxy;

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

    private final class Root<T extends TableProxy<?>> implements ReactiveMutableRootQuery<T> {

        private final MutableRootQuery<T> query;

        Root(MutableRootQuery<T> query) {
            this.query = query;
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
        public CompletionStage<Boolean> exists() {
            var probe = query.select(Expression.constant(1)).limit(1);
            return execution.execute(probe, QueryRenderMode.WITHOUT_ROOT_SORTING)
                    .thenApply(rows -> !rows.isEmpty());
        }

        @Override
        public <R> ReactiveConfigurableRootQuery<R> select(Selection<R> selection) {
            return new Selected<>(query.select(selection));
        }
    }

    private final class Selected<R> implements ReactiveConfigurableRootQuery<R> {

        private final ConfigurableRootQuery<?, R> query;

        Selected(ConfigurableRootQuery<?, R> query) {
            this.query = query;
        }

        @Override
        public Selected<R> limit(int limit) {
            return new Selected<>(query.limit(limit));
        }

        @Override
        public Selected<R> offset(long offset) {
            return new Selected<>(query.offset(offset));
        }

        @Override
        public Selected<R> limit(int limit, long offset) {
            return new Selected<>(query.limit(limit, offset));
        }

        @Override
        public CompletionStage<List<R>> execute() {
            return execution.execute(query);
        }
    }
}
