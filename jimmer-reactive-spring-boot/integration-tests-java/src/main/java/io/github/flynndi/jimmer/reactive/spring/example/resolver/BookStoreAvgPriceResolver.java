package io.github.flynndi.jimmer.reactive.spring.example.resolver;

import java.math.BigDecimal;
import java.util.Collection;
import java.util.Map;
import java.util.concurrent.CompletionStage;
import java.util.stream.Collectors;

import org.babyfish.jimmer.sql.ast.tuple.Tuple2;
import org.springframework.stereotype.Component;

import io.github.flynndi.jimmer.reactive.ReactiveJSqlClient;
import io.github.flynndi.jimmer.reactive.ReactiveTransientResolver;
import io.github.flynndi.jimmer.reactive.spring.example.entity.BookTable;

@Component
public class BookStoreAvgPriceResolver implements ReactiveTransientResolver<Long, BigDecimal> {
    @Override
    public CompletionStage<Map<Long, BigDecimal>> resolve(Collection<Long> ids, ReactiveJSqlClient sql) {
        var book = BookTable.$;
        return sql.createQuery(book).where(book.storeId().in(ids)).groupBy(book.storeId())
                .select(book.storeId(), book.price().avgAsDecimal()).execute()
                .thenApply(rows -> rows.stream().collect(Collectors.toMap(Tuple2::get_1, Tuple2::get_2)));
    }

    @Override
    public BigDecimal getDefaultValue() {
        return BigDecimal.ZERO;
    }
}
