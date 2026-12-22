package io.github.flynndi.jimmer.reactive.testing;

import static org.junit.jupiter.api.Assertions.assertThrows;

import java.util.Map;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.Flow;

import org.junit.jupiter.api.Test;

class ReactiveApiParityTest {

    interface Query<T> {
        CompletionStage<T> fetchOne();

        Flow.Publisher<T> stream(int size);
    }

    interface Single<T> {
    }

    interface Many<T> {
    }

    interface Facade<T> {
        Single<T> fetchOne();

        Many<T> stream(int size);
    }

    interface WrongCardinality<T> {
        Single<T> fetchOne();

        Single<T> stream(int size);
    }

    interface WrongElement<T> {
        Single<T> fetchOne();

        Many<String> stream(int size);
    }

    interface WrongParameter<T> {
        Single<T> fetchOne();

        Many<T> stream(long size);
    }

    @Test
    void checksCardinalityElementTypeAndParametersIndependently() {
        ReactiveApiParity.verify(Map.of(Query.class, Facade.class), Single.class, Many.class);
        for (var mismatch : new Class<?>[] { WrongCardinality.class, WrongElement.class, WrongParameter.class }) {
            assertThrows(AssertionError.class,
                    () -> ReactiveApiParity.verify(Map.of(Query.class, mismatch), Single.class, Many.class), mismatch::getName);
        }
    }
}
