package io.github.flynndi.jimmer.reactive.vertx;

import static io.github.flynndi.jimmer.reactive.vertx.PendingTreeConnection.row;
import static org.junit.jupiter.api.Assertions.*;

import java.util.List;
import java.util.concurrent.CompletionStage;

import org.babyfish.jimmer.sql.ast.Expression;
import org.babyfish.jimmer.sql.ast.tuple.*;
import org.babyfish.jimmer.sql.model.TreeNodeTable;
import org.junit.jupiter.api.Test;

import io.github.flynndi.jimmer.reactive.ReactiveJSqlClient;

class ReactiveTupleTest {

    private final PendingTreeConnection connection = new PendingTreeConnection();
    private final ReactiveJSqlClient client = PendingTreeConnection.client(connection);
    private final TreeNodeTable t = TreeNodeTable.$;

    @Test
    void twoColumnsKeepOrderAndNullPositions() {
        var root = client.createQuery(t);
        CompletionStage<List<Tuple2<Long, String>>> ids = root.select(t.id(), t.name()).execute();
        connection.reply(row(1L, "a"), row(2L, null));
        assertEquals(List.of(new Tuple2<>(1L, "a"), new Tuple2<>(2L, null)), ids.toCompletableFuture().resultNow());
        CompletionStage<List<Tuple2<String, Long>>> names = root.select(t.name(), t.id()).execute();
        connection.reply(row(null, 2L));
        assertEquals(new Tuple2<>(null, 2L), names.toCompletableFuture().resultNow().getFirst());
    }

    @Test
    void threeToFiveColumns() {
        var root = client.createQuery(t);
        var a = t.id();
        var b = t.name();
        var c = Expression.constant(3);
        var d = Expression.constant(4L);
        var e = Expression.constant("five");
        CompletionStage<List<Tuple3<Long, String, Integer>>> three = root.select(a, b, c).execute();
        connection.reply(row(1L, "b", 3));
        assertEquals(3, three.toCompletableFuture().resultNow().getFirst().get_3());
        CompletionStage<List<Tuple4<Long, String, Integer, Long>>> four = root.select(a, b, c, d).execute();
        connection.reply(row(1L, "b", 3, 4L));
        assertEquals(4L, four.toCompletableFuture().resultNow().getFirst().get_4());
        CompletionStage<List<Tuple5<Long, String, Integer, Long, String>>> five = root.select(a, b, c, d, e).execute();
        connection.reply(row(1L, "b", 3, 4L, "five"));
        assertEquals("five", five.toCompletableFuture().resultNow().getFirst().get_5());
    }

    @Test
    void sixToNineColumns() {
        var root = client.createQuery(t);
        var a = t.id();
        var b = t.name();
        var c = Expression.constant(3);
        var d = Expression.constant(4L);
        var e = Expression.constant("five");
        var f = Expression.constant(6);
        var g = Expression.constant(7L);
        var h = Expression.constant("eight");
        var i = Expression.constant(9);
        CompletionStage<List<Tuple6<Long, String, Integer, Long, String, Integer>>> six = root.select(a, b, c, d, e, f)
                .execute();
        connection.reply(row(1L, "b", 3, 4L, "five", 6));
        assertEquals(6, six.toCompletableFuture().resultNow().getFirst().get_6());
        CompletionStage<List<Tuple7<Long, String, Integer, Long, String, Integer, Long>>> seven = root
                .select(a, b, c, d, e, f, g).execute();
        connection.reply(row(1L, "b", 3, 4L, "five", 6, 7L));
        assertEquals(7L, seven.toCompletableFuture().resultNow().getFirst().get_7());
        CompletionStage<List<Tuple8<Long, String, Integer, Long, String, Integer, Long, String>>> eight = root
                .select(a, b, c, d, e, f, g, h).execute();
        connection.reply(row(1L, "b", 3, 4L, "five", 6, 7L, "eight"));
        assertEquals("eight", eight.toCompletableFuture().resultNow().getFirst().get_8());
        CompletionStage<List<Tuple9<Long, String, Integer, Long, String, Integer, Long, String, Integer>>> nine = root
                .select(a, b, c, d, e, f, g, h, i).execute();
        connection.reply(row(1L, "b", 3, 4L, "five", 6, 7L, "eight", 9));
        assertEquals(new Tuple9<>(1L, "b", 3, 4L, "five", 6, 7L, "eight", 9),
                nine.toCompletableFuture().resultNow().getFirst());
        assertEquals(4, connection.releases);
    }
}
