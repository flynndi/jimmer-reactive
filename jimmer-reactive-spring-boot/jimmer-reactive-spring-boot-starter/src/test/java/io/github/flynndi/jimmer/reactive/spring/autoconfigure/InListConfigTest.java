package io.github.flynndi.jimmer.reactive.spring.autoconfigure;

import static org.junit.jupiter.api.Assertions.*;

import java.util.List;

import org.babyfish.jimmer.sql.dialect.SqlServerDialect;
import org.babyfish.jimmer.sql.model.TreeNode;
import org.babyfish.jimmer.sql.model.TreeNodeTable;
import org.babyfish.jimmer.sql.model.embedded.*;
import org.babyfish.jimmer.sql.runtime.EntityManager;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import io.github.flynndi.jimmer.reactive.spring.ReactorJSqlClient;
import io.github.flynndi.jimmer.reactive.spring.support.ProbeConnectionFactory;
import io.github.flynndi.jimmer.reactive.spring.support.RecordingConnection;
import io.github.flynndi.jimmer.reactive.spring.support.SpringClientTestSupport;
import reactor.test.StepVerifier;

class InListConfigTest {

    @ParameterizedTest
    @ValueSource(booleans = { true, false })
    void scalarAndExpandedPaddingAreIndependentOnDialectsWithoutTupleIn(boolean scalar) {
        var factory = new ProbeConnectionFactory();
        try (var context = SpringClientTestSupport.context(factory,
                beans -> beans.registerBean(EntityManager.class,
                        () -> new EntityManager(TreeNode.class, Order.class, OrderItem.class, Product.class)),
                "dialect", SqlServerDialect.class.getName(),
                "in-list-padding-enabled", Boolean.toString(scalar),
                "expanded-in-list-padding-enabled", Boolean.toString(!scalar))) {
            var client = context.getBean(ReactorJSqlClient.class);
            var connection = new RecordingConnection();
            connection.reply(1L);
            connection.reply("order");
            var node = TreeNodeTable.$;
            var order = OrderTable.$;
            var ids = List.of(
                    OrderIdDraft.$.produce(d -> d.setX("a").setY("1")),
                    OrderIdDraft.$.produce(d -> d.setX("b").setY("2")),
                    OrderIdDraft.$.produce(d -> d.setX("c").setY("3")));
            StepVerifier
                    .create(client.withConnection(connection,
                            bound -> bound.createQuery(node).where(node.id().in(List.of(1L, 2L, 3L))).select(node.id())
                                    .execute()
                                    .then(bound.createQuery(order).where(order.id().in(ids)).select(order.name()).execute())))
                    .expectNext(List.of("order")).verifyComplete();

            assertEquals(scalar ? List.of(1L, 2L, 3L, 3L) : List.of(1L, 2L, 3L), connection.bindings.getFirst());
            assertTrue(connection.statements.getLast().contains(" or "), connection.statements::toString);
            assertEquals(scalar ? List.of("a", "1", "b", "2", "c", "3")
                    : List.of("a", "1", "b", "2", "c", "3", "c", "3"), connection.bindings.getLast());
        }
    }
}
