package org.babyfish.jimmer.sql.ast.impl.query;

import com.fasterxml.jackson.core.JsonParser;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.SerializationFeature;
import io.github.flynndi.jimmer.reactive.ReactiveJSqlClient;
import org.babyfish.jimmer.jackson.v2.JsonCodecV2;
import org.babyfish.jimmer.sql.common.SqlTestClients;
import org.babyfish.jimmer.sql.model.ld.validate.InstantEntity;
import org.babyfish.jimmer.sql.model.ld.validate.InstantEntityTable;
import org.babyfish.jimmer.sql.model.pg.JsonWrapper;
import org.babyfish.jimmer.sql.model.pg.Point;
import org.babyfish.jimmer.sql.model.placeholders.Player;
import org.babyfish.jimmer.sql.model.placeholders.PlayerTable;
import org.babyfish.jimmer.sql.model.placeholders.Team;
import org.babyfish.jimmer.sql.runtime.DefaultDatabaseNamingStrategy;
import org.babyfish.jimmer.sql.runtime.EntityManager;
import org.babyfish.jimmer.sql.runtime.LogicalDeletedBehavior;
import org.babyfish.jimmer.sql.runtime.ScalarProvider;
import org.junit.jupiter.api.Test;

import java.util.Map;

import static org.junit.jupiter.api.Assertions.*;

class ClientMetadataStrategiesTest {

    @Test
    void resolvesExplicitMetadataAndNamesImplicitColumnsIndependently() {
        var names = Map.of("${schema}", "game", "${tables.player}", "players",
                "${columns.player.name}", "display_name", "${columns.player.teamId}", "team_fk");
        var client = SqlTestClients.forPlanning(ReactiveJSqlClient.newBuilder()
                .setEntityManager(new EntityManager(Player.class, Team.class))
                .setDatabaseNamingStrategy(DefaultDatabaseNamingStrategy.LOWER_CASE)
                .setMetaStringResolver(value -> names.getOrDefault(value, value)));
        var player = PlayerTable.$;
        var plan = QueryPlan.prepare(MutableRootQueryImpl.forTable(client, player).select(player.id(), player.name()));
        assertEquals("select tb_1_.id, tb_1_.display_name from game.players tb_1_", plan.sql());
    }

    @Test
    void logicalDeleteSettingControlsTheQueryPredicate() {
        var table = InstantEntityTable.$;
        for (var behavior : LogicalDeletedBehavior.values()) {
            var client = SqlTestClients.forPlanning(ReactiveJSqlClient.newBuilder()
                    .setEntityManager(new EntityManager(InstantEntity.class)).setLogicalDeletedBehavior(behavior));
            var plan = QueryPlan.prepare(MutableRootQueryImpl.forTable(client, table).select(table.id()));
            String predicate = switch (behavior) {
                case DEFAULT -> " where tb_1_.DELETED_TIME is null";
                case REVERSED -> " where tb_1_.DELETED_TIME is not null";
                case IGNORED -> "";
            };
            assertEquals("select tb_1_.ID from INSTANT_ENTITY tb_1_" + predicate, plan.sql());
        }
    }

    @Test
    void usesTheClientJsonCodecForBothDirectionsOfSerializedValues() throws Exception {
        var codec = new JsonCodecV2(new ObjectMapper().enable(SerializationFeature.INDENT_OUTPUT)
                .enable(JsonParser.Feature.ALLOW_UNQUOTED_FIELD_NAMES));
        var client = SqlTestClients.forPlanning(ReactiveJSqlClient.newBuilder()
                .setEntityManager(new EntityManager(JsonWrapper.class)).setJsonCodec(codec));
        ScalarProvider<Point, String> provider = client.getScalarProvider(Point.class);
        var point = new Point(2, 3);
        assertEquals(codec.writer().writeAsString(point), provider.toSql(point));
        assertEquals(point, provider.toScalar("{_x: 2, _y: 3}"));
    }
}
