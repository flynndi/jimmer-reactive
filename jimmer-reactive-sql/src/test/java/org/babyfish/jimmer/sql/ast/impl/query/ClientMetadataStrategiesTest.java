package org.babyfish.jimmer.sql.ast.impl.query;

import static org.junit.jupiter.api.Assertions.*;

import java.util.List;
import java.util.Map;

import org.babyfish.jimmer.jackson.v2.JsonCodecV2;
import org.babyfish.jimmer.sql.common.SqlTestClients;
import org.babyfish.jimmer.sql.model.pg.JsonWrapper;
import org.babyfish.jimmer.sql.model.pg.JsonWrapperProps;
import org.babyfish.jimmer.sql.model.pg.Point;
import org.babyfish.jimmer.sql.model.placeholders.Player;
import org.babyfish.jimmer.sql.model.placeholders.PlayerTable;
import org.babyfish.jimmer.sql.model.placeholders.Team;
import org.babyfish.jimmer.sql.runtime.DefaultDatabaseNamingStrategy;
import org.babyfish.jimmer.sql.runtime.EntityManager;
import org.babyfish.jimmer.sql.runtime.LogicalDeletedBehavior;
import org.babyfish.jimmer.sql.runtime.ScalarProvider;
import org.junit.jupiter.api.Test;

import com.fasterxml.jackson.core.JsonParser;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.SerializationFeature;

import io.github.flynndi.jimmer.reactive.ReactiveJSqlClient;
import io.github.flynndi.jimmer.reactive.model.arrays.ArrayModel;
import io.github.flynndi.jimmer.reactive.model.arrays.ArrayModelProps;
import io.github.flynndi.jimmer.reactive.model.ld.validate.InstantEntity;
import io.github.flynndi.jimmer.reactive.model.ld.validate.InstantEntityTable;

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
    void reportsConflictingFactoriesForTheSameProperty() {
        var prop = ArrayModelProps.ID.unwrap();
        var builder = ReactiveJSqlClient.newBuilder()
                .setEntityManager(new EntityManager(ArrayModel.class))
                .addPropScalarProviderFactory(p -> prop.equals(p) ? ScalarProvider.uuidByString() : null)
                .addPropScalarProviderFactory(p -> prop.equals(p) ? ScalarProvider.uuidByByteArray() : null);
        var failure = assertThrows(IllegalStateException.class,
                () -> SqlTestClients.forPlanning(builder).getScalarProvider(prop));
        assertTrue(failure.getMessage().contains("Conflict PropScalarProviderFactories"));
        assertTrue(failure.getMessage().contains(prop.toString()));
    }

    @Test
    void selectsCodecsForSerializedTypesAndGenericProperties() throws Exception {
        var compact = new JsonCodecV2(new ObjectMapper());
        var typeCodec = new JsonCodecV2(new ObjectMapper().enable(JsonParser.Feature.ALLOW_UNQUOTED_FIELD_NAMES));
        var propertyCodec = new JsonCodecV2(new ObjectMapper().enable(JsonParser.Feature.ALLOW_SINGLE_QUOTES));
        var pretty = new JsonCodecV2(new ObjectMapper().enable(SerializationFeature.INDENT_OUTPUT));
        var builder = ReactiveJSqlClient.newBuilder()
                .setEntityManager(new EntityManager(JsonWrapper.class))
                .setJsonCodec(compact)
                .setDefaultSerializedTypeJsonCodec(pretty)
                .setSerializedTypeJsonCodec(Point.class, typeCodec)
                .setSerializedTypeJsonCodec(List.class, pretty)
                .setSerializedPropJsonCodec(JsonWrapperProps.COMPLEX_LIST, propertyCodec);
        var client = SqlTestClients.forPlanning(builder);
        var fallback = SqlTestClients.forPlanning(builder
                .setSerializedTypeJsonCodec(Point.class, null)
                .setSerializedPropJsonCodec(JsonWrapperProps.COMPLEX_LIST.unwrap(), null));
        ScalarProvider<Point, String> points = client.getScalarProvider(JsonWrapperProps.POINT.unwrap());
        var point = new Point(2, 3);
        assertEquals(point, points.toScalar("{_x:2,_y:3}"));
        assertEquals(typeCodec.writer().writeAsString(point), points.toSql(point));
        ScalarProvider<List<List<String>>, String> lists = client.getScalarProvider(JsonWrapperProps.COMPLEX_LIST.unwrap());
        var values = List.of(List.of("one", "2"));
        assertEquals(values, lists.toScalar("[['one',2]]"));
        assertEquals(propertyCodec.writer().writeAsString(values), lists.toSql(values));
        assertEquals(pretty.writer().writeAsString(point), fallback.getScalarProvider(Point.class).toSql(point));
        assertEquals(pretty.writer().writeAsString(values),
                fallback.getScalarProvider(JsonWrapperProps.COMPLEX_LIST.unwrap()).toSql(values));
        assertThrows(IllegalArgumentException.class, () -> builder.setSerializedPropJsonCodec(JsonWrapperProps.ID, pretty));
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
