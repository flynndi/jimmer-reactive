package io.github.flynndi.jimmer.reactive.vertx;

import io.github.flynndi.jimmer.reactive.vertx.model.save.DissociationChild;
import io.github.flynndi.jimmer.reactive.vertx.model.save.DissociationParent;
import io.github.flynndi.jimmer.reactive.vertx.model.save.DissociationParentDraft;
import io.vertx.sqlclient.SqlConnection;
import org.babyfish.jimmer.sql.ast.mutation.AssociatedSaveMode;
import org.babyfish.jimmer.sql.ast.mutation.SaveMode;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import java.util.List;
import java.util.Locale;

import static org.junit.jupiter.api.Assertions.*;

class PostgresDissociationDeleteTest extends PostgresSaveSupport {

    private record Child(long id, boolean deleted) {}

    @ParameterizedTest(name = "logical={0}, real FK={1}, join count={2}, rollback={3}")
    @CsvSource({
            "true,  true,  2, false",
            "true,  true,  0, true",
            "false, true,  0, false",
            "false, true,  2, true",
            "false, false, 2, false"
    })
    void replacesLeafChildrenInTheCallersTransaction(boolean logical, boolean realFk, int joinCount,
                                                      boolean rollback) throws Exception {
        await(observer.query("create table dissociation_parent(id bigint primary key, name text)").execute());
        await(observer.query("create table dissociation_child(id bigint primary key, deleted boolean not null, " +
                "parent_id bigint" + (realFk ? " references dissociation_parent" : "") + ")").execute());
        await(observer.query("insert into dissociation_parent values (1,'first'),(2,'other')").execute());
        await(observer.query("insert into dissociation_child values (10,false,1),(11,true,1),(12,false,2)").execute());
        var original = List.of(new Child(10, false), new Child(11, true), new Child(12, false));
        var expected = logical || !realFk ? List.of(new Child(10, true), new Child(11, true), new Child(12, false))
                : List.of(new Child(12, false));
        var client = clientBuilder(true, DissociationParent.class, DissociationChild.class)
                .setDissociationLogicalDeleteEnabled(logical)
                .setForeignKeyEnabledByDefault(realFk)
                .setMaxCommandJoinCount(joinCount)
                .build();
        var replacement = DissociationParentDraft.$.produce(it -> it.setId(1L).setName("changed").setChildren(List.of()));
        var connection = await(pool.getConnection());
        try {
            var tx = await(connection.begin());
            var saved = await(client.withConnection(new VertxReactiveConnection(connection), bound ->
                    bound.save(replacement, SaveMode.UPDATE_ONLY, AssociatedSaveMode.REPLACE)));
            assertEquals(logical || !realFk ? 1 : 2, saved.getAffectedRowCount(DissociationChild.class));
            assertEquals(expected, children(connection));
            assertEquals(original, children(observer));
            boolean selectedChildIds = statements.stream()
                    .map(sql -> sql.toLowerCase(Locale.ROOT))
                    .anyMatch(sql -> sql.startsWith("select") && sql.contains("from dissociation_child"));
            assertEquals(joinCount == 0, selectedChildIds, statements::toString);
            await(rollback ? tx.rollback() : tx.commit());
        } finally {
            await(connection.close());
        }
        assertEquals(rollback ? original : expected, children(observer));
    }

    private static List<Child> children(SqlConnection connection) throws Exception {
        var rows = await(connection.query("select id, deleted from dissociation_child order by id").execute());
        return rows.stream().map(row -> new Child(row.getLong(0), row.getBoolean(1))).toList();
    }
}
