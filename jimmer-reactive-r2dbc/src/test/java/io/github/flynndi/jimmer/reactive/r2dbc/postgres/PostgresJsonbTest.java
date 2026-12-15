package io.github.flynndi.jimmer.reactive.r2dbc.postgres;

import static org.junit.jupiter.api.Assertions.*;

import java.util.Arrays;
import java.util.List;
import java.util.Map;

import org.babyfish.jimmer.sql.ast.mutation.SaveMode;
import org.babyfish.jimmer.sql.model.*;
import org.babyfish.jimmer.sql.model.pg.*;
import org.babyfish.jimmer.sql.runtime.ScalarProvider;
import org.junit.jupiter.api.Test;

class PostgresJsonbTest extends PostgresTestSupport {

    @Test
    void serializedPropertiesUseTheConfiguredCodecAndDriverJsonb() throws Exception {
        assertThrows(ClassNotFoundException.class, () -> Class.forName("org.postgresql.util.PGobject"));
        await(db.update("create temporary table pg_json_wrapper(id bigint primary key, json_1 jsonb, json_5 jsonb)",
                List.of()));
        var client = clientBuilder(JsonWrapper.class).build();
        var input = JsonWrapperDraft.$.produce(d -> d.setId(1L).setPoint(new Point(3, 4))
                .setComplexMap(Map.of("outer", Map.of("label", "中文?"))));
        await(client.saveCommand(input).setMode(SaveMode.INSERT_ONLY).execute());
        var result = await(client.findById(JsonWrapperFetcher.$.point().complexMap(), 1L));
        assertEquals(input.point(), result.point());
        assertEquals(input.complexMap(), result.complexMap());
        var row = await(db.select("select json_5 ? $1, json_5 -> $1 ->> 'label' from pg_temp.pg_json_wrapper",
                List.of("outer"))).rows().getFirst();
        assertEquals(true, row.get(0));
        assertEquals("中文?", row.get(1));
    }

    @Test
    void distinguishesSqlNullJsonNullAndTheStringNull() throws Exception {
        await(db.update("create temporary table sys_user(id bigint primary key, description jsonb)", List.of()));
        var client = clientBuilder(SysUser.class)
                .setScalarProvider(SysUserProps.DESCRIPTION, new ScalarProvider<String, String>() {
                    @Override
                    public boolean isJsonScalar() {
                        return true;
                    }

                    @Override
                    public String toSql(String value) {
                        return value;
                    }

                    @Override
                    public String toScalar(String value) {
                        return value;
                    }
                }).build();
        var values = Arrays.asList("null", "\"null\"", null);
        for (int i = 0; i < values.size(); i++) {
            long id = i + 1;
            String value = values.get(i);
            var input = SysUserDraft.$.produce(d -> d.setId(id).setDescription(value));
            await(client.saveCommand(input).setMode(SaveMode.INSERT_ONLY).execute());
            assertEquals(value, await(client.findById(SysUserFetcher.$.description(), id)).description());
        }
        var t = SysUserTable.$;
        assertEquals(3L, await(client.createQuery(t).where(t.description().isNull()).select(t.id()).fetchOne()));
        assertEquals(List.of(1L, 2L), await(client.createQuery(t)
                .where(t.description().in(List.of("null", "\"null\""))).orderBy(t.id()).select(t.id()).execute()));
    }
}
