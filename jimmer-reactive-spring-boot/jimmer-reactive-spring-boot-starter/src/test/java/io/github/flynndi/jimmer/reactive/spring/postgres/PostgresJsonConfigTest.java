package io.github.flynndi.jimmer.reactive.spring.postgres;

import static org.junit.jupiter.api.Assertions.*;

import java.util.List;
import java.util.function.Consumer;

import org.babyfish.jimmer.jackson.codec.JsonCodec;
import org.babyfish.jimmer.jackson.v2.ImmutableModuleV2;
import org.babyfish.jimmer.jackson.v3.ImmutableModuleV3;
import org.babyfish.jimmer.jackson.v3.JsonCodecV3;
import org.babyfish.jimmer.sql.ast.mutation.SaveMode;
import org.babyfish.jimmer.sql.model.json.Medicine;
import org.babyfish.jimmer.sql.model.json.MedicineDraft;
import org.babyfish.jimmer.sql.runtime.EntityManager;
import org.junit.jupiter.api.Test;
import org.springframework.context.annotation.AnnotationConfigApplicationContext;

import com.fasterxml.jackson.databind.ObjectMapper;

import io.github.flynndi.jimmer.reactive.spring.PostgresTestSupport;
import io.github.flynndi.jimmer.reactive.spring.ReactorJSqlClient;
import io.github.flynndi.jimmer.reactive.spring.support.SpringClientTestSupport;
import tools.jackson.databind.PropertyNamingStrategies;
import tools.jackson.databind.json.JsonMapper;

class PostgresJsonConfigTest extends PostgresTestSupport {

    @Test
    void usesJacksonTwoWithoutRegisteringModulesOnTheApplicationMapper() {
        var mapper = new ObjectMapper().setPropertyNamingStrategy(
                com.fasterxml.jackson.databind.PropertyNamingStrategies.UPPER_CAMEL_CASE);
        roundTrip(ctx -> ctx.registerBean(ObjectMapper.class, () -> mapper), "Name");
        assertFalse(mapper.getRegisteredModuleIds().contains(ImmutableModuleV2.MODULE_ID));
    }

    @Test
    void prefersJacksonThreeAndDoesNotResolveTheOtherMapper() {
        var mapper = JsonMapper.builder().propertyNamingStrategy(PropertyNamingStrategies.UPPER_SNAKE_CASE).build();
        roundTrip(ctx -> {
            ctx.registerBean(JsonMapper.class, () -> mapper);
            ctx.registerBean(ObjectMapper.class, () -> {
                throw new AssertionError();
            }, bd -> bd.setLazyInit(true));
        }, "NAME");
        assertTrue(mapper.registeredModules().stream()
                .noneMatch(m -> ImmutableModuleV3.MODULE_ID.equals(m.getRegistrationId())));
    }

    @Test
    void explicitCodecBypassesMapperDiscovery() {
        roundTrip(ctx -> {
            var mapper = JsonMapper.builder().propertyNamingStrategy(PropertyNamingStrategies.UPPER_CAMEL_CASE).build();
            ctx.registerBean(JsonCodec.class, () -> new JsonCodecV3(mapper));
            ctx.registerBean(JsonMapper.class, () -> {
                throw new AssertionError();
            }, bd -> bd.setLazyInit(true));
        }, "Name");
    }

    @Test
    void leavesCodecDetectionToTheCoreWhenNoMapperIsRegistered() {
        roundTrip(ctx -> {
        }, "name");
    }

    private void roundTrip(Consumer<AnnotationConfigApplicationContext> beans, String key) {
        await(db.sql("create table medicine(id bigint primary key, tags jsonb not null)").then());
        try (var context = SpringClientTestSupport.context(factory, ctx -> {
            ctx.registerBean(EntityManager.class, () -> new EntityManager(Medicine.class));
            beans.accept(ctx);
        })) {
            var client = context.getBean(ReactorJSqlClient.class);
            var tags = List.of(new Medicine.Tag("Jimmer", "test"));
            var medicine = MedicineDraft.$.produce(d -> d.setId(1L).setTags(tags));
            await(client.saveCommand(medicine).setMode(SaveMode.INSERT_ONLY).execute());
            assertEquals("Jimmer", await(db.sql("select tags -> 0 ->> cast(:key as text) from medicine")
                    .bind("key", key).mapValue(String.class).one()));
            assertEquals(tags, await(client.findById(Medicine.class, 1L)).tags());
        }
    }
}
