package io.github.flynndi.jimmer.reactive.spring.postgres;

import static org.junit.jupiter.api.Assertions.*;

import java.util.UUID;
import java.util.concurrent.atomic.AtomicInteger;

import org.aopalliance.intercept.MethodInterceptor;
import org.babyfish.jimmer.meta.ModelException;
import org.babyfish.jimmer.sql.ast.mutation.SaveMode;
import org.babyfish.jimmer.sql.meta.LogicalDeletedValueGenerator;
import org.babyfish.jimmer.sql.meta.UUIDIdGenerator;
import org.babyfish.jimmer.sql.meta.UserIdGenerator;
import org.babyfish.jimmer.sql.model.provider.ArchivableItem;
import org.babyfish.jimmer.sql.model.provider.GeneratedUuidItem;
import org.babyfish.jimmer.sql.model.provider.GeneratedUuidItemDraft;
import org.babyfish.jimmer.sql.runtime.EntityManager;
import org.junit.jupiter.api.Test;
import org.springframework.aop.framework.ProxyFactory;
import org.springframework.aop.support.AopUtils;

import io.github.flynndi.jimmer.reactive.ReactiveJSqlClient;
import io.github.flynndi.jimmer.reactive.di.ReactiveUserIdGeneratorProvider;
import io.github.flynndi.jimmer.reactive.spring.PostgresTestSupport;
import io.github.flynndi.jimmer.reactive.spring.ReactorJSqlClient;
import io.github.flynndi.jimmer.reactive.spring.SpringClientTestSupport;
import io.github.flynndi.jimmer.reactive.spring.model.idonly.Document;
import io.github.flynndi.jimmer.reactive.spring.model.idonly.DocumentDraft;
import io.github.flynndi.jimmer.reactive.spring.model.idonly.File;

class PostgresGeneratorProviderTest extends PostgresTestSupport {

    private record ItemIds(UUID id) implements UserIdGenerator<UUID> {
        @Override
        public UUID generate(Class<?> type) {
            return id;
        }
    }

    private record Stamp(long value) implements LogicalDeletedValueGenerator<Long> {
        @Override
        public Long generate() {
            return value;
        }
    }

    private static UserIdGenerator<?> advised(UserIdGenerator<?> target, AtomicInteger calls) {
        var proxy = new ProxyFactory(target);
        proxy.addAdvice((MethodInterceptor) invocation -> {
            if (invocation.getMethod().getName().equals("generate"))
                calls.incrementAndGet();
            return invocation.proceed();
        });
        var bean = proxy.getProxy();
        assertTrue(AopUtils.isJdkDynamicProxy(bean));
        return (UserIdGenerator<?>) bean;
    }

    @Test
    void resolvesGeneratorsByClassAndNameAndInvokesBothSpringProxies() {
        var calls = new AtomicInteger();
        var itemId = UUID.randomUUID();
        var documentId = UUID.randomUUID();
        try (var context = SpringClientTestSupport.context(factory, ctx -> {
            ctx.registerBean(EntityManager.class, () -> new EntityManager(
                    GeneratedUuidItem.class, ArchivableItem.class, Document.class, File.class));
            ctx.registerBean("itemIds", UserIdGenerator.class, () -> advised(new ItemIds(itemId), calls));
            ctx.registerBean("deletionStamp", Stamp.class, () -> new Stamp(73));
            ctx.registerBean("documentIds", UserIdGenerator.class, () -> advised(new UUIDIdGenerator() {
                @Override
                public UUID generate(Class<?> type) {
                    return documentId;
                }
            }, calls));
        })) {
            var sql = context.getBean(ReactorJSqlClient.class);
            await(db.sql("create table id_only_document(id uuid primary key, name text)").then());
            await(db.sql("create table generated_uuid_item(id uuid primary key, code text unique, value text)").then());
            await(db.sql("create table archivable_item(id bigint primary key, deleted bigint not null)").then());
            await(db.sql("insert into archivable_item values (1,0)").then());
            var document = DocumentDraft.$.produce(d -> d.setName("first"));
            var item = GeneratedUuidItemDraft.$.produce(d -> d.setCode("A").setValue("test"));
            assertEquals(documentId, await(sql.saveCommand(document).setMode(SaveMode.INSERT_ONLY).execute())
                    .getModifiedEntity().id());
            assertEquals(itemId, await(sql.saveCommand(item).setMode(SaveMode.INSERT_ONLY).execute())
                    .getModifiedEntity().id());
            assertEquals(2, calls.get());
            assertEquals(1, await(sql.deleteById(ArchivableItem.class, 1L)).getTotalAffectedRowCount());
            assertEquals(73L, await(db.sql("select deleted from archivable_item").mapValue(Long.class).one()));
        }
    }

    @Test
    void missingNamedBeanReportsTheReferenceAndAnApplicationProviderCanSupplyIt() {
        var item = GeneratedUuidItemDraft.$.produce(d -> d.setCode("A").setValue("test"));
        try (var context = SpringClientTestSupport.context(factory,
                ctx -> ctx.registerBean(EntityManager.class, () -> new EntityManager(GeneratedUuidItem.class)))) {
            var sql = context.getBean(ReactorJSqlClient.class);
            var error = assertThrows(ModelException.class, () -> await(sql.save(item)));
            assertTrue(error.getMessage().contains("itemIds"));
        }
        var id = UUID.randomUUID();
        try (var context = SpringClientTestSupport.context(factory, ctx -> {
            ctx.registerBean(EntityManager.class, () -> new EntityManager(GeneratedUuidItem.class));
            ctx.registerBean(ReactiveUserIdGeneratorProvider.class, () -> new ReactiveUserIdGeneratorProvider() {
                @Override
                public UserIdGenerator<?> get(String ref, ReactiveJSqlClient client) {
                    assertEquals("itemIds", ref);
                    return new ItemIds(id);
                }
            });
        })) {
            await(db.sql("create table generated_uuid_item(id uuid primary key, code text unique, value text)").then());
            var sql = context.getBean(ReactorJSqlClient.class);
            assertEquals(id, await(sql.save(item)).getModifiedEntity().id());
        }
    }
}
