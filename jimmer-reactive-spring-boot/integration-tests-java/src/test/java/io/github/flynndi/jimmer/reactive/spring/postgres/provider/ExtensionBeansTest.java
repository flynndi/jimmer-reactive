package io.github.flynndi.jimmer.reactive.spring.postgres.provider;

import static org.babyfish.jimmer.sql.ast.mutation.SaveMode.INSERT_ONLY;
import static org.junit.jupiter.api.Assertions.*;

import java.util.ArrayList;
import java.util.List;

import org.aopalliance.intercept.MethodInterceptor;
import org.babyfish.jimmer.meta.ImmutableProp;
import org.babyfish.jimmer.sql.DraftInterceptor;
import org.babyfish.jimmer.sql.DraftPreProcessor;
import org.babyfish.jimmer.sql.filter.Filter;
import org.babyfish.jimmer.sql.filter.FilterArgs;
import org.babyfish.jimmer.sql.model.SysUser;
import org.babyfish.jimmer.sql.model.SysUserDraft;
import org.babyfish.jimmer.sql.model.SysUserProps;
import org.babyfish.jimmer.sql.model.SysUserTable;
import org.babyfish.jimmer.sql.runtime.EntityManager;
import org.babyfish.jimmer.sql.runtime.ScalarProvider;
import org.junit.jupiter.api.Test;
import org.springframework.aop.framework.ProxyFactory;

import io.github.flynndi.jimmer.reactive.UniqueConstraintViolation;
import io.github.flynndi.jimmer.reactive.runtime.ReactiveExceptionTranslator;
import io.github.flynndi.jimmer.reactive.spring.PostgresTestSupport;
import io.github.flynndi.jimmer.reactive.spring.ReactorJSqlClient;
import io.github.flynndi.jimmer.reactive.spring.SpringContextTestSupport;

class ExtensionBeansTest extends PostgresTestSupport {

    private static class Accounts implements ScalarProvider<String, String> {
        @Override
        public List<ImmutableProp> getHandledProps() {
            return List.of(SysUserProps.ACCOUNT.unwrap());
        }

        @Override
        public String toSql(String value) {
            return "prefix-" + value;
        }

        @Override
        public String toScalar(String value) {
            return value.substring(7);
        }
    }

    private static class Visible implements Filter<SysUserProps> {
        @Override
        public void filter(FilterArgs<SysUserProps> args) {
            args.where(args.getTable().id().eq(1L));
        }
    }

    private static class Prepare implements DraftPreProcessor<SysUserDraft> {
        @Override
        public void beforeSave(SysUserDraft draft) {
            draft.setDescription("prepared");
        }
    }

    private static class Audit implements DraftInterceptor<SysUser, SysUserDraft> {
        @Override
        public void beforeSave(SysUserDraft draft, SysUser original) {
            draft.setDescription(draft.description() + "-audited");
        }
    }

    private static class Translate implements ReactiveExceptionTranslator<UniqueConstraintViolation> {
        @Override
        public Exception translate(UniqueConstraintViolation ex, Args args) {
            return new IllegalArgumentException("duplicate account", ex);
        }
    }

    private final List<String> invocations = new ArrayList<>();

    private <T> T advised(Class<T> api, T target) {
        var factory = new ProxyFactory(target);
        factory.addAdvice((MethodInterceptor) invocation -> {
            invocations.add(api.getSimpleName() + "." + invocation.getMethod().getName());
            return invocation.proceed();
        });
        return api.cast(factory.getProxy());
    }

    @Test
    void usesPropertyProvidersOnWritesAndPredicatesAndKeepsFilterAdvice() {
        var accounts = new Accounts();
        try (var ctx = SpringContextTestSupport.context(factory, c -> {
            c.registerBean(EntityManager.class, () -> new EntityManager(SysUser.class));
            c.registerBean("accounts", ScalarProvider.class, () -> accounts);
            c.registerBean("sameProvider", ScalarProvider.class, () -> accounts);
            c.registerBean(Filter.class, () -> advised(Filter.class, new Visible()));
        })) {
            var sql = ctx.getBean(ReactorJSqlClient.class);
            await(sql.save(user(1L)));
            await(sql.save(user(2L)));
            assertEquals("prefix-user1", await(db.sql("select account from sys_user where id=1").mapValue(String.class).one()));
            var t = SysUserTable.$;
            assertEquals(List.of("user1"), await(sql.createQuery(t)
                    .where(t.account().in(List.of("user1", "user2"))).select(t.account()).execute()));
            assertTrue(invocations.contains("Filter.filter"));
        }
    }

    @Test
    void infersDraftAndExceptionTypesFromTargetsButInvokesTheProxies() {
        try (var ctx = SpringContextTestSupport.context(factory, c -> {
            c.registerBean(EntityManager.class, () -> new EntityManager(SysUser.class));
            c.registerBean(DraftPreProcessor.class, () -> advised(DraftPreProcessor.class, new Prepare()));
            c.registerBean(DraftInterceptor.class, () -> advised(DraftInterceptor.class, new Audit()));
            c.registerBean(ReactiveExceptionTranslator.class,
                    () -> advised(ReactiveExceptionTranslator.class, new Translate()));
        })) {
            var command = ctx.getBean(ReactorJSqlClient.class).saveCommand(user(1L)).setMode(INSERT_ONLY);
            var save = command.execute();
            await(save);
            assertEquals("prepared-audited", await(db.sql("select description from sys_user").mapValue(String.class).one()));
            var duplicate = assertThrows(IllegalArgumentException.class, () -> await(save));
            assertEquals("duplicate account", duplicate.getMessage());
            assertTrue(invocations.containsAll(List.of("DraftPreProcessor.beforeSave",
                    "DraftInterceptor.beforeSaveAll", "ReactiveExceptionTranslator.translate")), invocations::toString);
        }
    }
}
