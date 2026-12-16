package io.github.flynndi.jimmer.reactive.spring.autoconfigure;

import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.IOException;
import java.net.URL;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Collections;
import java.util.Enumeration;
import java.util.List;

import org.babyfish.jimmer.sql.model.Gender;
import org.babyfish.jimmer.sql.model.SysUser;
import org.babyfish.jimmer.sql.model.SysUserDraft;
import org.babyfish.jimmer.sql.model.SysUserTable;
import org.babyfish.jimmer.sql.model.hr.ConverterForIssue937;
import org.babyfish.jimmer.sql.model.hr.Department;
import org.babyfish.jimmer.sql.model.hr.Employee;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.springframework.aot.hint.MemberCategory;
import org.springframework.aot.hint.RuntimeHints;
import org.springframework.aot.hint.predicate.RuntimeHintsPredicates;

class JimmerRuntimeHintsTest {

    @Test
    void registersOnlyTheApplicationModelWithoutKotlinSql(@TempDir Path dir) throws IOException, NoSuchMethodException {
        var entities = "META-INF/jimmer/entities";
        var index = Files.write(dir.resolve("entities"), List.of(
                SysUser.class.getName(), Employee.class.getName(), Department.class.getName()));
        var loader = new ClassLoader(getClass().getClassLoader()) {
            @Override
            public Enumeration<URL> getResources(String name) throws IOException {
                return name.equals(entities) ? Collections.enumeration(List.of(index.toUri().toURL()))
                        : super.getResources(name);
            }
        };
        var hints = new RuntimeHints();
        new JimmerRuntimeHints().registerHints(hints, loader);
        var resources = RuntimeHintsPredicates.resource();
        assertTrue(resources.forResource(entities).test(hints));
        assertTrue(resources.forResource("META-INF/jimmer/code_generation").test(hints));
        var reflection = RuntimeHintsPredicates.reflection();
        assertTrue(reflection.onType(SysUser.class).test(hints));
        assertTrue(reflection.onType(SysUserDraft.Producer.class).test(hints));
        assertTrue(reflection.onType(SysUserDraft.Builder.class)
                .withMemberCategories(MemberCategory.INVOKE_DECLARED_CONSTRUCTORS, MemberCategory.INVOKE_DECLARED_METHODS)
                .test(hints));
        assertTrue(reflection.onType(SysUserTable.class).test(hints));
        assertTrue(reflection.onFieldAccess(Gender.class, "MALE").test(hints));
        assertTrue(reflection.onConstructorInvocation(ConverterForIssue937.class.getConstructor()).test(hints));
    }
}
