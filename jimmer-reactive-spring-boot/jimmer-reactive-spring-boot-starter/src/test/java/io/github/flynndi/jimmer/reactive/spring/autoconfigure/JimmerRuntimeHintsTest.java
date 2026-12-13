package io.github.flynndi.jimmer.reactive.spring.autoconfigure;

import org.babyfish.jimmer.sql.model.SysUser;
import org.babyfish.jimmer.sql.model.SysUserDraft;
import org.babyfish.jimmer.sql.model.SysUserTable;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.springframework.aot.hint.RuntimeHints;
import org.springframework.aot.hint.predicate.RuntimeHintsPredicates;

import java.io.IOException;
import java.net.URL;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Collections;
import java.util.Enumeration;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertTrue;

class JimmerRuntimeHintsTest {

    @Test
    void registersOnlyTheApplicationModelWithoutKotlinSql(@TempDir Path dir) throws IOException {
        var entities = "META-INF/jimmer/entities";
        var index = Files.writeString(dir.resolve("entities"), SysUser.class.getName());
        var loader = new ClassLoader(getClass().getClassLoader()) {
            @Override
            public Enumeration<URL> getResources(String name) throws IOException {
                return name.equals(entities) ? Collections.enumeration(List.of(index.toUri().toURL())) :
                        super.getResources(name);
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
        assertTrue(reflection.onType(SysUserTable.class).test(hints));
    }
}
