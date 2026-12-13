package io.github.flynndi.jimmer.reactive.spring.autoconfigure;

import static org.springframework.aot.hint.MemberCategory.*;

import java.util.HashSet;
import java.util.Set;

import org.babyfish.jimmer.meta.ImmutableType;
import org.babyfish.jimmer.sql.runtime.EntityManager;
import org.springframework.aot.hint.ReflectionHints;
import org.springframework.aot.hint.RuntimeHints;
import org.springframework.aot.hint.RuntimeHintsRegistrar;

/** Follow the same generated model conventions as the Quarkus native processor. */
final class JimmerRuntimeHints implements RuntimeHintsRegistrar {

    @Override
    public void registerHints(RuntimeHints hints, ClassLoader loader) {
        hints.resources().registerPattern("META-INF/jimmer/entities");
        hints.resources().registerPattern("META-INF/jimmer/code_generation");
        // The startup language guard looks up this optional interface by name.
        hints.reflection().registerTypeIfPresent(loader, JimmerReactiveAutoConfiguration.KOTLIN_CLIENT, b -> {
        });
        var seen = new HashSet<ImmutableType>();
        for (var type : EntityManager.fromResources(loader, null).getAllTypes(null)) {
            register(type, loader, hints.reflection(), seen);
        }
    }

    private static void register(ImmutableType type, ClassLoader loader, ReflectionHints hints, Set<ImmutableType> seen) {
        if (!seen.add(type))
            return;
        var model = type.getJavaClass();
        var name = model.getName();
        hints.registerType(model, INVOKE_DECLARED_METHODS);
        hints.registerTypeIfPresent(loader, name + "Draft", b -> {
        });
        hints.registerTypeIfPresent(loader, name + "Draft$Producer", ACCESS_DECLARED_FIELDS);
        hints.registerTypeIfPresent(loader, name + "Draft$$", ACCESS_DECLARED_FIELDS, INVOKE_DECLARED_METHODS);
        hints.registerTypeIfPresent(loader, name + "Draft$Producer$Implementor", INVOKE_DECLARED_METHODS);
        hints.registerTypeIfPresent(loader, name + "Draft$$$Implementor", INVOKE_DECLARED_METHODS);
        hints.registerTypeIfPresent(loader, name + "$DefaultImpls", INVOKE_DECLARED_METHODS);
        hints.registerTypeIfPresent(loader, name + "Table", ACCESS_DECLARED_FIELDS);
        hints.registerTypeIfPresent(loader, name + "TableEx", ACCESS_DECLARED_FIELDS, INVOKE_DECLARED_CONSTRUCTORS);
        type.getSuperTypes().forEach(parent -> register(parent, loader, hints, seen));
        for (var prop : type.getDeclaredProps().values()) {
            if (prop.getTargetType() != null)
                register(prop.getTargetType(), loader, hints, seen);
        }
    }
}
