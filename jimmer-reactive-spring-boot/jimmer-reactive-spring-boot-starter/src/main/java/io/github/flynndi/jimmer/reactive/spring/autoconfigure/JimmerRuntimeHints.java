package io.github.flynndi.jimmer.reactive.spring.autoconfigure;

import static org.springframework.aot.hint.MemberCategory.*;

import java.util.HashSet;
import java.util.List;
import java.util.Set;

import org.babyfish.jimmer.jackson.JsonConverter;
import org.babyfish.jimmer.meta.ImmutableType;
import org.babyfish.jimmer.sql.runtime.EntityManager;
import org.springframework.aot.hint.ExecutableMode;
import org.springframework.aot.hint.ReflectionHints;
import org.springframework.aot.hint.RuntimeHints;
import org.springframework.aot.hint.RuntimeHintsRegistrar;
import org.springframework.core.annotation.MergedAnnotations;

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
        // Jackson deserializes immutable models through the generated APT/KSP builder.
        hints.registerTypeIfPresent(loader, name + "Draft$Builder", INVOKE_DECLARED_CONSTRUCTORS, INVOKE_DECLARED_METHODS);
        hints.registerTypeIfPresent(loader, name + "Draft$Producer", ACCESS_DECLARED_FIELDS);
        hints.registerTypeIfPresent(loader, name + "Draft$$", ACCESS_DECLARED_FIELDS, INVOKE_DECLARED_METHODS);
        hints.registerTypeIfPresent(loader, name + "Draft$Producer$Implementor", INVOKE_DECLARED_METHODS);
        hints.registerTypeIfPresent(loader, name + "Draft$$$Implementor", INVOKE_DECLARED_METHODS);
        hints.registerTypeIfPresent(loader, name + "$DefaultImpls", INVOKE_DECLARED_METHODS);
        hints.registerTypeIfPresent(loader, name + "Table", ACCESS_DECLARED_FIELDS);
        hints.registerTypeIfPresent(loader, name + "TableEx", ACCESS_DECLARED_FIELDS, INVOKE_DECLARED_CONSTRUCTORS);
        type.getSuperTypes().forEach(parent -> register(parent, loader, hints, seen));
        for (var prop : type.getDeclaredProps().values()) {
            // ScalarProviderManager reads @EnumItem from constants, including array and list elements.
            var element = prop.getReturnClass().isArray() ? prop.getReturnClass().getComponentType() : prop.getElementClass();
            if (element.isEnum()) {
                for (var field : element.getDeclaredFields()) {
                    if (field.isEnumConstant())
                        hints.registerField(field);
                }
            }
            // Include composed @JsonConverter annotations without creating application converters at build time.
            var converter = MergedAnnotations.from(prop.getAnnotations()).get(JsonConverter.class);
            if (converter.isPresent())
                hints.registerType(converter.getClass("value"), b -> b.withConstructor(List.of(), ExecutableMode.INVOKE));

            if (prop.getTargetType() != null)
                register(prop.getTargetType(), loader, hints, seen);
        }
    }
}
