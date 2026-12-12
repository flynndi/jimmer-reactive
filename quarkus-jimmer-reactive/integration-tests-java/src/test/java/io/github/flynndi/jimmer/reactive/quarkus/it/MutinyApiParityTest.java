package io.github.flynndi.jimmer.reactive.quarkus.it;

import io.github.flynndi.jimmer.reactive.*;
import io.github.flynndi.jimmer.reactive.quarkus.*;
import io.github.flynndi.jimmer.reactive.runtime.ReactiveExceptionTranslator;
import io.smallrye.mutiny.Uni;
import org.junit.jupiter.api.Test;

import java.lang.reflect.*;
import java.util.*;
import java.util.concurrent.CompletionStage;
import java.util.stream.Collectors;

import static java.util.Map.entry;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

class MutinyApiParityTest {

    private static final Map<Class<?>, Class<?>> BUSINESS_TYPES = Map.ofEntries(
            entry(ReactiveJSqlClient.class, MutinyJSqlClient.class),
            entry(ReactiveEntities.class, MutinyEntities.class),
            entry(ReactiveSimpleEntitySaveCommand.class, MutinySimpleEntitySaveCommand.class),
            entry(ReactiveBatchEntitySaveCommand.class, MutinyBatchEntitySaveCommand.class),
            entry(ReactiveMutableUpdate.class, MutinyMutableUpdate.class),
            entry(ReactiveMutableDelete.class, MutinyMutableDelete.class),
            entry(ReactiveMutableRootQuery.class, MutinyMutableRootQuery.class),
            entry(ReactiveRootSelectable.class, MutinyRootSelectable.class),
            entry(ReactiveConfigurableRootQuery.class, MutinyConfigurableRootQuery.class),
            entry(ReactiveTypedRootQuery.class, MutinyTypedRootQuery.class)
    );

    @Test
    void exposesEveryCoreBusinessMethodWithItsMutinySignature() {
        var expectedTypes = new HashMap<>(BUSINESS_TYPES);
        expectedTypes.put(CompletionStage.class, Uni.class);
        for (var shared : List.of(ReactiveConnection.class, ReactivePageFactory.class, ReactiveTriggers.class,
                ReactiveExceptionTranslator.class)) {
            expectedTypes.put(shared, shared);
        }
        var missing = new TreeSet<String>();
        BUSINESS_TYPES.forEach((core, mutiny) -> {
            assertEquals(bounds(core, expectedTypes), bounds(mutiny, Map.of()), core::getName);
            var actual = Arrays.stream(mutiny.getMethods())
                    .filter(MutinyApiParityTest::businessMethod)
                    .map(method -> signature(method, Map.of()))
                    .collect(Collectors.toSet());
            for (var method : core.getMethods()) {
                if (businessMethod(method) && !actual.contains(signature(method, expectedTypes))) {
                    missing.add(mutiny.getSimpleName() + " is missing a counterpart for " + method.toGenericString());
                }
            }
        });
        assertTrue(missing.isEmpty(), () -> String.join("\n", missing));
    }

    private static boolean businessMethod(Method method) {
        return !Modifier.isStatic(method.getModifiers()) && !method.isSynthetic() &&
                method.getDeclaringClass() != Object.class;
    }

    private static String signature(Method method, Map<Class<?>, Class<?>> replacements) {
        return bounds(method, replacements) + " " + type(method.getGenericReturnType(), replacements) + " " +
                method.getName() + types(method.getGenericParameterTypes(), replacements) +
                (method.isVarArgs() ? "..." : "");
    }

    private static List<List<String>> bounds(GenericDeclaration declaration, Map<Class<?>, Class<?>> replacements) {
        return Arrays.stream(declaration.getTypeParameters())
                .map(variable -> types(variable.getBounds(), replacements)).toList();
    }

    private static List<String> types(Type[] types, Map<Class<?>, Class<?>> replacements) {
        return Arrays.stream(types).map(type -> type(type, replacements)).toList();
    }

    private static String type(Type type, Map<Class<?>, Class<?>> replacements) {
        return switch (type) {
            case Class<?> c -> {
                if (c.isArray()) {
                    yield type(c.componentType(), replacements) + "[]";
                }
                if (!replacements.isEmpty() && c.getPackageName().equals(ReactiveJSqlClient.class.getPackageName())) {
                    assertTrue(replacements.containsKey(c), () -> "Classify the new core API type " + c.getName());
                }
                yield replacements.getOrDefault(c, c).getName();
            }
            case ParameterizedType p -> type(p.getRawType(), replacements) +
                    types(p.getActualTypeArguments(), replacements);
            case GenericArrayType a -> type(a.getGenericComponentType(), replacements) + "[]";
            case WildcardType w -> "? extends " + types(w.getUpperBounds(), replacements) +
                    " super " + types(w.getLowerBounds(), replacements);
            case TypeVariable<?> v -> {
                // Variables match by declaration position even when the facade chooses different names.
                var owner = v.getGenericDeclaration();
                yield (owner instanceof Method ? "method#" : "class#") +
                        Arrays.asList(owner.getTypeParameters()).indexOf(v);
            }
            default -> throw new AssertionError("Unsupported API type " + type);
        };
    }
}
