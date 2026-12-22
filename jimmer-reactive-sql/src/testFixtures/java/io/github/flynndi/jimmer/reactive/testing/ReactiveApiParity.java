package io.github.flynndi.jimmer.reactive.testing;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.lang.reflect.*;
import java.util.*;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.Flow;

import org.babyfish.jimmer.lang.Generics;

import io.github.flynndi.jimmer.reactive.*;
import io.github.flynndi.jimmer.reactive.runtime.ReactiveExceptionTranslator;

/** Shared signature checks for Java facades with a different asynchronous return type. */
public final class ReactiveApiParity {

    private ReactiveApiParity() {
    }

    public static void verify(Map<Class<?>, Class<?>> businessTypes, Class<?> singleType, Class<?> multiType) {
        var expectedTypes = new HashMap<>(businessTypes);
        expectedTypes.put(CompletionStage.class, singleType);
        expectedTypes.put(Flow.Publisher.class, multiType);
        for (var shared : List.of(ReactiveConnection.class, ReactivePageFactory.class, ReactiveTriggers.class,
                ReactiveExceptionTranslator.class)) {
            expectedTypes.put(shared, shared);
        }
        var missing = new TreeSet<String>();
        businessTypes.forEach((core, facade) -> {
            assertEquals(bounds(core, expectedTypes), bounds(facade, Map.of()), core::getName);
            var actual = new HashSet<String>();
            // Check additional facade methods too, including nested generic return types.
            for (var method : facade.getMethods()) {
                if (businessMethod(method)) {
                    var result = Generics.resolve(method.getGenericReturnType(), facade, method.getDeclaringClass());
                    assertEquals(type(result, expectedTypes), type(result, Map.of()), method::toGenericString);
                    actual.add(signature(facade, method, Map.of()));
                }
            }
            for (var method : core.getMethods()) {
                if (businessMethod(method) && !actual.contains(signature(core, method, expectedTypes))) {
                    missing.add(facade.getSimpleName() + " is missing a counterpart for " + method.toGenericString());
                }
            }
        });
        assertTrue(missing.isEmpty(), () -> String.join("\n", missing));
    }

    private static boolean businessMethod(Method method) {
        return !Modifier.isStatic(method.getModifiers()) && !method.isSynthetic() &&
                method.getDeclaringClass() != Object.class;
    }

    private static String signature(Class<?> api, Method method, Map<Class<?>, Class<?>> replacements) {
        // Resolve inherited parameters in the concrete API, e.g. ReactiveExecutable<Integer>.execute().
        var declaring = method.getDeclaringClass();
        var result = Generics.resolve(method.getGenericReturnType(), api, declaring);
        var parameters = Arrays.stream(method.getGenericParameterTypes())
                .map(t -> Generics.resolve(t, api, declaring))
                .toArray(Type[]::new);
        return bounds(method, replacements) + " " + type(result, replacements) + " " +
                method.getName() + types(parameters, replacements) +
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
