package io.github.flynndi.jimmer.reactive.quarkus.runtime.graal;

import java.util.function.BooleanSupplier;

import com.oracle.svm.core.annotate.Substitute;
import com.oracle.svm.core.annotate.TargetClass;

import tools.jackson.databind.cfg.MapperBuilder;

@TargetClass(className = "org.babyfish.jimmer.jackson.v3.ModulesRegistrarV3", onlyWith = Target_ModulesRegistrarV3.WithoutKotlin.class)
final class Target_ModulesRegistrarV3 {

    public static final class WithoutKotlin implements BooleanSupplier {
        @Override
        public boolean getAsBoolean() {
            var loader = getClass().getClassLoader();
            return loader.getResource("tools/jackson/databind/cfg/MapperBuilder.class") != null
                    && loader.getResource("tools/jackson/module/kotlin/KotlinModule.class") == null;
        }
    }

    @Substitute
    public static void registerWellKnownModules(MapperBuilder<?, ?> builder) {
    }
}
