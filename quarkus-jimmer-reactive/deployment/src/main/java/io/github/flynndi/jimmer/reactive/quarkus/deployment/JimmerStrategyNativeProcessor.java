package io.github.flynndi.jimmer.reactive.quarkus.deployment;

import java.lang.reflect.Modifier;
import java.util.LinkedHashSet;
import java.util.Set;
import java.util.UUID;

import org.babyfish.jimmer.jackson.JsonConverter;
import org.babyfish.jimmer.sql.GeneratedValue;
import org.babyfish.jimmer.sql.JoinTable;
import org.babyfish.jimmer.sql.LogicalDeleted;
import org.babyfish.jimmer.sql.Transient;
import org.babyfish.jimmer.sql.meta.LogicalDeletedLongGenerator;
import org.babyfish.jimmer.sql.meta.LogicalDeletedUUIDGenerator;
import org.babyfish.jimmer.sql.meta.LogicalDeletedValueGenerator;
import org.babyfish.jimmer.sql.meta.UserIdGenerator;
import org.jboss.jandex.AnnotationInstance;
import org.jboss.jandex.DotName;
import org.jboss.jandex.Type;

import io.quarkus.deployment.annotations.BuildProducer;
import io.quarkus.deployment.annotations.BuildStep;
import io.quarkus.deployment.builditem.CombinedIndexBuildItem;
import io.quarkus.deployment.builditem.nativeimage.ReflectiveMethodBuildItem;
import io.quarkus.deployment.pkg.steps.NativeOrNativeSourcesBuild;

final class JimmerStrategyNativeProcessor {

    @BuildStep(onlyIf = NativeOrNativeSourcesBuild.class)
    void registerStrategyConstructors(CombinedIndexBuildItem combined, BuildProducer<ReflectiveMethodBuildItem> methods) {
        var index = combined.getIndex();
        var types = new LinkedHashSet<String>();
        for (var annotation : index.getAnnotations(DotName.createSimple(GeneratedValue.class))) {
            addType(types, annotation, "generatorType", UserIdGenerator.None.class);
        }
        for (var annotation : index.getAnnotations(DotName.createSimple(Transient.class))) {
            addType(types, annotation, "value", void.class);
        }
        for (var annotation : index.getAnnotations(DotName.createSimple(LogicalDeleted.class))) {
            addLogicalType(types, annotation, annotation.target().asMethod().returnType());
        }
        for (var annotation : index.getAnnotations(DotName.createSimple(JoinTable.class))) {
            var value = annotation.value("logicalDeletedFilter");
            if (value != null) {
                var filter = value.asNested();
                var type = filter.value("type");
                addLogicalType(types, filter, type != null ? type.asClass() : null);
            }
        }
        for (var annotation : index.getAnnotations(DotName.createSimple(JsonConverter.class))) {
            types.add(annotation.value().asClass().name().toString());
        }
        for (String type : types) {
            var info = index.getClassByName(type);
            if (info != null) {
                var ctor = info.method("<init>");
                if (ctor == null || !Modifier.isPublic(ctor.flags())) {
                    continue;
                }
            }
            methods.produce(new ReflectiveMethodBuildItem("Jimmer strategy default constructor", type, "<init>"));
        }
    }

    private static void addLogicalType(Set<String> types, AnnotationInstance annotation, Type valueType) {
        var ref = annotation.value("generatorRef");
        if (addType(types, annotation, "generatorType", LogicalDeletedValueGenerator.None.class) ||
                ref != null && !ref.asString().isEmpty() || valueType == null) {
            return;
        }
        String type = valueType.name().toString();
        // Kotlin can store a property annotation on a void synthetic $annotations method.
        if (valueType.kind() == Type.Kind.VOID) {
            types.add(LogicalDeletedLongGenerator.class.getName());
            types.add(LogicalDeletedUUIDGenerator.class.getName());
        } else if (type.equals("long")) {
            types.add(LogicalDeletedLongGenerator.class.getName());
        } else if (type.equals(UUID.class.getName())) {
            types.add(LogicalDeletedUUIDGenerator.class.getName());
        }
    }

    private static boolean addType(Set<String> types, AnnotationInstance annotation, String attribute, Class<?> none) {
        var value = annotation.value(attribute);
        if (value == null || value.asClass().name().toString().equals(none.getName())) {
            return false;
        }
        types.add(value.asClass().name().toString());
        return true;
    }
}
