package io.github.flynndi.jimmer.reactive.quarkus.deployment;

import io.quarkus.deployment.annotations.BuildProducer;
import io.quarkus.deployment.annotations.BuildStep;
import io.quarkus.deployment.builditem.AdditionalApplicationArchiveMarkerBuildItem;
import io.quarkus.deployment.builditem.CombinedIndexBuildItem;
import io.quarkus.deployment.builditem.nativeimage.NativeImageResourceBuildItem;
import io.quarkus.deployment.builditem.nativeimage.ReflectiveClassBuildItem;
import io.quarkus.deployment.builditem.nativeimage.ReflectiveFieldBuildItem;
import io.quarkus.deployment.builditem.nativeimage.ReflectiveMethodBuildItem;
import io.quarkus.deployment.builditem.nativeimage.RuntimeInitializedClassBuildItem;
import org.babyfish.jimmer.Draft;
import org.babyfish.jimmer.sql.ast.impl.table.TableImplementor;
import org.babyfish.jimmer.sql.ast.table.spi.AbstractTypedTable;
import org.jboss.jandex.ClassType;
import org.jboss.jandex.DotName;

import java.util.List;

final class JimmerReactiveNativeProcessor {
    private static final String ENTITIES = "META-INF/jimmer/entities";

    @BuildStep
    AdditionalApplicationArchiveMarkerBuildItem indexEntityLibraries() {
        return new AdditionalApplicationArchiveMarkerBuildItem(ENTITIES);
    }

    @BuildStep
    NativeImageResourceBuildItem entityList() {
        return new NativeImageResourceBuildItem(ENTITIES);
    }

    @BuildStep
    void deferJsonCodecDetection(BuildProducer<RuntimeInitializedClassBuildItem> runtimeInit) {
        // Jimmer discovers Jackson on the first JSON value; scalar-only models run without Databind.
        runtimeInit.produce(new RuntimeInitializedClassBuildItem("org.babyfish.jimmer.jackson.codec.JsonCodecDetector"));
        runtimeInit.produce(new RuntimeInitializedClassBuildItem("org.babyfish.jimmer.sql.meta.impl.MetadataLiterals"));
    }

    @BuildStep
    void registerModels(CombinedIndexBuildItem combined, BuildProducer<ReflectiveClassBuildItem> types,
                        BuildProducer<ReflectiveFieldBuildItem> fields, BuildProducer<ReflectiveMethodBuildItem> methods) {
        var index = combined.getIndex();
        for (var draft : index.getAllKnownSubinterfaces(DotName.createSimple(Draft.class))) {
            String name = draft.name().toString();
            var producer = index.getClassByName(name + "$Producer");
            if (!name.endsWith("Draft") || producer == null || producer.field("TYPE") == null) {
                continue;
            }
            String model = name.substring(0, name.length() - "Draft".length());
            // ImmutableType discovers the nested Producer and reads TYPE; ImmutableProp resolves model getters.
            types.produce(ReflectiveClassBuildItem.builder(name).constructors(false).build());
            fields.produce(new ReflectiveFieldBuildItem(producer.field("TYPE")));
            types.produce(ReflectiveClassBuildItem.builder(model).constructors(false).methods().build());
            for (String suffix : List.of("Table", "TableEx")) {
                var table = index.getClassByName(model + suffix);
                if (table != null && table.field("$") != null) {
                    fields.produce(new ReflectiveFieldBuildItem(table.field("$")));
                }
            }
            var tableEx = index.getClassByName(model + "TableEx");
            if (tableEx != null) {
                for (var parameter : List.of(TableImplementor.class, AbstractTypedTable.DelayedOperation.class)) {
                    var ctor = tableEx.method("<init>", ClassType.create(parameter));
                    if (ctor != null) {
                        methods.produce(new ReflectiveMethodBuildItem(ctor));
                    }
                }
            }
        }
    }
}
