package io.github.flynndi.jimmer.reactive.quarkus.deployment;

import java.lang.reflect.Modifier;
import java.util.HashSet;
import java.util.List;
import java.util.Set;

import org.babyfish.jimmer.Draft;
import org.babyfish.jimmer.Input;
import org.babyfish.jimmer.View;
import org.babyfish.jimmer.sql.ast.impl.table.TableImplementor;
import org.babyfish.jimmer.sql.ast.table.spi.AbstractTypedTable;
import org.babyfish.jimmer.sql.fetcher.DtoMetadata;
import org.jboss.jandex.ClassType;
import org.jboss.jandex.DotName;
import org.jboss.jandex.IndexView;
import org.jboss.jandex.Type;

import io.quarkus.bootstrap.classloading.QuarkusClassLoader;
import io.quarkus.deployment.annotations.BuildProducer;
import io.quarkus.deployment.annotations.BuildStep;
import io.quarkus.deployment.builditem.AdditionalApplicationArchiveMarkerBuildItem;
import io.quarkus.deployment.builditem.CombinedIndexBuildItem;
import io.quarkus.deployment.builditem.nativeimage.NativeImageResourceBuildItem;
import io.quarkus.deployment.builditem.nativeimage.ReflectiveClassBuildItem;
import io.quarkus.deployment.builditem.nativeimage.ReflectiveFieldBuildItem;
import io.quarkus.deployment.builditem.nativeimage.ReflectiveMethodBuildItem;
import io.quarkus.deployment.builditem.nativeimage.RuntimeInitializedClassBuildItem;

final class JimmerReactiveNativeProcessor {
    private static final String ENTITIES = "META-INF/jimmer/entities";

    @BuildStep
    void indexModelLibraries(BuildProducer<AdditionalApplicationArchiveMarkerBuildItem> markers) {
        markers.produce(new AdditionalApplicationArchiveMarkerBuildItem(ENTITIES));
        markers.produce(new AdditionalApplicationArchiveMarkerBuildItem("META-INF/jimmer/immutables"));
    }

    @BuildStep
    NativeImageResourceBuildItem entityList() {
        return new NativeImageResourceBuildItem(ENTITIES);
    }

    @BuildStep
    void configureJsonInitialization(BuildProducer<RuntimeInitializedClassBuildItem> runtimeInit) {
        // Let Quarkus resolve optional Jackson modules at build time. Without Databind, defer failure until JSON is used.
        if (!QuarkusClassLoader.isClassPresentAtRuntime(JimmerReactiveProcessor.MAPPER3)
                && !QuarkusClassLoader.isClassPresentAtRuntime(JimmerReactiveProcessor.MAPPER2)) {
            runtimeInit.produce(new RuntimeInitializedClassBuildItem("org.babyfish.jimmer.jackson.codec.JsonCodecDetector"));
        }
        runtimeInit.produce(new RuntimeInitializedClassBuildItem("org.babyfish.jimmer.sql.meta.impl.MetadataLiterals"));
    }

    @BuildStep
    void registerModels(CombinedIndexBuildItem combined, BuildProducer<ReflectiveClassBuildItem> types,
            BuildProducer<ReflectiveFieldBuildItem> fields, BuildProducer<ReflectiveMethodBuildItem> methods) {
        var index = combined.getIndex();
        var enums = new HashSet<DotName>();
        for (var draft : index.getAllKnownSubinterfaces(DotName.createSimple(Draft.class))) {
            String name = draft.name().toString();
            if (!name.endsWith("Draft")) {
                continue;
            }
            String model = name.substring(0, name.length() - "Draft".length());
            // ImmutableType reads Producer.TYPE for APT and calls $.INSTANCE.getType() for KSP.
            var producer = index.getClassByName(name + "$Producer");
            if (producer != null && producer.field("TYPE") != null) {
                fields.produce(new ReflectiveFieldBuildItem(producer.field("TYPE")));
            } else {
                var singleton = index.getClassByName(name + "$$");
                if (singleton == null || singleton.field("INSTANCE") == null || singleton.method("getType") == null) {
                    continue;
                }
                fields.produce(new ReflectiveFieldBuildItem(singleton.field("INSTANCE")));
                methods.produce(new ReflectiveMethodBuildItem(singleton.method("getType")));
                // Kotlin can store property annotations on synthetic methods in DefaultImpls.
                String defaults = model + "$DefaultImpls";
                if (index.getClassByName(defaults) != null) {
                    types.produce(ReflectiveClassBuildItem.builder(defaults).constructors(false).methods().build());
                }
            }
            types.produce(ReflectiveClassBuildItem.builder(name).constructors(false).build());
            types.produce(ReflectiveClassBuildItem.builder(model).constructors(false).methods().build());
            // Jackson discovers the nested builder for input and inspects the generated getters for output.
            String builder = name + "$Builder";
            if (index.getClassByName(builder) != null) {
                types.produce(ReflectiveClassBuildItem.builder(builder).constructors().methods().build());
            }
            String implementor = name + (producer != null ? "$Producer$Implementor" : "$$$Implementor");
            if (index.getClassByName(implementor) != null) {
                types.produce(ReflectiveClassBuildItem.builder(implementor).constructors(false).methods().build());
            }
            var modelInfo = index.getClassByName(model);
            if (modelInfo != null) {
                for (var method : modelInfo.methods()) {
                    if (method.parametersCount() == 0 && !Modifier.isStatic(method.flags())) {
                        registerEnumFields(method.returnType(), combined.getComputingIndex(), enums, fields);
                    }
                }
            }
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

    // ScalarProviderManager looks up every constant to read @EnumItem, even without annotations.
    private static void registerEnumFields(Type type, IndexView index, Set<DotName> seen,
            BuildProducer<ReflectiveFieldBuildItem> fields) {
        switch (type.kind()) {
            case ARRAY -> registerEnumFields(type.asArrayType().component(), index, seen, fields);
            case PARAMETERIZED_TYPE -> type.asParameterizedType().arguments()
                    .forEach(arg -> registerEnumFields(arg, index, seen, fields));
            case WILDCARD_TYPE -> registerEnumFields(type.asWildcardType().extendsBound(), index, seen, fields);
            case CLASS -> {
                var info = index.getClassByName(type.name());
                if (info != null && info.isEnum() && seen.add(info.name())) {
                    for (var field : info.fields()) {
                        if (field.isEnumConstant()) {
                            fields.produce(new ReflectiveFieldBuildItem(field));
                        }
                    }
                }
            }
            default -> {
            }
        }
    }

    @BuildStep
    void registerDtos(CombinedIndexBuildItem combined, BuildProducer<ReflectiveClassBuildItem> types,
            BuildProducer<ReflectiveFieldBuildItem> fields) {
        // The application index may not include jimmer-core, where Input extends View.
        for (var contract : List.of(View.class, Input.class)) {
            for (var dto : combined.getIndex().getKnownDirectImplementors(DotName.createSimple(contract))) {
                var metadata = dto.field("METADATA");
                if (metadata != null && Modifier.isStatic(metadata.flags()) && Modifier.isFinal(metadata.flags())
                        && metadata.type().name().equals(DotName.createSimple(DtoMetadata.class))) {
                    fields.produce(new ReflectiveFieldBuildItem(metadata));
                    types.produce(ReflectiveClassBuildItem.builder(dto.name().toString()).constructors().methods().build());
                }
            }
        }
    }
}
