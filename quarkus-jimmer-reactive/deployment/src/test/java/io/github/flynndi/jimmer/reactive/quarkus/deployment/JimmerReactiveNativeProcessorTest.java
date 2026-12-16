package io.github.flynndi.jimmer.reactive.quarkus.deployment;

import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.IOException;
import java.util.ArrayList;

import org.babyfish.jimmer.sql.model.Gender;
import org.babyfish.jimmer.sql.model.hr.ConverterForIssue937;
import org.babyfish.jimmer.sql.model.hr.Employee;
import org.babyfish.jimmer.sql.model.hr.EmployeeDraft;
import org.babyfish.jimmer.sql.model.hr.dto.EmployeeView;
import org.babyfish.jimmer.sql.model.wild.dto.TaskInput;
import org.jboss.jandex.Index;
import org.junit.jupiter.api.Test;

import io.quarkus.deployment.builditem.CombinedIndexBuildItem;
import io.quarkus.deployment.builditem.nativeimage.ReflectiveClassBuildItem;
import io.quarkus.deployment.builditem.nativeimage.ReflectiveFieldBuildItem;
import io.quarkus.deployment.builditem.nativeimage.ReflectiveMethodBuildItem;

class JimmerReactiveNativeProcessorTest {

    @Test
    void registersGeneratedModelsAndPropertyConverters() throws IOException {
        var index = Index.of(Employee.class, EmployeeDraft.class, EmployeeDraft.Producer.class,
                EmployeeDraft.Producer.Implementor.class, EmployeeDraft.Builder.class, Gender.class,
                ConverterForIssue937.class, EmployeeView.class, TaskInput.class);
        var combined = new CombinedIndexBuildItem(index, index);
        var types = new ArrayList<ReflectiveClassBuildItem>();
        var fields = new ArrayList<ReflectiveFieldBuildItem>();
        var methods = new ArrayList<ReflectiveMethodBuildItem>();

        var processor = new JimmerReactiveNativeProcessor();
        processor.registerModels(combined, types::add, fields::add, methods::add);
        processor.registerDtos(combined, types::add, fields::add);
        new JimmerStrategyNativeProcessor().registerStrategyConstructors(combined, methods::add);

        assertTrue(types.stream().anyMatch(t -> t.getClassNames().contains(EmployeeDraft.Builder.class.getName())
                && t.isConstructors() && t.isMethods()));
        assertTrue(types.stream().anyMatch(t -> t.getClassNames().contains(EmployeeDraft.Producer.Implementor.class.getName())
                && t.isMethods()));
        for (var dto : new Class<?>[] { EmployeeView.class, TaskInput.class }) {
            assertTrue(fields.stream()
                    .anyMatch(f -> f.getDeclaringClass().equals(dto.getName()) && f.getName().equals("METADATA")));
        }
        for (var gender : Gender.values()) {
            assertTrue(fields.stream().anyMatch(f -> f.getDeclaringClass().equals(Gender.class.getName())
                    && f.getName().equals(gender.name())));
        }
        assertTrue(methods.stream().anyMatch(m -> m.getDeclaringClass().equals(ConverterForIssue937.class.getName())
                && m.getName().equals("<init>") && m.getParams().length == 0));
    }
}
