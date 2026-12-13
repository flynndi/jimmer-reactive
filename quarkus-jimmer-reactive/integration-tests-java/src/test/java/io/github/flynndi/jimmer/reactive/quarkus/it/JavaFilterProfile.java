package io.github.flynndi.jimmer.reactive.quarkus.it;

import java.util.Map;

import jakarta.annotation.Priority;
import jakarta.enterprise.inject.Alternative;
import jakarta.enterprise.inject.Produces;

import org.babyfish.jimmer.sql.filter.Filter;
import org.babyfish.jimmer.sql.filter.FilterArgs;

import io.quarkus.reactive.datasource.ReactiveDataSource;
import io.quarkus.test.junit.QuarkusTestProfile;

public class JavaFilterProfile implements QuarkusTestProfile {
    @Override
    public Map<String, String> getConfigOverrides() {
        return Map.of(
                "quarkus.datasource.\"inventory\".db-kind", "postgresql",
                "quarkus.datasource.\"inventory\".devservices.db-name", "inventory",
                "quarkus.datasource.\"inventory\".reactive.max-size", "1");
    }

    @Produces
    Filter<FilterFolderProps> global() {
        return new Filter<>() {
            public void filter(FilterArgs<FilterFolderProps> args) {
                args.where(args.getTable().name().ne("hidden"));
            }
        };
    }

    @Produces
    @ReactiveDataSource("inventory")
    Filter<FilterFolderProps> inventory() {
        return new Filter<>() {
            public void filter(FilterArgs<FilterFolderProps> args) {
                args.where(args.getTable().name().ne("catalog"));
            }
        };
    }

    @Produces
    @Alternative
    @Priority(10)
    @ReactiveDataSource("unrelated")
    Filter<FilterFolderProps> unrelated() {
        throw new AssertionError("An unrelated data source's filter was created");
    }
}
