package io.github.flynndi.jimmer.reactive.quarkus.it.config;

import java.util.Set;

import jakarta.ws.rs.core.Application;

import io.quarkus.arc.profile.IfBuildProfile;

@IfBuildProfile("test")
public class DatabaseTestApplication extends Application {
    @Override
    public Set<Class<?>> getClasses() {
        // An empty set makes Jakarta REST scan all resources, including the H2 example.
        return Set.of(DatabaseTestApplication.class);
    }
}
