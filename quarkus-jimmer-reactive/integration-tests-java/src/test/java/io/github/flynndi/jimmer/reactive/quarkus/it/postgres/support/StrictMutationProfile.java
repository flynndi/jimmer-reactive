package io.github.flynndi.jimmer.reactive.quarkus.it.postgres.support;

import java.util.Map;

import io.quarkus.test.junit.QuarkusTestProfile;

public class StrictMutationProfile implements QuarkusTestProfile {
    @Override
    public Map<String, String> getConfigOverrides() {
        return Map.of("quarkus.jimmer-reactive.<default>.mutation-transaction-required", "true");
    }
}
