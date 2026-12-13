package io.github.flynndi.jimmer.reactive.spring.autoconfigure;

import org.springframework.boot.context.properties.ConfigurationProperties;

@ConfigurationProperties("jimmer.reactive")
public record JimmerReactiveProperties(boolean mutationTransactionRequired) {}
