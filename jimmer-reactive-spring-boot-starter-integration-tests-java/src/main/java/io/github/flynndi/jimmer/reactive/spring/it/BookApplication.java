package io.github.flynndi.jimmer.reactive.spring.it;

import org.babyfish.jimmer.jackson.v3.ImmutableModuleV3;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.context.annotation.Import;

@SpringBootApplication(proxyBeanMethods = false)
@Import(ImmutableModuleV3.class)
public class BookApplication {

    public static void main(String[] args) {
        SpringApplication.run(BookApplication.class, args);
    }
}
