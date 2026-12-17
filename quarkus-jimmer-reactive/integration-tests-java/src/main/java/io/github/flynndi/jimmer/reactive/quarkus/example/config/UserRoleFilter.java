package io.github.flynndi.jimmer.reactive.quarkus.example.config;

import jakarta.inject.Singleton;

import org.babyfish.jimmer.sql.filter.Filter;
import org.babyfish.jimmer.sql.filter.FilterArgs;
import org.eclipse.microprofile.config.inject.ConfigProperty;

import io.github.flynndi.jimmer.reactive.quarkus.example.entity.UserRoleProps;
import io.quarkus.reactive.datasource.ReactiveDataSource;

@Singleton
@ReactiveDataSource("roles")
public class UserRoleFilter implements Filter<UserRoleProps> {
    @ConfigProperty(name = "example.user")
    String user;

    @Override
    public void filter(FilterArgs<UserRoleProps> args) {
        args.where(args.getTable().userId().eq(user));
    }
}
