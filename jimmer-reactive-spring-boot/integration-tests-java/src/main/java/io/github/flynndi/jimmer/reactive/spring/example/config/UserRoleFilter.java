package io.github.flynndi.jimmer.reactive.spring.example.config;

import org.babyfish.jimmer.sql.filter.Filter;
import org.babyfish.jimmer.sql.filter.FilterArgs;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

import io.github.flynndi.jimmer.reactive.spring.example.entity.UserRoleProps;

@Component
public class UserRoleFilter implements Filter<UserRoleProps> {
    private final String user;

    public UserRoleFilter(@Value("${example.user}") String user) {
        this.user = user;
    }

    @Override
    public void filter(FilterArgs<UserRoleProps> args) {
        args.where(args.getTable().userId().eq(user));
    }
}
