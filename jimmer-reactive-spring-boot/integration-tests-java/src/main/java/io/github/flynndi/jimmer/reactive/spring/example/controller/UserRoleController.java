package io.github.flynndi.jimmer.reactive.spring.example.controller;

import java.util.List;

import org.springframework.web.bind.annotation.*;

import io.github.flynndi.jimmer.reactive.spring.ReactorJSqlClient;
import io.github.flynndi.jimmer.reactive.spring.example.entity.*;
import reactor.core.publisher.Mono;

@RestController
@RequestMapping("/roles")
public class UserRoleController {
    private final ReactorJSqlClient sql;

    public UserRoleController(ReactorJSqlClient sql) {
        this.sql = sql;
    }

    @GetMapping
    public Mono<List<UserRole>> list() {
        var role = UserRoleTable.$;
        return sql.createQuery(role).orderBy(role.id()).select(role).execute();
    }
}
