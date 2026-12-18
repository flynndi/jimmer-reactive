package io.github.flynndi.jimmer.reactive.spring.example.controller;

import org.springframework.http.HttpStatus;
import org.springframework.web.bind.annotation.*;
import org.springframework.web.server.ResponseStatusException;

import io.github.flynndi.jimmer.reactive.spring.ReactorJSqlClient;
import io.github.flynndi.jimmer.reactive.spring.example.entity.*;
import reactor.core.publisher.Mono;

@RestController
@RequestMapping("/trees")
public class TreeNodeController {
    private final ReactorJSqlClient sql;

    public TreeNodeController(ReactorJSqlClient sql) {
        this.sql = sql;
    }

    @GetMapping("/{id}")
    public Mono<TreeNode> find(@PathVariable long id) {
        return sql.findById(TreeNodeFetcher.$.name().recursiveChildNodes(it -> it.depth(3)), id)
                .switchIfEmpty(Mono.error(() -> new ResponseStatusException(HttpStatus.NOT_FOUND)));
    }
}
