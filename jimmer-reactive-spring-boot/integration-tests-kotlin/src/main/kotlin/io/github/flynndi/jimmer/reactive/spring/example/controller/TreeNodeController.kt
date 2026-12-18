package io.github.flynndi.jimmer.reactive.spring.example.controller

import io.github.flynndi.jimmer.reactive.spring.ReactorKSqlClient
import io.github.flynndi.jimmer.reactive.spring.example.entity.TreeNode
import io.github.flynndi.jimmer.reactive.spring.example.entity.by
import kotlinx.coroutines.reactor.awaitSingleOrNull
import org.babyfish.jimmer.sql.kt.fetcher.newFetcher
import org.springframework.http.HttpStatus
import org.springframework.web.bind.annotation.*
import org.springframework.web.server.ResponseStatusException

@RestController
class TreeNodeController(private val sql: ReactorKSqlClient) {
    @GetMapping("/trees/{id}")
    suspend fun find(@PathVariable("id") id: Long): TreeNode =
        sql.findById(DETAIL, id).awaitSingleOrNull() ?: throw ResponseStatusException(HttpStatus.NOT_FOUND)

    companion object {
        private val DETAIL =
            newFetcher(TreeNode::class).by {
                name()
                `childNodes*` { depth(3) }
            }
    }
}
