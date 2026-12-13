package io.github.flynndi.jimmer.reactive.quarkus

import io.github.flynndi.jimmer.reactive.kt.ReactiveKSqlClient
import io.quarkus.vertx.core.runtime.context.VertxContextSafetyToggle
import io.smallrye.mutiny.Uni
import io.vertx.core.Context
import io.vertx.core.Vertx
import java.util.concurrent.Executor
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.asCoroutineDispatcher
import kotlinx.coroutines.future.future

/**
 * Run suspending work once per subscription on the subscriber's safe Vert.x context. Return this Uni from a
 * non-suspending @Transactional method to let Quarkus own the transaction. Keep database calls on this dispatcher so they see
 * the same transaction.
 */
fun <T> ReactiveKSqlClient.uni(block: suspend ReactiveKSqlClient.() -> T): Uni<T> =
    // Check the subscriber before Mutiny can restore the assembly thread's CDI context.
    // A completionStage supplier would be decorated at assembly and could mark an unsafe context safe.
    Uni.createFrom().voidItem().withContext { _, _ ->
        val context = Vertx.currentContext()
        val message = "ReactiveKSqlClient.uni requires a safe duplicated Vert.x event-loop context"
        check(context != null && Context.isOnEventLoopThread()) { message }
        VertxContextSafetyToggle.validateContextIfExists(message, message)
        val dispatcher = Executor { task -> context.runOnContext { task.run() } }.asCoroutineDispatcher()
        Uni.createFrom().completionStage(CoroutineScope(dispatcher).future { block() })
    }
