package io.github.flynndi.jimmer.reactive.kt

import io.github.flynndi.jimmer.reactive.testing.NativeDatabases
import io.vertx.pgclient.PgBuilder
import io.vertx.pgclient.PgConnectOptions
import io.vertx.sqlclient.Pool
import io.vertx.sqlclient.PoolOptions
import kotlinx.coroutines.future.await
import kotlinx.coroutines.runBlocking
import org.junit.jupiter.api.AfterEach
import org.junit.jupiter.api.BeforeEach
import org.junit.jupiter.api.Tag

@Tag("postgres")
abstract class KotlinPostgresTestSupport {
    protected lateinit var pool: Pool
        private set

    @BeforeEach
    fun openPool() {
        val options = PgConnectOptions.fromUri(NativeDatabases.POSTGRES)
        pool = PgBuilder.pool().connectingTo(options).with(PoolOptions().setMaxSize(1)).build()
    }

    protected suspend fun execute(sql: String) {
        pool.query(sql).execute().toCompletionStage().await()
    }

    @AfterEach
    fun closePool() {
        if (::pool.isInitialized) runBlocking { pool.close().toCompletionStage().await() }
    }
}
