package io.github.flynndi.jimmer.reactive.kt

import io.vertx.pgclient.PgBuilder
import io.vertx.pgclient.PgConnectOptions
import io.vertx.sqlclient.Pool
import io.vertx.sqlclient.PoolOptions
import kotlinx.coroutines.future.await
import kotlinx.coroutines.runBlocking
import org.junit.jupiter.api.AfterEach
import org.junit.jupiter.api.Assumptions.assumeTrue
import org.junit.jupiter.api.BeforeEach

abstract class KotlinPostgresTestSupport {
    protected lateinit var pool: Pool
        private set

    @BeforeEach
    fun openPool() {
        val uri = System.getenv("JIMMER_TEST_PG_URI")
        if (uri.isNullOrBlank()) {
            check(!java.lang.Boolean.getBoolean("jimmer.test.requirePostgres")) {
                "-PrequirePostgres requires JIMMER_TEST_PG_URI"
            }
            assumeTrue(false, "Set JIMMER_TEST_PG_URI to run PostgreSQL tests")
        }
        val options = PgConnectOptions.fromUri(uri)
        System.getenv("JIMMER_TEST_PG_PASSWORD")?.let(options::setPassword)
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
