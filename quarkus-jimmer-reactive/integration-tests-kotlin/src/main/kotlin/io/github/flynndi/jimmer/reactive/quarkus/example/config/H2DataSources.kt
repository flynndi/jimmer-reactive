package io.github.flynndi.jimmer.reactive.quarkus.example.config

import io.github.flynndi.jimmer.reactive.quarkus.example.entity.*
import io.quarkus.datasource.common.runtime.DataSourceUtil
import io.quarkus.reactive.datasource.ReactiveDataSource
import io.quarkus.reactive.datasource.runtime.DataSourcesReactiveRuntimeConfig
import io.quarkus.runtime.Shutdown
import io.quarkus.runtime.Startup
import io.smallrye.mutiny.Uni
import io.vertx.core.Future
import io.vertx.core.Vertx
import io.vertx.jdbcclient.JDBCConnectOptions
import io.vertx.jdbcclient.JDBCPool
import io.vertx.sqlclient.Pool
import io.vertx.sqlclient.PoolOptions
import jakarta.enterprise.inject.Produces
import jakarta.inject.Singleton
import org.babyfish.jimmer.sql.runtime.EntityManager

@Singleton
class H2DataSources(private val vertx: Vertx, private val config: DataSourcesReactiveRuntimeConfig) {

    @get:Produces @get:Singleton val books = pool(DataSourceUtil.DEFAULT_DATASOURCE_NAME)

    @get:Produces @get:Singleton @get:ReactiveDataSource("roles") val roles = pool("roles")

    private fun pool(name: String): Pool {
        val reactive = config.dataSources().getValue(name).reactive()
        val url = reactive.url().orElseThrow { IllegalArgumentException("Missing H2 URL for $name") }.first()
        val options = JDBCConnectOptions().setJdbcUrl(url).setUser("sa").setPassword("")
        return JDBCPool.pool(vertx, options, PoolOptions().setMaxSize(reactive.maxSize()))
    }

    @Startup
    fun initialize(): Uni<Void> =
        Uni.createFrom().completionStage {
            Future.all(
                    books.query("RUNSCRIPT FROM 'classpath:db/books.sql'").execute(),
                    roles.query("RUNSCRIPT FROM 'classpath:db/roles.sql'").execute(),
                )
                .mapEmpty<Void>()
                .toCompletionStage()
        }

    @Produces
    @Singleton
    fun bookEntities() = EntityManager(Book::class.java, BookStore::class.java, Author::class.java, TreeNode::class.java)

    @Produces @Singleton @ReactiveDataSource("roles") fun roleEntities() = EntityManager(UserRole::class.java)

    @Shutdown
    fun close() {
        Future.join(books.close(), roles.close()).await()
    }
}
