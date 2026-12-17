package io.github.flynndi.jimmer.reactive.quarkus.example.config;

import jakarta.enterprise.inject.Produces;
import jakarta.inject.Singleton;

import org.babyfish.jimmer.sql.runtime.EntityManager;

import io.github.flynndi.jimmer.reactive.quarkus.example.entity.*;
import io.quarkus.datasource.common.runtime.DataSourceUtil;
import io.quarkus.reactive.datasource.ReactiveDataSource;
import io.quarkus.reactive.datasource.runtime.DataSourcesReactiveRuntimeConfig;
import io.quarkus.runtime.Shutdown;
import io.quarkus.runtime.Startup;
import io.smallrye.mutiny.Uni;
import io.vertx.core.Future;
import io.vertx.core.Vertx;
import io.vertx.jdbcclient.JDBCConnectOptions;
import io.vertx.jdbcclient.JDBCPool;
import io.vertx.sqlclient.Pool;
import io.vertx.sqlclient.PoolOptions;

/** Quarkus supplies the clients and transactions. The example supplies the two H2 pools. */
@Singleton
public class H2DataSources {
    @Produces
    @Singleton
    final Pool books;

    @Produces
    @Singleton
    @ReactiveDataSource("roles")
    final Pool roles;

    H2DataSources(Vertx vertx, DataSourcesReactiveRuntimeConfig config) {
        books = pool(vertx, config, DataSourceUtil.DEFAULT_DATASOURCE_NAME);
        roles = pool(vertx, config, "roles");
    }

    private static Pool pool(Vertx vertx, DataSourcesReactiveRuntimeConfig config, String name) {
        var reactive = config.dataSources().get(name).reactive();
        var url = reactive.url().orElseThrow(() -> new IllegalArgumentException("Missing H2 URL for " + name)).getFirst();
        var options = new JDBCConnectOptions().setJdbcUrl(url).setUser("sa").setPassword("");
        return JDBCPool.pool(vertx, options, new PoolOptions().setMaxSize(reactive.maxSize()));
    }

    @Startup
    Uni<Void> initialize() {
        return Uni.createFrom().completionStage(() -> Future.all(
                books.query("RUNSCRIPT FROM 'classpath:db/books.sql'").execute(),
                roles.query("RUNSCRIPT FROM 'classpath:db/roles.sql'").execute()).<Void> mapEmpty().toCompletionStage());
    }

    @Produces
    @Singleton
    EntityManager bookEntities() {
        return new EntityManager(Book.class, BookStore.class, Author.class, TreeNode.class);
    }

    @Produces
    @Singleton
    @ReactiveDataSource("roles")
    EntityManager roleEntities() {
        return new EntityManager(UserRole.class);
    }

    @Shutdown
    void close() {
        Future.join(books.close(), roles.close()).await();
    }
}
