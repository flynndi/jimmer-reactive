package io.github.flynndi.jimmer.reactive.spring.postgres.config

import io.github.flynndi.jimmer.reactive.kt.model.*
import io.github.flynndi.jimmer.reactive.runtime.ReactiveCustomizer
import io.github.flynndi.jimmer.reactive.runtime.ReactiveInitializer
import io.github.flynndi.jimmer.reactive.spring.ReactorJSqlClient
import io.github.flynndi.jimmer.reactive.spring.ReactorKCustomizer
import io.github.flynndi.jimmer.reactive.spring.ReactorKInitializer
import io.github.flynndi.jimmer.reactive.spring.ReactorKSqlClient
import io.github.flynndi.jimmer.reactive.spring.postgres.support.PostgresKotlinTestSupport
import java.util.concurrent.CompletableFuture
import org.babyfish.jimmer.sql.kt.ast.expression.eq
import org.babyfish.jimmer.sql.kt.ast.expression.exists
import org.babyfish.jimmer.sql.kt.filter.KFilterArgs
import org.babyfish.jimmer.sql.kt.filter.KShardingFilter
import org.babyfish.jimmer.sql.runtime.ReactiveJSqlClientImplementor
import org.junit.jupiter.api.Assertions.*
import org.junit.jupiter.api.Test
import org.springframework.aop.framework.ProxyFactory
import reactor.core.publisher.Mono

internal class ReactorKConfigurationTest : PostgresKotlinTestSupport() {

    @Test
    fun languageSelectsCallbacksAndBothClientsShareOneRuntime() {
        val callbacks = mutableListOf<Any>()
        context(" KoTlIn ") { ctx ->
                with(ctx.beanFactory) {
                    registerSingleton("javaCustomizer", ReactiveCustomizer { error("unexpected Java customizer") })
                    registerSingleton("javaInitializer", ReactiveInitializer { error("unexpected Java initializer") })
                    registerSingleton(
                        "customizer",
                        ReactorKCustomizer {
                            callbacks += "customize"
                            it.setDefaultBatchSize(27)
                        },
                    )
                    registerSingleton("initializer", ReactorKInitializer { callbacks += it })
                }
            }
            .use { ctx ->
                val kotlin = ctx.getBean(ReactorKSqlClient::class.java)
                val java = ctx.getBean(ReactorJSqlClient::class.java)
                assertEquals(listOf("customize", kotlin), callbacks)
                assertSame(java.caches, kotlin.caches)
                assertEquals(
                    27,
                    await(
                        java.execute {
                            CompletableFuture.completedFuture((it as ReactiveJSqlClientImplementor).defaultBatchSize)
                        }
                    ),
                )
            }
    }

    @Test
    fun javaModeIgnoresKotlinExtensionsEvenWhenTheDslIsPresent() {
        context("JaVa") { ctx ->
                ctx.beanFactory.registerSingleton("customizer", ReactorKCustomizer { error("unexpected Kotlin customizer") })
            }
            .use { ctx ->
                assertTrue(ctx.getBeansOfType(ReactorKSqlClient::class.java).isEmpty())
                assertEquals(1, ctx.getBeansOfType(ReactorJSqlClient::class.java).size)
            }
    }

    @Test
    fun userDefinedKotlinClientTakesPrecedence() {
        context { ctx ->
                ctx.beanFactory.registerSingleton("mine", sql)
                ctx.beanFactory.registerSingleton("initializer", ReactorKInitializer { error("unexpected initializer") })
            }
            .use { assertSame(sql, it.getBean(ReactorKSqlClient::class.java)) }
    }

    @Test
    fun proxiedFiltersApplyToBothClientsAndCanBeSelectedPerSubscriber() {
        await(
            db.sql(
                    """
            insert into book_store values (10), (20);
            insert into book(name, store_id) values ('Jimmer', 10), ('Reactor', 20)
        """
                )
                .then()
        )
        val proxy = ProxyFactory(StoreFilter()).getProxy()
        context { it.beanFactory.registerSingleton("stores", proxy) }
            .use { ctx ->
                val kotlin = ctx.getBean(ReactorKSqlClient::class.java)
                val java = ctx.getBean(ReactorJSqlClient::class.java)
                assertNull(await(java.findById(BookStore::class.java, 20L)))
                val lookup = Mono.deferContextual { subscriber ->
                    val view = if (subscriber.hasKey("all")) kotlin.filters { disableByTypes(StoreFilter::class) } else kotlin
                    view.findById(BookStore::class, 20L)
                }
                assertNull(await(lookup))
                assertEquals(20L, await(lookup.contextWrite { it.put("all", true) }).id)
                assertNull(await(lookup))
                assertEquals(listOf(10L), await(kotlin.executeQuery(BookStore::class) { select(table.id) }))
            }
    }

    private class StoreFilter : KShardingFilter<BookStore> {
        override fun filter(args: KFilterArgs<BookStore>) {
            args.where(
                exists(
                    args.wildSubQueries.forEntity(Book::class) {
                        where(table.storeId eq parentTable.id, table.name eq "Jimmer")
                    }
                )
            )
        }
    }
}
