package io.github.flynndi.jimmer.reactive.spring.filter

import io.github.flynndi.jimmer.reactive.kt.model.Book
import io.github.flynndi.jimmer.reactive.kt.runtime.KotlinFilters
import org.babyfish.jimmer.meta.ImmutableType
import org.babyfish.jimmer.sql.event.EntityEvent
import org.babyfish.jimmer.sql.filter.AssociationIntegrityAssuranceFilter
import org.babyfish.jimmer.sql.filter.CacheableFilter
import org.babyfish.jimmer.sql.filter.ShardingFilter
import org.babyfish.jimmer.sql.filter.impl.FilterWrapper
import org.babyfish.jimmer.sql.kt.filter.*
import org.junit.jupiter.api.Assertions.*
import org.junit.jupiter.api.Test
import org.springframework.aop.framework.ProxyFactory
import org.springframework.aop.support.AopUtils

class KotlinFilterMetadataTest {

    private class TenantFilter : KCacheableFilter<Book>, KShardingFilter<Book>, KAssociationIntegrityAssuranceFilter<Book> {
        override fun getParameters() = sortedMapOf<String, Any>("tenant" to 11)

        override fun isAffectedBy(e: EntityEvent<*>) = false

        override fun filter(args: KFilterArgs<Book>) = Unit
    }

    @Test
    fun javaAdapterPreservesSpecializedInterfacesAndDelegationThroughSpringProxy() {
        val proxy = ProxyFactory(TenantFilter()).getProxy() as KFilter<*>
        val java = KotlinFilters.toJavaFilter(proxy, AopUtils::getTargetClass)
        assertTrue(java is ShardingFilter<*>)
        assertTrue(java is AssociationIntegrityAssuranceFilter<*>)
        assertEquals(11, (java as CacheableFilter<*>).parameters["tenant"])
        assertSame(ImmutableType.get(Book::class.java), (java as FilterWrapper).immutableType)
        assertEquals(TenantFilter::class.java, java.filterType)
    }
}
