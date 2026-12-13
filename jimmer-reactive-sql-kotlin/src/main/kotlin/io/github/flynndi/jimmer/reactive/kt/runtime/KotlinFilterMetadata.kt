package io.github.flynndi.jimmer.reactive.kt.runtime

import org.babyfish.jimmer.lang.Generics
import org.babyfish.jimmer.meta.ImmutableType
import org.babyfish.jimmer.sql.di.AopProxyProvider
import org.babyfish.jimmer.sql.filter.impl.FilterWrapper
import org.babyfish.jimmer.sql.kt.filter.KAssociationIntegrityAssuranceFilter
import org.babyfish.jimmer.sql.kt.filter.KCacheableFilter
import org.babyfish.jimmer.sql.kt.filter.KFilter
import org.babyfish.jimmer.sql.kt.filter.KShardingFilter

/** A DI proxy can erase E. Restore only the metadata, keeping calls on the proxy. */
internal fun <E : Any> KFilter<E>.withMetadata(aop: AopProxyProvider): KFilter<E> {
    fun entity(type: Class<*>) = Generics.getTypeArguments(type, KFilter::class.java).firstOrNull() as? Class<*>
    if (this is FilterWrapper || entity(javaClass) != null) return this
    val type = aop.getTargetClass(this) ?: return this
    val target = entity(type) ?: return this
    val metadata =
        object : FilterWrapper {
            override fun getFilterType() = type

            override fun getImmutableType(): ImmutableType = ImmutableType.get(target)
        }

    // Jimmer selects the Java adapter by these interfaces. Preserve every combination
    // without introducing another dynamic proxy or bypassing cache invalidation callbacks.
    val sharding = this is KShardingFilter<*>
    val integrity = this is KAssociationIntegrityAssuranceFilter<*>
    val filter = this
    return if (filter is KCacheableFilter<E>) {
        when {
            sharding && integrity ->
                object :
                    KCacheableFilter<E> by filter,
                    FilterWrapper by metadata,
                    KShardingFilter<E>,
                    KAssociationIntegrityAssuranceFilter<E> {}
            sharding -> object : KCacheableFilter<E> by filter, FilterWrapper by metadata, KShardingFilter<E> {}
            integrity ->
                object : KCacheableFilter<E> by filter, FilterWrapper by metadata, KAssociationIntegrityAssuranceFilter<E> {}
            else -> object : KCacheableFilter<E> by filter, FilterWrapper by metadata {}
        }
    } else {
        when {
            sharding && integrity ->
                object :
                    KFilter<E> by filter,
                    FilterWrapper by metadata,
                    KShardingFilter<E>,
                    KAssociationIntegrityAssuranceFilter<E> {}
            sharding -> object : KFilter<E> by filter, FilterWrapper by metadata, KShardingFilter<E> {}
            integrity -> object : KFilter<E> by filter, FilterWrapper by metadata, KAssociationIntegrityAssuranceFilter<E> {}
            else -> object : KFilter<E> by filter, FilterWrapper by metadata {}
        }
    }
}
