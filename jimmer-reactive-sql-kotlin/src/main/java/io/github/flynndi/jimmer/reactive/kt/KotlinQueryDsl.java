package io.github.flynndi.jimmer.reactive.kt;

import org.babyfish.jimmer.sql.ast.impl.query.MutableRootQueryImpl;
import org.babyfish.jimmer.sql.ast.query.MutableRootQuery;
import org.babyfish.jimmer.sql.ast.table.spi.TableLike;
import org.babyfish.jimmer.sql.kt.ast.query.KMutableQuery;
import org.babyfish.jimmer.sql.kt.ast.query.impl.KMutableRootQueryImpl;
import org.babyfish.jimmer.sql.kt.ast.table.KNonNullTable;

final class KotlinQueryDsl {

    private KotlinQueryDsl() {
    }

    // Jimmer's Kotlin entity receiver is internal in Kotlin. Expose only its construction interface.
    @SuppressWarnings("unchecked")
    static <E> KMutableQuery<KNonNullTable<E>> receiver(MutableRootQuery<?> query) {
        return new KMutableRootQueryImpl.ForEntityImpl<>((MutableRootQueryImpl<TableLike<?>>) query);
    }
}
