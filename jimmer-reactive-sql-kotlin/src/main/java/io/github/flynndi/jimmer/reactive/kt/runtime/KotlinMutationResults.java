package io.github.flynndi.jimmer.reactive.kt.runtime;

import org.babyfish.jimmer.sql.ast.mutation.BatchSaveResult;
import org.babyfish.jimmer.sql.ast.mutation.DeleteResult;
import org.babyfish.jimmer.sql.ast.mutation.SimpleSaveResult;
import org.babyfish.jimmer.sql.kt.ast.mutation.KBatchSaveResult;
import org.babyfish.jimmer.sql.kt.ast.mutation.KDeleteResult;
import org.babyfish.jimmer.sql.kt.ast.mutation.KSimpleSaveResult;
import org.babyfish.jimmer.sql.kt.ast.mutation.impl.KBatchSaveResultImpl;
import org.babyfish.jimmer.sql.kt.ast.mutation.impl.KDeleteResultImpl;
import org.babyfish.jimmer.sql.kt.ast.mutation.impl.KSimpleSaveResultImpl;

/** Reuse Jimmer's Kotlin result views, including KClass and KProperty affected-row lookups. */
public final class KotlinMutationResults {

    private KotlinMutationResults() {
    }

    public static KDeleteResult wrap(DeleteResult result) {
        return new KDeleteResultImpl(result);
    }

    public static <E> KSimpleSaveResult<E> wrap(SimpleSaveResult<E> result) {
        return new KSimpleSaveResultImpl<>(result);
    }

    public static <E> KBatchSaveResult<E> wrap(BatchSaveResult<E> result) {
        return new KBatchSaveResultImpl<>(result);
    }
}
