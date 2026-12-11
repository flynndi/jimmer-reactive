// Jimmer Reactive: Preserve the upstream Kotlin getter descriptor with a covariant return.
package org.babyfish.jimmer.sql.ast.impl.query;

import org.babyfish.jimmer.sql.ast.impl.AstContext;
import org.babyfish.jimmer.sql.runtime.JSqlClientImplementor;

public interface MutableStatementImplementor {

    /** Return descriptor used by the precompiled Kotlin subquery DSL. */
    JSqlClientImplementor getSqlClient();

    boolean hasVirtualPredicate();

    void resolveVirtualPredicate(AstContext ctx);
}
