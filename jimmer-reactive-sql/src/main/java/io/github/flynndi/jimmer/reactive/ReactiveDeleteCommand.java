// Jimmer Reactive: Retain Jimmer's DeleteCommand options for asynchronous execution.
package io.github.flynndi.jimmer.reactive;

import org.babyfish.jimmer.lang.NewChain;
import org.babyfish.jimmer.meta.ImmutableProp;
import org.babyfish.jimmer.meta.TypedProp;
import org.babyfish.jimmer.sql.DissociateAction;
import org.babyfish.jimmer.sql.ast.mutation.DeleteMode;
import org.babyfish.jimmer.sql.ast.mutation.DeleteResult;

/**
 * Immutable deletion by authorized IDs. User filters, including tenant filters, are bypassed.
 * The caller owns the transaction for cascaded changes.
 */
public interface ReactiveDeleteCommand extends ReactiveExecutable<DeleteResult> {

    @NewChain
    ReactiveDeleteCommand setMode(DeleteMode mode);

    @NewChain
    default ReactiveDeleteCommand setDissociateAction(TypedProp.Reference<?, ?> prop, DissociateAction action) {
        return setDissociateAction(prop.unwrap(), action);
    }

    @NewChain
    ReactiveDeleteCommand setDissociateAction(ImmutableProp prop, DissociateAction action);

    @NewChain
    ReactiveDeleteCommand setTransactionRequired(boolean required);
}
