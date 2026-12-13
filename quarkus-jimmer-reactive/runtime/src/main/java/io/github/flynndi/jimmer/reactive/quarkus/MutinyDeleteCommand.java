package io.github.flynndi.jimmer.reactive.quarkus;

import org.babyfish.jimmer.meta.ImmutableProp;
import org.babyfish.jimmer.meta.TypedProp;
import org.babyfish.jimmer.sql.DissociateAction;
import org.babyfish.jimmer.sql.ast.mutation.DeleteMode;
import org.babyfish.jimmer.sql.ast.mutation.DeleteResult;

import io.github.flynndi.jimmer.reactive.ReactiveDeleteCommand;
import io.smallrye.mutiny.Uni;

public final class MutinyDeleteCommand implements MutinyExecutable<DeleteResult> {

    private final ReactiveDeleteCommand delegate;

    MutinyDeleteCommand(ReactiveDeleteCommand delegate) {
        this.delegate = delegate;
    }

    public MutinyDeleteCommand setMode(DeleteMode mode) {
        return new MutinyDeleteCommand(delegate.setMode(mode));
    }

    public MutinyDeleteCommand setDissociateAction(TypedProp.Reference<?, ?> prop, DissociateAction action) {
        return new MutinyDeleteCommand(delegate.setDissociateAction(prop, action));
    }

    public MutinyDeleteCommand setDissociateAction(ImmutableProp prop, DissociateAction action) {
        return new MutinyDeleteCommand(delegate.setDissociateAction(prop, action));
    }

    public MutinyDeleteCommand setTransactionRequired(boolean required) {
        return new MutinyDeleteCommand(delegate.setTransactionRequired(required));
    }

    @Override
    public Uni<DeleteResult> execute() {
        return Uni.createFrom().completionStage(delegate::execute);
    }
}
