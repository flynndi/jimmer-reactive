package io.github.flynndi.jimmer.reactive.spring;

import org.babyfish.jimmer.meta.ImmutableProp;
import org.babyfish.jimmer.meta.TypedProp;
import org.babyfish.jimmer.sql.DissociateAction;
import org.babyfish.jimmer.sql.ast.mutation.DeleteMode;
import org.babyfish.jimmer.sql.ast.mutation.DeleteResult;

import io.github.flynndi.jimmer.reactive.ReactiveDeleteCommand;
import reactor.core.publisher.Mono;

public final class ReactorDeleteCommand implements ReactorExecutable<DeleteResult> {

    private final ReactorJSqlClient owner;
    private final ReactiveDeleteCommand delegate;

    ReactorDeleteCommand(ReactorJSqlClient owner, ReactiveDeleteCommand delegate) {
        this.owner = owner;
        this.delegate = delegate;
    }

    public ReactorDeleteCommand setMode(DeleteMode mode) {
        return new ReactorDeleteCommand(owner, delegate.setMode(mode));
    }

    public ReactorDeleteCommand setDissociateAction(TypedProp.Reference<?, ?> prop, DissociateAction action) {
        return new ReactorDeleteCommand(owner, delegate.setDissociateAction(prop, action));
    }

    public ReactorDeleteCommand setDissociateAction(ImmutableProp prop, DissociateAction action) {
        return new ReactorDeleteCommand(owner, delegate.setDissociateAction(prop, action));
    }

    public ReactorDeleteCommand setTransactionRequired(boolean required) {
        return new ReactorDeleteCommand(owner, delegate.setTransactionRequired(required));
    }

    @Override
    public Mono<DeleteResult> execute() {
        return owner.submit(scope -> scope.bind(delegate).execute());
    }
}
