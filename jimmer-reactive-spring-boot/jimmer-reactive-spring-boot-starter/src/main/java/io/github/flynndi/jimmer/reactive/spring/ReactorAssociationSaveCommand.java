package io.github.flynndi.jimmer.reactive.spring;

import org.jspecify.annotations.Nullable;

import io.github.flynndi.jimmer.reactive.ReactiveAssociationSaveCommand;
import reactor.core.publisher.Mono;

public final class ReactorAssociationSaveCommand implements ReactorExecutable<Integer> {

    private final ReactorJSqlClient owner;
    private final ReactiveAssociationSaveCommand delegate;

    ReactorAssociationSaveCommand(ReactorJSqlClient owner, ReactiveAssociationSaveCommand delegate) {
        this.owner = owner;
        this.delegate = delegate;
    }

    public ReactorAssociationSaveCommand ignoreConflict(@Nullable Boolean ignoreConflict) {
        return new ReactorAssociationSaveCommand(owner, delegate.ignoreConflict(ignoreConflict));
    }

    public ReactorAssociationSaveCommand deleteUnnecessary(@Nullable Boolean deleteUnnecessary) {
        return new ReactorAssociationSaveCommand(owner, delegate.deleteUnnecessary(deleteUnnecessary));
    }

    @Override
    public Mono<Integer> execute() {
        return owner.submit(scope -> scope.bind(delegate).execute());
    }
}
