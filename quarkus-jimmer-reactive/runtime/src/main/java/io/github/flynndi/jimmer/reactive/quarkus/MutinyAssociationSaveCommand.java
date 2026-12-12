package io.github.flynndi.jimmer.reactive.quarkus;

import io.github.flynndi.jimmer.reactive.ReactiveAssociationSaveCommand;
import io.smallrye.mutiny.Uni;
import org.jspecify.annotations.Nullable;

public final class MutinyAssociationSaveCommand implements MutinyExecutable<Integer> {

    private final ReactiveAssociationSaveCommand delegate;

    MutinyAssociationSaveCommand(ReactiveAssociationSaveCommand delegate) {
        this.delegate = delegate;
    }

    public MutinyAssociationSaveCommand ignoreConflict(@Nullable Boolean ignoreConflict) {
        return new MutinyAssociationSaveCommand(delegate.ignoreConflict(ignoreConflict));
    }

    public MutinyAssociationSaveCommand deleteUnnecessary(@Nullable Boolean deleteUnnecessary) {
        return new MutinyAssociationSaveCommand(delegate.deleteUnnecessary(deleteUnnecessary));
    }

    @Override
    public Uni<Integer> execute() {
        return Uni.createFrom().completionStage(delegate::execute);
    }
}
