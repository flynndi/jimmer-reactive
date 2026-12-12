package io.github.flynndi.jimmer.reactive.impl;

import io.github.flynndi.jimmer.reactive.ReactiveAssociationSaveCommand;
import org.babyfish.jimmer.sql.ast.tuple.Tuple2;
import org.jspecify.annotations.Nullable;

import java.util.List;
import java.util.concurrent.CompletionStage;

record ReactiveAssociationSaveCommandImpl(
        ReactiveAssociationsImpl associations, List<Tuple2<Object, Object>> pairs,
        @Nullable Boolean ignoreConflict, @Nullable Boolean deleteUnnecessary
) implements ReactiveAssociationSaveCommand {

    @Override
    public ReactiveAssociationSaveCommand ignoreConflict(@Nullable Boolean ignore) {
        return new ReactiveAssociationSaveCommandImpl(associations, pairs, ignore, deleteUnnecessary);
    }

    @Override
    public ReactiveAssociationSaveCommand deleteUnnecessary(@Nullable Boolean delete) {
        return new ReactiveAssociationSaveCommandImpl(associations, pairs, ignoreConflict, delete);
    }

    @Override
    public CompletionStage<Integer> execute() {
        return associations.execute(pairs, false,
                ignoreConflict != null ? ignoreConflict : associations.defaultIgnoreConflict(),
                deleteUnnecessary != null ? deleteUnnecessary : associations.defaultDeleteUnnecessary());
    }
}
