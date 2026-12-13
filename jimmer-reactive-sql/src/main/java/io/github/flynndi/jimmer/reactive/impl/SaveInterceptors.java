// Jimmer Reactive: Run PreHandler-style draft callbacks only after the original rows have arrived.
package io.github.flynndi.jimmer.reactive.impl;

import java.util.ArrayList;
import java.util.Collections;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;

import org.babyfish.jimmer.ImmutableObjects;
import org.babyfish.jimmer.meta.ImmutableProp;
import org.babyfish.jimmer.runtime.DraftSpi;
import org.babyfish.jimmer.runtime.ImmutableSpi;
import org.babyfish.jimmer.runtime.Internal;
import org.babyfish.jimmer.sql.DraftInterceptor;
import org.babyfish.jimmer.sql.ast.impl.mutation.GeneratedIds;
import org.babyfish.jimmer.sql.ast.mutation.SaveMode;
import org.babyfish.jimmer.sql.exception.SaveException;
import org.babyfish.jimmer.sql.runtime.MutationPath;
import org.babyfish.jimmer.sql.runtime.ReactiveJSqlClientImplementor;
import org.jspecify.annotations.Nullable;

final class SaveInterceptors {

    private SaveInterceptors() {
    }

    record Change<E>(E entity, @Nullable ImmutableSpi original, boolean rejected) {
        @Nullable
        Object existingId() {
            return original != null ? original.__get(original.__type().getIdProp().getId()) : null;
        }

        SaveMode writeMode(SaveMode requested) {
            if (original == null)
                return requested == SaveMode.UPDATE_ONLY ? requested : SaveMode.INSERT_ONLY;
            return requested == SaveMode.INSERT_IF_ABSENT ? requested : SaveMode.UPDATE_ONLY;
        }
    }

    static <E> CompletionStage<List<Change<E>>> prepare(ReactiveJSqlClientImplementor client,
            StatementExecution statements, List<E> inputs, ReactiveSaveOptions options, boolean trigger) {
        var type = ((ImmutableSpi) inputs.getFirst()).__type();
        var interceptor = client.getDraftInterceptor(type);
        var changes = new ArrayList<Change<E>>(inputs.size());
        CompletionStage<Void> stage = CompletableFuture.completedFuture(null);
        for (int start = 0; start < inputs.size();) {
            int end = start + Math.min(client.getDefaultBatchSize(), inputs.size() - start);
            var batch = inputs.subList(start, end);
            stage = stage.thenCompose(
                    unused -> InterceptorOriginals.load(client, statements, batch, interceptor, options.mode(), trigger)
                            .thenAccept(originals -> {
                                statements.checkCancelled();
                                if (interceptor == null) {
                                    for (int i = 0; i < batch.size(); i++) {
                                        var row = originals.get(i);
                                        var rejected = row != null && row.__type() != type && !options.typeChangeAllowed();
                                        changes.add(new Change<>(batch.get(i), row, rejected));
                                    }
                                } else {
                                    changes.addAll(apply(client, interceptor, batch, originals, options.mode(),
                                            options.typeChangeAllowed()));
                                }
                            }));
            start = end;
        }
        return stage.thenApply(unused -> changes);
    }

    static <E> List<E> inserts(ReactiveJSqlClientImplementor client, List<E> inputs) {
        if (inputs.isEmpty())
            return inputs;
        var interceptor = client.getDraftInterceptor(((ImmutableSpi) inputs.getFirst()).__type());
        if (interceptor == null)
            return inputs;
        var result = new ArrayList<E>(inputs.size());
        for (int start = 0; start < inputs.size();) {
            int end = start + Math.min(client.getDefaultBatchSize(), inputs.size() - start);
            var batch = inputs.subList(start, end);
            var changes = apply(client, interceptor, batch, Collections.nCopies(batch.size(), null), SaveMode.INSERT_ONLY,
                    false);
            for (var change : changes)
                result.add(change.entity());
            start = end;
        }
        return result;
    }

    @SuppressWarnings("unchecked")
    private static <E> List<Change<E>> apply(ReactiveJSqlClientImplementor client, DraftInterceptor<?, ?> interceptor,
            List<E> inputs, List<ImmutableSpi> originals, SaveMode mode, boolean typeChangeAllowed) {
        var type = ((ImmutableSpi) inputs.getFirst()).__type();
        var id = type.getIdProp();
        var bases = new ArrayList<ImmutableSpi>(inputs.size());
        var firstIndex = new IdentityHashMap<ImmutableSpi, Integer>();
        var items = new ArrayList<DraftInterceptor.Item<ImmutableSpi, DraftSpi>>(inputs.size());
        return Internal.requiresNewDraftContext(ctx -> {
            for (int i = 0; i < inputs.size(); i++) {
                var input = (ImmutableSpi) inputs.get(i);
                var original = originals.get(i);
                boolean differentType = original != null && original.__type() != type;
                if (differentType && !typeChangeAllowed ||
                        original == null && mode == SaveMode.UPDATE_ONLY ||
                        original != null && mode == SaveMode.INSERT_IF_ABSENT ||
                        interceptor.ignoreIdOnly() && ImmutableObjects.isIdOnly(input)) {
                    bases.add(null);
                    continue;
                }
                var group = type.getKeyMatcher().match(input);
                var state = new DraftInterceptor.Item.State(group, ImmutableObjects.isIdOnly(input),
                        SavePreProcessors.isKeyOnly(input, group));
                var base = original == null ? GeneratedIds.forInsert(client, input) : input;
                bases.add(base);
                if (firstIndex.putIfAbsent(base, i) != null)
                    continue;
                DraftSpi draft = ctx.toDraftObject(base);
                if (original != null && !base.__isLoaded(id.getId())) {
                    draft.__set(id.getId(), original.__get(id.getId()));
                }
                var version = type.getVersionProp();
                if (original == null && version != null && !draft.__isLoaded(version.getId())) {
                    draft.__set(version.getId(), 0);
                }
                // The previous subtype cannot be passed to the new subtype's interceptor.
                items.add(new DraftInterceptor.Item<>(draft, differentType ? null : original, state));
            }
            if (!items.isEmpty()) {
                ((DraftInterceptor<ImmutableSpi, DraftSpi>) interceptor).beforeSaveAll(items);
            }
            var changes = new ArrayList<Change<E>>(inputs.size());
            for (int i = 0; i < inputs.size(); i++) {
                var input = (ImmutableSpi) inputs.get(i);
                var base = bases.get(i);
                var original = originals.get(i);
                if (base == null) {
                    boolean rejected = original != null && original.__type() != type && !typeChangeAllowed;
                    changes.add(new Change<>(inputs.get(i), original, rejected));
                    continue;
                }
                int first = firstIndex.get(base);
                if (first != i) {
                    changes.add(changes.get(first));
                    continue;
                }
                DraftSpi draft = ctx.toDraftObject(base);
                boolean byKey = !input.__isLoaded(id.getId());
                if (byKey && original != null) {
                    checkUnchanged(original, draft, id);
                    // Keep the natural key predicate on UPDATE in case the owner changed concurrently.
                    draft.__unload(id.getId());
                } else {
                    checkUnchanged(base, draft, id);
                }
                if (byKey) {
                    for (var key : type.getKeyMatcher().matchedKeyProps(input))
                        checkUnchanged(input, draft, key);
                }
                changes.add(new Change<>((E) ctx.resolveObject(base), original, false));
            }
            return changes;
        });
    }

    private static void checkUnchanged(ImmutableSpi input, DraftSpi draft, ImmutableProp prop) {
        var id = prop.getId();
        if (input.__isLoaded(id) != draft.__isLoaded(id) ||
                input.__isLoaded(id) && !Objects.equals(input.__get(id), draft.__get(id))) {
            throw new SaveException.IllegalIdGenerator(MutationPath.root(input.__type()),
                    "DraftInterceptor cannot change the identity property " + prop);
        }
    }
}
