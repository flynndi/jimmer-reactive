package io.github.flynndi.jimmer.reactive.impl;

import java.util.ArrayList;
import java.util.List;

import org.babyfish.jimmer.ImmutableObjects;
import org.babyfish.jimmer.impl.util.Classes;
import org.babyfish.jimmer.meta.ImmutableProp;
import org.babyfish.jimmer.meta.TargetLevel;
import org.babyfish.jimmer.runtime.ImmutableSpi;
import org.babyfish.jimmer.sql.KeyUniqueConstraint;
import org.babyfish.jimmer.sql.ManyToOne;
import org.babyfish.jimmer.sql.ast.impl.mutation.GeneratedIds;
import org.babyfish.jimmer.sql.ast.impl.mutation.InsertPlan;
import org.babyfish.jimmer.sql.ast.impl.mutation.Shape;
import org.babyfish.jimmer.sql.ast.impl.query.FilterLevel;
import org.babyfish.jimmer.sql.ast.impl.query.MutableRootQueryImpl;
import org.babyfish.jimmer.sql.ast.impl.query.QueryPlan;
import org.babyfish.jimmer.sql.ast.impl.render.BatchSqlBuilder;
import org.babyfish.jimmer.sql.ast.impl.value.PropertyGetter;
import org.babyfish.jimmer.sql.ast.mutation.QueryReason;
import org.babyfish.jimmer.sql.ast.mutation.SaveMode;
import org.babyfish.jimmer.sql.ast.table.Table;
import org.babyfish.jimmer.sql.exception.SaveException;
import org.babyfish.jimmer.sql.meta.SingleColumn;
import org.babyfish.jimmer.sql.meta.UserIdGenerator;
import org.babyfish.jimmer.sql.meta.impl.IdentityIdGenerator;
import org.babyfish.jimmer.sql.runtime.ExecutionPurpose;
import org.babyfish.jimmer.sql.runtime.MutationPath;
import org.babyfish.jimmer.sql.runtime.ReactiveJSqlClientImplementor;
import org.jspecify.annotations.Nullable;

/** Loaded columns and conflict identity of one single-table save. */
final class ScalarSaveSql {

    record Statement(String sql, List<Integer> positions, List<Object> args) {
    }

    final ReactiveJSqlClientImplementor client;
    final ImmutableSpi entity;
    final SaveMode mode;
    final String table;
    final PropertyGetter id;
    final @Nullable PropertyGetter version;
    final @Nullable Integer expectedVersion;
    final boolean hasId;
    final boolean overrideIdentity;
    final @Nullable String sequenceSql;
    final @Nullable PropertyGetter match;
    final @Nullable PropertyGetter discriminatorGuard;
    final List<PropertyGetter> cleared;
    final List<PropertyGetter> inserted;
    final List<PropertyGetter> updated;
    final List<PropertyGetter> returning;

    ScalarSaveSql(ReactiveJSqlClientImplementor client, ImmutableSpi entity, ReactiveSaveOptions options,
            List<PropertyGetter> returning) {
        this.client = client;
        this.entity = entity;
        this.mode = options.mode();
        var type = entity.__type();
        var strategy = client.getMetadataStrategy();
        var idProp = type.getIdProp();
        if (type.getLogicalDeletedInfo() != null || !type.getMappedIds().isEmpty() ||
                !GeneratedIds.supports(idProp) || client.getScalarProvider(idProp) != null) {
            throw new UnsupportedOperationException(
                    "Expected a single table with a supported scalar ID for " + type);
        }
        table = type.getTableName(strategy);
        var full = Shape.fullOf(client, type.getJavaClass());
        id = full.getIdGetters().getFirst();
        hasId = entity.__isLoaded(idProp.getId());
        var generator = client.getGeneratorContext().getIdGenerator(type);
        boolean identity = generator instanceof IdentityIdGenerator;
        overrideIdentity = hasId && identity;
        sequenceSql = mode == SaveMode.UPDATE_ONLY ? null : GeneratedIds.sequenceSql(client, entity);
        if (!hasId && !identity && sequenceSql == null && !(generator instanceof UserIdGenerator<?>)
                && mode != SaveMode.UPDATE_ONLY) {
            throw new UnsupportedOperationException("A generated ID or an explicit ID is required for " + type);
        }
        for (var prop : type.getProps().values()) {
            if (prop.isView() || prop.isFormula() || prop.isTransient())
                continue;
            if (!entity.__isLoaded(prop.getId())) {
                if (mode != SaveMode.UPDATE_ONLY && prop != type.getVersionProp() && prop.getDefaultValueRef() != null) {
                    throw new UnsupportedOperationException("Automatic defaults are not supported for " + prop);
                }
                continue;
            }
            if (!prop.isColumnDefinition() || !(prop.getStorage(strategy) instanceof SingleColumn)) {
                throw new UnsupportedOperationException("Unsupported save property " + prop);
            }
            if (prop.isAssociation(TargetLevel.ENTITY)) {
                var target = entity.__get(prop.getId());
                if (prop.isRemote() || prop.getPrimaryAnnotationType() != ManyToOne.class ||
                        (target != null && !ImmutableObjects.isIdOnly(target))) {
                    throw new UnsupportedOperationException("Expected a local ID-only reference for " + prop);
                }
            }
        }
        var versionProp = type.getVersionProp();
        version = full.getVersionGetter();
        if (version != null && (Classes.boxTypeOf(versionProp.getReturnClass()) != Integer.class ||
                client.getScalarProvider(versionProp) != null)) {
            throw new UnsupportedOperationException("Expected an integer version for " + type);
        }
        expectedVersion = versionProp != null && entity.__isLoaded(versionProp.getId())
                ? (Integer) entity.__get(versionProp.getId())
                : null;
        var loaded = Shape.of(client, entity, ImmutableProp::isColumnDefinition);
        match = hasId ? id : mode == SaveMode.INSERT_ONLY ? null : naturalKey(loaded);
        if (match == null && mode != SaveMode.INSERT_ONLY && mode != SaveMode.NON_IDEMPOTENT_UPSERT) {
            throw new SaveException.NeitherIdNorKey(MutationPath.root(type), "Saving " + type + " requires an ID or a key");
        }
        if (!hasId && match != null && mode != SaveMode.UPDATE_ONLY && !client.getDialect().isUpsertReturningSupported())
            requireUniqueKey(entity);
        var columns = new ArrayList<>(loaded.getColumnDefinitionGetters());
        var discriminator = full.getSingleTableDiscriminator(entity);
        if (discriminator != null) {
            if (!hasId && match != null) {
                throw new UnsupportedOperationException("Single-table inheritance updates require an ID for " + type);
            }
            // ScalarPropertyGetter obtains the value from the concrete type even when the draft omits it.
            columns.removeIf(g -> g.prop().isDiscriminator());
            columns.add(hasId ? 1 : 0, discriminator);
            boolean change = options.typeChangeAllowed() && mode != SaveMode.INSERT_IF_ABSENT &&
                    mode != SaveMode.INSERT_ONLY && canChangeType();
            discriminatorGuard = change ? null : discriminator;
            cleared = change ? redundantSingleTableGetters() : List.of();
        } else {
            discriminatorGuard = null;
            cleared = List.of();
        }
        updated = columns.stream().filter(g -> g != discriminatorGuard && !g.prop().isId() && !g.prop().isVersion() &&
                (match == null || g.prop() != match.prop())).toList();
        if (sequenceSql != null || !hasId && generator instanceof UserIdGenerator<?> && mode != SaveMode.UPDATE_ONLY) {
            columns.addFirst(id);
        }
        if (version != null && expectedVersion == null) {
            columns.add(version);
        }
        inserted = List.copyOf(columns);
        // As in SaveReturningFactory.unresolvedFetcherProps, only a direct assignment
        // makes a value known. A key used for matching or an incremented version does not.
        // A narrow Fetcher must not leave the pre-update version in a transaction event.
        if (version != null && !returning.isEmpty() && client.hasTransactionListeners(type) &&
                returning.stream().noneMatch(column -> column.prop() == versionProp)) {
            returning = new ArrayList<>(returning);
            returning.add(version);
        }
        if (returning.isEmpty() || options.saveResultReadsAllProperties() || mode == SaveMode.INSERT_ONLY) {
            this.returning = returning;
        } else {
            var known = mode == SaveMode.INSERT_IF_ABSENT ? inserted : updated;
            this.returning = returning.stream()
                    .filter(g -> known.stream().noneMatch(k -> k.prop() == g.prop() && entity.__isLoaded(k.prop().getId())))
                    .toList();
        }
        if (inserted.isEmpty()) {
            throw new UnsupportedOperationException("No loaded columns to save for " + type);
        }
    }

    // Subtype columns are nullable in the shared table. A partial patch must not create
    // a different subtype missing one of its mandatory values.
    private boolean canChangeType() {
        var type = entity.__type();
        var common = type.getInheritanceInfo().getRootType().getProps();
        for (var prop : type.getProps().values()) {
            if (!common.containsKey(prop.getName()) && prop.isColumnDefinition() &&
                    !prop.isNullable() && !entity.__isLoaded(prop.getId())) {
                return false;
            }
        }
        return true;
    }

    // Same rule as Jimmer Operator: retain the target type and all its ancestors.
    private List<PropertyGetter> redundantSingleTableGetters() {
        var type = entity.__type();
        var getters = new ArrayList<PropertyGetter>();
        for (var other : type.getInheritanceInfo().getRootType().getAllDerivedTypes()) {
            if (other.isAssignableFrom(type))
                continue;
            for (var prop : other.getDeclaredProps().values()) {
                if (prop.isColumnDefinition() && !prop.isId() && !prop.isVersion() && !prop.isDiscriminator()) {
                    getters.addAll(PropertyGetter.propertyGetters(client, prop));
                }
            }
        }
        return List.copyOf(getters);
    }

    private @Nullable PropertyGetter naturalKey(Shape loaded) {
        var prop = naturalKeyProp(client, entity);
        if (prop == null)
            return null;
        var getters = loaded.propertyGetters(prop);
        if (getters.size() != 1)
            throw new UnsupportedOperationException("Expected one column for " + prop);
        return getters.getFirst();
    }

    static @Nullable ImmutableProp naturalKeyProp(ReactiveJSqlClientImplementor client, ImmutableSpi entity) {
        var keys = entity.__type().getKeyMatcher().matchedKeyProps(entity);
        if (keys.isEmpty())
            return null;
        if (keys.size() != 1) {
            throw new UnsupportedOperationException("Expected a single scalar key for " + entity.__type());
        }
        var prop = keys.iterator().next();
        if (!prop.isScalar(TargetLevel.ENTITY))
            throw new UnsupportedOperationException("Expected a scalar key for " + prop);
        if (entity.__get(prop.getId()) == null) {
            var constraint = entity.__type().getJavaClass().getAnnotation(KeyUniqueConstraint.class);
            if (constraint == null || !constraint.isNullNotDistinct()
                    || !client.getDialect().isUpsertWithNullableKeySupported())
                throw new UnsupportedOperationException("Cannot match a null key without NULLS NOT DISTINCT for " + prop);
        }
        return prop;
    }

    static void requireUniqueKey(ImmutableSpi entity) {
        if (!entity.__type().getJavaClass().isAnnotationPresent(KeyUniqueConstraint.class))
            throw new UnsupportedOperationException("Saving by key requires @KeyUniqueConstraint for " + entity.__type());
    }

    // Same conflict-target checks as PreHandler. MySQL cannot name the unique key to update.
    boolean canUpsert() {
        var dialect = client.getDialect();
        if (!dialect.isUpsertSupported() || sequenceSql != null || match == null ||
                expectedVersion != null && !dialect.isUpsertWithOptimisticLockSupported() ||
                discriminatorGuard != null && !dialect.isUpsertWithUpdateWhereSupported())
            return false;
        var type = entity.__type();
        if (hasId)
            return dialect.isUpsertWithMultipleUniqueConstraintSupported() || type.getKeyMatcher().toMap().isEmpty();
        var constraint = type.getJavaClass().getAnnotation(KeyUniqueConstraint.class);
        if (constraint == null || !dialect.isNoIdUpsertSupported())
            return false;
        return dialect.isUpsertWithMultipleUniqueConstraintSupported() ||
                constraint.noMoreUniqueConstraints() && type.getKeyMatcher().toMap().size() == 1 && !inserted.contains(id);
    }

    boolean needsLookup() {
        if (mode == SaveMode.UPDATE_ONLY || !canUpsert() || version != null || (hasId && !hasAssignments()) ||
                mode == SaveMode.INSERT_IF_ABSENT && !client.getDialect().isUpsertReturningSupported()) {
            return true;
        }
        // PostgreSQL checks NOT NULL before ON CONFLICT. A sparse update can still match an existing row.
        for (var prop : entity.__type().getProps().values()) {
            if (prop.isColumnDefinition() && !prop.isId() && !prop.isDiscriminator() && !prop.isNullable() &&
                    !prop.hasDatabaseDefaultValue() && prop.getDefaultValueRef() == null && !entity.__isLoaded(prop.getId())) {
                return true;
            }
        }
        return false;
    }

    static boolean requiresLockedLookup(ReactiveJSqlClientImplementor client, SaveMode mode) {
        return mode != SaveMode.UPDATE_ONLY && mode != SaveMode.INSERT_ONLY &&
                (!client.getDialect().isUpsertSupported() || !client.getDialect().isUpsertReturningSupported());
    }

    boolean needsTransaction() {
        return match != null && requiresLockedLookup(client, mode) && (needsLookup() || !hasId);
    }

    QueryPlan<?> lookup() {
        var inheritance = entity.__type().getInheritanceInfo();
        var type = inheritance != null ? inheritance.getRootType() : entity.__type();
        var query = new MutableRootQueryImpl<Table<?>>(client, type,
                ExecutionPurpose.command(QueryReason.NONE), FilterLevel.IGNORE_USER_FILTERS);
        Table<?> table = query.getTable();
        var prop = match.prop();
        var value = entity.__get(prop.getId());
        var column = table.get(prop.getName());
        query.where(value == null ? column.isNull() : column.eq(value));
        if (discriminatorGuard != null) {
            return QueryPlan.prepare(
                    query.select(table.getId(), table.get(inheritance.getDiscriminatorProp())).forUpdate(needsTransaction()));
        }
        return QueryPlan.prepare(query.select(table.getId()).forUpdate(needsTransaction()));
    }

    boolean hasAssignments() {
        return !updated.isEmpty() || expectedVersion != null;
    }

    Statement update(Object resolvedId) {
        var b = BatchSqlBuilder.withVariablePositions(client);
        var context = new ScalarUpdateContext(this, b, resolvedId);
        if (returning.isEmpty())
            client.getDialect().update(context);
        else
            client.getDialect().updateReturning(context);
        return build(b, entity);
    }

    InsertPlan insert() {
        var builder = BatchSqlBuilder.withVariablePositions(client);
        return InsertPlan.scalar(client, GeneratedIds.forInsert(client, entity), builder,
                new ScalarUpsertContext(this, builder, false), sequenceSql);
    }

    Statement upsert() {
        var builder = BatchSqlBuilder.withVariablePositions(client);
        client.getDialect().upsert(new ScalarUpsertContext(this, builder, true));
        return build(builder, GeneratedIds.forInsert(client, entity));
    }

    private Statement build(BatchSqlBuilder builder, ImmutableSpi input) {
        var result = builder.build();
        return new Statement(result.get_1(), result.get_3(), result.get_2().variables(input));
    }
}
