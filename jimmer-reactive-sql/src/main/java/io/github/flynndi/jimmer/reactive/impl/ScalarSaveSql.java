package io.github.flynndi.jimmer.reactive.impl;

import org.babyfish.jimmer.ImmutableObjects;
import org.babyfish.jimmer.impl.util.Classes;
import org.babyfish.jimmer.meta.ImmutableProp;
import org.babyfish.jimmer.meta.TargetLevel;
import org.babyfish.jimmer.runtime.ImmutableSpi;
import org.babyfish.jimmer.sql.KeyUniqueConstraint;
import org.babyfish.jimmer.sql.ManyToOne;
import org.babyfish.jimmer.sql.ast.impl.mutation.GeneratedIds;
import org.babyfish.jimmer.sql.ast.impl.mutation.Shape;
import org.babyfish.jimmer.sql.ast.impl.query.FilterLevel;
import org.babyfish.jimmer.sql.ast.impl.query.MutableRootQueryImpl;
import org.babyfish.jimmer.sql.ast.impl.query.QueryPlan;
import org.babyfish.jimmer.sql.ast.impl.render.BatchSqlBuilder;
import org.babyfish.jimmer.sql.ast.impl.value.PropertyGetter;
import org.babyfish.jimmer.sql.ast.mutation.QueryReason;
import org.babyfish.jimmer.sql.ast.mutation.SaveMode;
import org.babyfish.jimmer.sql.ast.table.Table;
import org.babyfish.jimmer.sql.dialect.PostgresDialect;
import org.babyfish.jimmer.sql.exception.SaveException;
import org.babyfish.jimmer.sql.meta.SingleColumn;
import org.babyfish.jimmer.sql.meta.UserIdGenerator;
import org.babyfish.jimmer.sql.meta.impl.IdentityIdGenerator;
import org.babyfish.jimmer.sql.runtime.ExecutionPurpose;
import org.babyfish.jimmer.sql.runtime.MutationPath;
import org.babyfish.jimmer.sql.runtime.ReactiveJSqlClientImplementor;
import org.jspecify.annotations.Nullable;

import java.util.ArrayList;
import java.util.List;

/** Loaded columns and conflict identity of one single-table save. */
final class ScalarSaveSql {

    record Statement(String sql, List<Integer> positions, List<Object> args) {}

    final ReactiveJSqlClientImplementor client;
    final ImmutableSpi entity;
    final SaveMode mode;
    final String table;
    final PropertyGetter id;
    final @Nullable PropertyGetter version;
    final @Nullable Integer expectedVersion;
    final boolean hasId;
    final boolean overrideIdentity;
    final @Nullable PropertyGetter match;
    final List<PropertyGetter> inserted;
    final List<PropertyGetter> updated;

    ScalarSaveSql(ReactiveJSqlClientImplementor client, ImmutableSpi entity, SaveMode mode) {
        this.client = client;
        this.entity = entity;
        this.mode = mode;
        var type = entity.__type();
        var strategy = client.getMetadataStrategy();
        var idProp = type.getIdProp();
        if (!(client.getDialect() instanceof PostgresDialect) || type.getInheritanceInfo() != null ||
                type.getLogicalDeletedInfo() != null || !type.getMappedIds().isEmpty() ||
                !GeneratedIds.supports(idProp) || client.getScalarProvider(idProp) != null) {
            throw new UnsupportedOperationException("Expected a single PostgreSQL table with a supported scalar ID for " + type);
        }
        table = type.getTableName(strategy);
        var full = Shape.fullOf(client, type.getJavaClass());
        id = full.getIdGetters().getFirst();
        hasId = entity.__isLoaded(idProp.getId());
        var generator = client.getGeneratorContext().getIdGenerator(type);
        boolean identity = generator instanceof IdentityIdGenerator;
        overrideIdentity = hasId && identity;
        if (!hasId && !identity && !(generator instanceof UserIdGenerator<?>) && mode != SaveMode.UPDATE_ONLY) {
            throw new UnsupportedOperationException("A generated ID or an explicit ID is required for " + type);
        }
        for (var prop : type.getProps().values()) {
            if (prop.isView() || prop.isFormula() || prop.isTransient()) continue;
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
        expectedVersion = versionProp != null && entity.__isLoaded(versionProp.getId()) ?
                (Integer) entity.__get(versionProp.getId()) : null;
        var loaded = Shape.of(client, entity, ImmutableProp::isColumnDefinition);
        match = hasId ? id : mode == SaveMode.INSERT_ONLY ? null : naturalKey(loaded);
        if (match == null && mode != SaveMode.INSERT_ONLY && mode != SaveMode.NON_IDEMPOTENT_UPSERT) {
            throw new SaveException.NeitherIdNorKey(MutationPath.root(type), "Saving " + type + " requires an ID or a key");
        }
        var columns = new ArrayList<>(loaded.getColumnDefinitionGetters());
        updated = columns.stream().filter(g -> g.prop() != idProp && g.prop() != versionProp &&
                (match == null || g.prop() != match.prop())).toList();
        if (!hasId && generator instanceof UserIdGenerator<?> && mode != SaveMode.UPDATE_ONLY) {
            columns.addFirst(id);
        }
        if (version != null && expectedVersion == null) {
            columns.add(version);
        }
        inserted = List.copyOf(columns);
        if (inserted.isEmpty()) {
            throw new UnsupportedOperationException("No loaded columns to save for " + type);
        }
    }

    private @Nullable PropertyGetter naturalKey(Shape loaded) {
        var prop = naturalKeyProp(entity);
        if (prop == null) return null;
        var getters = loaded.propertyGetters(prop);
        if (getters.size() != 1) throw new UnsupportedOperationException("Expected one column for " + prop);
        return getters.getFirst();
    }

    static @Nullable ImmutableProp naturalKeyProp(ImmutableSpi entity) {
        var keys = entity.__type().getKeyMatcher().matchedKeyProps(entity);
        if (keys.isEmpty()) return null;
        if (keys.size() != 1) {
            throw new UnsupportedOperationException("Expected a single non-null scalar key for " + entity.__type());
        }
        var prop = keys.iterator().next();
        if (!prop.isScalar(TargetLevel.ENTITY) || entity.__get(prop.getId()) == null) {
            throw new UnsupportedOperationException("Expected a non-null scalar key for " + prop);
        }
        return prop;
    }

    boolean hasConflictTarget() {
        return hasId || entity.__type().getJavaClass().isAnnotationPresent(KeyUniqueConstraint.class);
    }

    boolean needsLookup() {
        if (mode == SaveMode.UPDATE_ONLY || !hasConflictTarget() || version != null || (hasId && !hasAssignments())) {
            return true;
        }
        // PostgreSQL checks NOT NULL before ON CONFLICT. A sparse update can still match an existing row.
        for (var prop : entity.__type().getProps().values()) {
            if (prop.isColumnDefinition() && !prop.isId() && !prop.isNullable() &&
                    !prop.hasDatabaseDefaultValue() && prop.getDefaultValueRef() == null && !entity.__isLoaded(prop.getId())) {
                return true;
            }
        }
        return false;
    }

    QueryPlan<Object> lookup() {
        var query = new MutableRootQueryImpl<Table<?>>(client, entity.__type(),
                ExecutionPurpose.command(QueryReason.NONE), FilterLevel.IGNORE_USER_FILTERS);
        Table<?> table = query.getTable();
        var prop = match.prop();
        query.where(table.get(prop).eq(entity.__get(prop.getId())));
        return QueryPlan.prepare(query.select(table.getId()));
    }

    boolean hasAssignments() {
        return !updated.isEmpty() || expectedVersion != null;
    }

    Statement update(Object resolvedId) {
        var b = BatchSqlBuilder.withVariablePositions(client);
        client.getDialect().update(new ScalarUpdateContext(this, b, resolvedId));
        return build(b, entity);
    }

    Statement insert(boolean upsert) {
        var b = BatchSqlBuilder.withVariablePositions(client);
        var context = new ScalarUpsertContext(this, b, upsert);
        if (upsert) client.getDialect().upsert(context);
        else client.getDialect().insertReturning(context);
        return build(b, GeneratedIds.forInsert(client, entity));
    }

    private Statement build(BatchSqlBuilder builder, ImmutableSpi input) {
        var result = builder.build();
        return new Statement(result.get_1(), result.get_3(), result.get_2().variables(input));
    }
}
