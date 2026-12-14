// Jimmer Reactive: Validate Jimmer mappings against one asynchronous PostgreSQL catalog snapshot.
package io.github.flynndi.jimmer.reactive.runtime;

import java.util.*;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;

import org.babyfish.jimmer.meta.ImmutableProp;
import org.babyfish.jimmer.meta.ImmutableType;
import org.babyfish.jimmer.meta.TargetLevel;
import org.babyfish.jimmer.sql.DatabaseValidationIgnore;
import org.babyfish.jimmer.sql.InheritanceType;
import org.babyfish.jimmer.sql.association.meta.AssociationType;
import org.babyfish.jimmer.sql.dialect.PostgresDialect;
import org.babyfish.jimmer.sql.exception.DatabaseValidationException;
import org.babyfish.jimmer.sql.exception.DatabaseValidationException.Item;
import org.babyfish.jimmer.sql.meta.*;
import org.babyfish.jimmer.sql.meta.impl.DatabaseIdentifiers;
import org.babyfish.jimmer.sql.runtime.EntityManager;
import org.babyfish.jimmer.sql.runtime.ReactiveJSqlClientImplementor;

import io.github.flynndi.jimmer.reactive.ReactiveConnection;
import io.github.flynndi.jimmer.reactive.ReactiveJSqlClient;
import io.github.flynndi.jimmer.reactive.runtime.PostgresDatabaseMetadata.Table;

/** Read-only validation. The caller owns the connection and its transaction. */
public final class PostgresDatabaseValidator {

    private final MetadataStrategy strategy;
    private final Map<ImmutableType, String> mappings = new LinkedHashMap<>();
    private final List<Item> items = new ArrayList<>();

    public static CompletionStage<Void> validate(ReactiveJSqlClient client, ReactiveConnection connection) {
        if (!(client instanceof ReactiveJSqlClientImplementor sql)) {
            return CompletableFuture.failedFuture(new IllegalArgumentException("Expected a Jimmer reactive query runtime"));
        }
        return validate(sql.getEntityManager(), sql.getMicroServiceName(), sql.getMetadataStrategy(), connection);
    }

    public static CompletionStage<Void> validate(
            EntityManager entities, String microServiceName, MetadataStrategy strategy, ReactiveConnection connection) {
        try {
            if (!(strategy.getSqlTypeStrategy() instanceof PostgresDialect)) {
                throw new UnsupportedOperationException("Database validation skipped: expected a PostgreSQL dialect, got " +
                        strategy.getSqlTypeStrategy().getClass().getName());
            }
            String product = connection.databaseProductName();
            if (!PostgresDialect.isPostgres(product)) {
                throw new UnsupportedOperationException("Database validation skipped: expected a PostgreSQL connection, got " +
                        (product != null ? product : "unknown database"));
            }
            var validator = new PostgresDatabaseValidator(entities, microServiceName, strategy);
            var names = new LinkedHashSet<>(validator.mappings.values());
            return PostgresDatabaseMetadata.read(connection, names).thenAccept(validator::validate);
        } catch (RuntimeException ex) {
            return CompletableFuture.failedFuture(ex);
        }
    }

    private PostgresDatabaseValidator(EntityManager entities, String microServiceName, MetadataStrategy strategy) {
        this.strategy = strategy;
        for (var type : entities.getAllTypes(microServiceName)) {
            if (!type.isEntity() || type instanceof AssociationType ||
                    type.getJavaClass().isAnnotationPresent(DatabaseValidationIgnore.class)) {
                continue;
            }
            mappings.put(type, type.getTableName(strategy));
            for (var prop : type.getProps().values()) {
                // Only the owning side defines storage. Its mappedBy counterpart shares this table.
                if (prop.isMiddleTableDefinition() && !prop.isRemote() && !ignored(prop) &&
                        !prop.getTargetType().getJavaClass().isAnnotationPresent(DatabaseValidationIgnore.class)) {
                    var association = AssociationType.of(prop);
                    mappings.put(association, association.getTableName(strategy));
                }
            }
        }
    }

    private void validate(Map<String, Table> tables) {
        mappings.forEach((type, name) -> {
            var table = tables.get(name);
            if (type instanceof AssociationType association) {
                var prop = association.getBaseProp();
                if (table == null) {
                    items.add(new Item(prop.getDeclaringType(), prop, "Missing middle table " + name));
                } else {
                    validateMiddleTable(association, table, tables);
                }
            } else if (table == null) {
                items.add(new Item(type, null, "Missing table " + name));
            } else {
                validateSelf(type, table, tables);
            }
        });
        if (!items.isEmpty())
            throw new DatabaseValidationException(items);
    }

    private void validateSelf(ImmutableType type, Table table, Map<String, Table> tables) {
        if (!ignored(type.getIdProp())) {
            var expected = names(type.getIdProp().getStorage(strategy));
            if (!expected.equals(table.primaryKey)) {
                items.add(new Item(type, null, "Expected primary key " + expected + " on " + table.name +
                        ", found " + table.primaryKey));
            }
        }
        var inheritance = type.getInheritanceInfo();
        if (inheritance != null && inheritance.getRootType() == type) {
            var discriminator = inheritance.getDiscriminatorProp();
            if (!ignored(discriminator))
                validateColumns(type, discriminator, discriminator.getStorage(strategy), table);
        }
        for (var prop : type.getProps().values()) {
            if (ignored(prop) || !isPropStoredByTable(type, prop) ||
                    !(prop.getStorage(strategy) instanceof ColumnDefinition columns)) {
                continue;
            }
            validateColumns(type, prop, columns, table);
            if (prop.isReference(TargetLevel.PERSISTENT)) {
                validateForeignKey(type, prop, table, columns, prop.getTargetType(), tables);
            }
        }
    }

    private void validateColumns(ImmutableType type, ImmutableProp prop, ColumnDefinition columns, Table table) {
        for (String name : columns) {
            var nullable = table.columns.get(identifier(name));
            if (nullable == null) {
                items.add(new Item(type, prop, "Missing column " + name + " on " + table.name));
            } else if (columns instanceof SingleColumn &&
                    (!prop.isAssociation(TargetLevel.ENTITY) || prop.isTargetForeignKeyReal(strategy)) &&
                    isNullableInDatabase(type, prop) != nullable) {
                items.add(new Item(type, prop, "Expected " + (nullable ? "NOT NULL" : "nullable") +
                        " column " + name + " on " + table.name));
            }
        }
    }

    private void validateMiddleTable(AssociationType type, Table table, Map<String, Table> tables) {
        var middle = type.getMiddleTable(strategy);
        var prop = type.getBaseProp();
        var source = type.getSourceType();
        var columns = names(middle.getColumnDefinition());
        columns.addAll(names(middle.getTargetColumnDefinition()));
        if (middle.getLogicalDeletedInfo() != null)
            columns.add(identifier(middle.getLogicalDeletedInfo().getColumnName()));
        if (middle.getFilterInfo() != null)
            columns.add(identifier(middle.getFilterInfo().getColumnName()));
        for (var column : columns) {
            if (!table.columns.containsKey(column)) {
                items.add(new Item(source, prop, "Missing column " + column + " on " + table.name));
            } else if (!table.primaryKey.contains(column)) {
                items.add(new Item(source, prop, "Primary key of " + table.name + " must contain " + column));
            }
        }
        validateForeignKey(source, prop, table, middle.getColumnDefinition(), source, tables);
        validateForeignKey(source, prop, table, middle.getTargetColumnDefinition(), type.getTargetType(), tables);
    }

    private void validateForeignKey(ImmutableType type, ImmutableProp prop, Table table, ColumnDefinition columns,
            ImmutableType targetType, Map<String, Table> tables) {
        if (!columns.isForeignKey() || !mappings.containsKey(targetType))
            return;
        var target = tables.get(mappings.get(targetType));
        if (target == null)
            return; // Missing target table is already reported on its entity.
        ColumnDefinition id = targetType.getIdProp().getStorage(strategy);
        Map<String, String> expected = new LinkedHashMap<>();
        for (int i = 0; i < columns.size(); i++) {
            String referenced = columns instanceof MultipleJoinColumns joins ? joins.referencedName(i) : id.name(i);
            expected.put(identifier(columns.name(i)), identifier(referenced));
        }
        String actual = null;
        for (var key : table.foreignKeys.values()) {
            if (!key.columns().keySet().equals(expected.keySet()))
                continue;
            if (key.targetOid() == target.oid && key.columns().equals(expected))
                return;
            actual = key.name() + " referencing " + key.target() + " " + key.columns();
        }
        items.add(new Item(type, prop, "Expected foreign key from " + table.name + " to " + target.name +
                " " + expected + ", found " + (actual != null ? actual : "none")));
    }

    private static boolean ignored(ImmutableProp prop) {
        return prop.getAnnotation(DatabaseValidationIgnore.class) != null;
    }

    private static Set<String> names(ColumnDefinition columns) {
        Set<String> names = new LinkedHashSet<>();
        for (var column : columns)
            names.add(identifier(column));
        return names;
    }

    private static String identifier(String name) {
        var raw = DatabaseIdentifiers.rawIdentifier(name);
        return raw.equals(name) ? name.toLowerCase(Locale.ROOT) : raw.replace("\"\"", "\"");
    }

    private boolean isPropStoredByTable(ImmutableType type, ImmutableProp prop) {
        var inheritanceInfo = type.getInheritanceInfo();
        if (inheritanceInfo == null ||
                inheritanceInfo.getStrategy() != InheritanceType.JOINED ||
                inheritanceInfo.getRootType() == type) {
            return true;
        }
        return inheritanceInfo.isPropAvailableInTable(prop.toOriginal(), type);
    }

    private boolean isNullableInDatabase(ImmutableType type, ImmutableProp prop) {
        var inheritanceInfo = type.getInheritanceInfo();
        if (inheritanceInfo != null &&
                inheritanceInfo.getStrategy() == InheritanceType.SINGLE_TABLE &&
                prop.toOriginal().getDeclaringType() != inheritanceInfo.getRootType()) {
            return true;
        }
        return prop.isNullable() && !prop.isInputNotNull();
    }

}
