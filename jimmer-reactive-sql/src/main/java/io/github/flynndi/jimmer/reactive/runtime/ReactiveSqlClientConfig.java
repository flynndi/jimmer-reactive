package io.github.flynndi.jimmer.reactive.runtime;

import java.util.Objects;
import java.util.function.Supplier;

import org.babyfish.jimmer.sql.EnumType;
import org.babyfish.jimmer.sql.dialect.Dialect;
import org.babyfish.jimmer.sql.dialect.PostgresDialect;
import org.babyfish.jimmer.sql.fetcher.ReferenceFetchType;
import org.babyfish.jimmer.sql.runtime.IdOnlyTargetCheckingLevel;
import org.babyfish.jimmer.sql.runtime.SqlFormatter;
import org.jspecify.annotations.Nullable;

import io.github.flynndi.jimmer.reactive.ReactiveJSqlClient;

/** Shared SQL settings. Each framework binds its own optional values and supplies the driver. */
public interface ReactiveSqlClientConfig {

    boolean showSql();

    boolean prettySql();

    boolean inlineSqlVariables();

    EnumType.Strategy defaultEnumStrategy();

    ReferenceFetchType defaultReferenceFetchType();

    boolean reverseSortOptimizationEnabled();

    boolean isForeignKeyEnabledByDefault();

    boolean defaultDissociationActionCheckable();

    IdOnlyTargetCheckingLevel idOnlyTargetCheckingLevel();

    boolean targetTransferable();

    boolean dissociationLogicalDeleteEnabled();

    int maxCommandJoinCount();

    boolean inListPaddingEnabled();

    boolean expandedInListPaddingEnabled();

    boolean mutationTransactionRequired();

    boolean constraintViolationTranslatable();

    /** For integrations that only support PostgreSQL. */
    static Dialect resolveDialect(
            @Nullable String configured, ClassLoader loader,
            Supplier<@Nullable Dialect> application, Supplier<? extends Dialect> postgres) throws ReflectiveOperationException {
        return resolveDialect(configured, loader, application, postgres, postgres);
    }

    /**
     * An explicit class name takes precedence even if the container has ambiguous candidates.
     * Resolve the data source dialect only when neither a class nor a bean was supplied.
     */
    static Dialect resolveDialect(
            @Nullable String configured, ClassLoader loader,
            Supplier<@Nullable Dialect> application, Supplier<? extends Dialect> postgres,
            Supplier<? extends Dialect> inferred) throws ReflectiveOperationException {
        if (configured == null || configured.isBlank()) {
            return Objects.requireNonNullElseGet(application.get(), inferred);
        }
        if (PostgresDialect.class.getName().equals(configured))
            return postgres.get();
        return Class.forName(configured, false, loader).asSubclass(Dialect.class).getConstructor().newInstance();
    }

    static void configure(ReactiveJSqlClient.Builder builder, ReactiveSqlClientConfig config) {
        builder.setDefaultReferenceFetchType(config.defaultReferenceFetchType())
                .setDefaultEnumStrategy(config.defaultEnumStrategy())
                .setForeignKeyEnabledByDefault(config.isForeignKeyEnabledByDefault())
                .setReverseSortOptimizationEnabled(config.reverseSortOptimizationEnabled())
                .setDefaultDissociateActionCheckable(config.defaultDissociationActionCheckable())
                .setIdOnlyTargetCheckingLevel(config.idOnlyTargetCheckingLevel())
                .setTargetTransferable(config.targetTransferable())
                .setDissociationLogicalDeleteEnabled(config.dissociationLogicalDeleteEnabled())
                .setMaxCommandJoinCount(config.maxCommandJoinCount())
                .setSqlLoggingEnabled(config.showSql())
                .setInListPaddingEnabled(config.inListPaddingEnabled())
                .setExpandedInListPaddingEnabled(config.expandedInListPaddingEnabled())
                .setMutationTransactionRequired(config.mutationTransactionRequired())
                .setConstraintViolationTranslatable(config.constraintViolationTranslatable());
        if (config.prettySql()) {
            builder.setSqlFormatter(config.inlineSqlVariables() ? SqlFormatter.INLINE_PRETTY : SqlFormatter.PRETTY);
        }
    }
}
