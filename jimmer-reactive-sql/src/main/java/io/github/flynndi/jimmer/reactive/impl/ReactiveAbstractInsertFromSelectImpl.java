// Jimmer Reactive: Preserve Jimmer native insert-select plans and use the scoped reactive connection.
package io.github.flynndi.jimmer.reactive.impl;

import io.github.flynndi.jimmer.reactive.ReactiveExecutable;
import io.github.flynndi.jimmer.reactive.ReactiveReturningSelectable;
import org.babyfish.jimmer.impl.util.Classes;
import org.babyfish.jimmer.meta.*;
import org.babyfish.jimmer.meta.spi.ImmutableTypeImplementor;
import org.babyfish.jimmer.sql.InheritanceType;
import org.babyfish.jimmer.sql.KeyUniqueConstraint;
import org.babyfish.jimmer.sql.association.meta.AssociationType;
import org.babyfish.jimmer.sql.ast.*;
import org.babyfish.jimmer.sql.ast.impl.*;
import org.babyfish.jimmer.sql.ast.impl.base.BaseTableImplementor;
import org.babyfish.jimmer.sql.ast.impl.base.BaseTableOwner;
import org.babyfish.jimmer.sql.ast.impl.base.BaseTableProxies;
import org.babyfish.jimmer.sql.ast.impl.base.BaseTableSymbol;
import org.babyfish.jimmer.sql.ast.impl.mutation.MutationQuerySupport;
import org.babyfish.jimmer.sql.ast.impl.query.*;
import org.babyfish.jimmer.sql.ast.impl.render.AbstractSqlBuilder;
import org.babyfish.jimmer.sql.ast.impl.table.RealTable;
import org.babyfish.jimmer.sql.ast.impl.table.StatementContext;
import org.babyfish.jimmer.sql.ast.impl.table.TableImplementor;
import org.babyfish.jimmer.sql.ast.impl.table.TableLikeImplementor;
import org.babyfish.jimmer.sql.ast.impl.table.TableProxies;
import org.babyfish.jimmer.sql.ast.impl.value.ValueGetter;
import org.babyfish.jimmer.sql.ast.table.BaseTable;
import org.babyfish.jimmer.sql.ast.table.Table;
import org.babyfish.jimmer.sql.ast.table.spi.AbstractTypedTable;
import org.babyfish.jimmer.sql.ast.table.spi.PropExpressionImplementor;
import org.babyfish.jimmer.sql.ast.table.spi.TableLike;
import org.babyfish.jimmer.sql.ast.table.spi.TableProxy;
import org.babyfish.jimmer.sql.ast.tuple.*;
import org.babyfish.jimmer.sql.dialect.Dialect;
import org.babyfish.jimmer.sql.dialect.InsertFromSelectContext;
import org.babyfish.jimmer.sql.dialect.InsertFromSelectMode;
import org.babyfish.jimmer.sql.dialect.InsertFromSelectRenderer;
import org.babyfish.jimmer.sql.exception.ExecutionException;
import org.babyfish.jimmer.sql.meta.*;
import org.babyfish.jimmer.sql.meta.impl.IdentityIdGenerator;
import org.babyfish.jimmer.sql.meta.impl.SequenceIdGenerator;
import org.babyfish.jimmer.sql.runtime.*;
import org.jetbrains.annotations.NotNull;
import org.jetbrains.annotations.Nullable;

import java.util.*;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.function.BiFunction;

abstract class ReactiveAbstractInsertFromSelectImpl<S extends TableLike<?>>
        extends AbstractMutableStatementImpl
        implements ReactiveReturningSelectable, ReactiveExecutable<Integer> {

    final QueryExecution execution;

    enum Role {KEY, INSERT, UPDATE, MERGE}

    final MutableRootQueryImpl<BaseTable> sourceQuery;

    final TableLikeImplementor<?> sourceTable;

    final BaseTableSymbol sourceSymbol;

    final TypedBaseQueryImplementor<?> sourceAst;

    final StatementContext context = new StatementContext(ExecutionPurpose.UPDATE);

    final LinkedHashMap<Target, Assignment> assignments = new LinkedHashMap<>();

    final List<Predicate> updatePredicates = new ArrayList<>();

    @Nullable
    private Predicate discriminatorUpdatePredicate;

    private boolean implicitAssignmentsAdded;

    private boolean materializedIdRequired;

    private final TypedQueryImplementor analysisAst = new AnalysisAst();

    ReactiveAbstractInsertFromSelectImpl(
            QueryExecution execution,
            TableProxy<?> target,
            S source
    ) {
        super(execution.client(), MutationQuerySupport.requireMutationTarget(target));
        this.execution = execution;
        Objects.requireNonNull(source, "source cannot be null");
        BaseTable rawSource = BaseTableProxies.resolve(source);
        if (!(rawSource instanceof BaseTableSymbol)) {
            throw new IllegalArgumentException("source must be a typed base-table symbol");
        }
        this.sourceSymbol = (BaseTableSymbol) rawSource;
        ConfigurableBaseQueryImpl<?> configurableSource = sourceSymbol.getQuery();
        MergedBaseQueryImpl<?> mergedSource = MergedBaseQueryImpl.from(configurableSource);
        this.sourceAst = mergedSource != null ? mergedSource : configurableSource;
        this.sourceQuery = new MutableRootQueryImpl<>(
                execution.client(),
                rawSource,
                ExecutionPurpose.UPDATE,
                FilterLevel.DEFAULT
        );
        this.sourceTable = sourceQuery.getTableLikeImplementor();
        validateTargetType();
    }

    private void validateTargetType() {
        ImmutableType type = getType();
        InheritanceInfo inheritanceInfo = type.getInheritanceInfo();
        if (inheritanceInfo != null && inheritanceInfo.getStrategy() == InheritanceType.JOINED) {
            throw new IllegalArgumentException(
                    "Insert/upsert from select does not support joined-inheritance target type \"" +
                            type + "\""
            );
        }
    }

    @Override
    public StatementContext getContext() {
        return context;
    }

    @Override
    public AbstractMutableStatementImpl getParent() {
        return null;
    }

    final <T> void addAssignment(
            PropExpression<T> targetExpression,
            @Nullable Expression<T> insertSource,
            @Nullable Expression<T> updateExpression,
            Role role
    ) {
        validateMutable();
        if (role == Role.UPDATE) {
            Objects.requireNonNull(updateExpression, "update expression cannot be null");
        } else {
            Objects.requireNonNull(insertSource, "source expression cannot be null");
        }
        Target target = Target.of(targetExpression, getSqlClient().getMetadataStrategy());
        validateTarget(target);
        if (role == Role.UPDATE && (target.definition.size() != 1 || target.prop.isId() ||
                target.prop.isLogicalDeleted() || target.prop.isDiscriminator())) {
            throw new IllegalArgumentException("The property \"" + targetExpression + "\" cannot be an update-only target");
        }
        if (insertSource != null) {
            Literals.bind(insertSource, targetExpression);
            validateAssignmentType(targetExpression, insertSource);
        }
        if (updateExpression != null) {
            Literals.bind(updateExpression, targetExpression);
            validateAssignmentType(targetExpression, updateExpression);
        }
        Assignment assignment = new Assignment(target, insertSource, updateExpression, role);
        if (assignments.putIfAbsent(target, assignment) != null) {
            throw new IllegalStateException(
                    "The target property \"" + target.prop + "\" cannot be assigned more than once"
            );
        }
        validateNoOverlappingColumns(target);
    }

    private static void validateAssignmentType(
            PropExpression<?> target,
            Expression<?> source
    ) {
        Class<?> targetType = Classes.boxTypeOf(((ExpressionImplementor<?>) target).getType());
        Class<?> sourceType = Classes.boxTypeOf(((ExpressionImplementor<?>) source).getType());
        if (!targetType.isAssignableFrom(sourceType)) {
            throw new IllegalArgumentException(
                    "The source expression type \"" + sourceType.getName() +
                            "\" is incompatible with target expression type \"" +
                            targetType.getName() + "\""
            );
        }
    }

    private void validateTarget(Target target) {
        if (!AbstractTypedTable.__refEquals(getTable(), target.table)) {
            throw new IllegalArgumentException(
                    "The assignment target \"" + target.expr + "\" does not belong to the mutation target"
            );
        }
        if (!target.prop.isColumnDefinition()) {
            throw new IllegalArgumentException(
                    "The assignment target property \"" + target.prop + "\" is not backed by physical columns"
            );
        }
    }

    private void validateNoOverlappingColumns(Target target) {
        Set<String> newNames = target.columnNames(getSqlClient().getMetadataStrategy());
        for (Target oldTarget : assignments.keySet()) {
            if (oldTarget == target) {
                continue;
            }
            Set<String> names = oldTarget.columnNames(getSqlClient().getMetadataStrategy());
            for (String name : newNames) {
                if (names.contains(name)) {
                    assignments.remove(target);
                    throw new IllegalStateException(
                            "The physical target column \"" + name + "\" cannot be assigned more than once"
                    );
                }
            }
        }
    }

    final void addUpdatePredicates(Predicate... predicates) {
        validateMutable();
        for (Predicate predicate : predicates) {
            if (predicate != null) {
                updatePredicates.add(predicate);
            }
        }
    }

    @Override
    public CompletionStage<Integer> execute() {
        return execute(execution);
    }

    CompletionStage<Integer> execute(QueryExecution execution) {
        return execute(execution, null, null, (statements, plan) ->
                statements.update(plan.sql(), plan.variablePositions(), plan.variables(), plan.purpose()));
    }

    private <R, T> CompletionStage<T> execute(
            QueryExecution execution,
            @Nullable List<Selection<?>> selections,
            @Nullable TupleCreator<R> tupleCreator,
            BiFunction<StatementExecution, QueryPlan<R>, CompletionStage<T>> submit
    ) {
        try {
            var existing = execution.binding() != null ? execution.binding().get() : null;
            var plan = prepare(selections, tupleCreator);
            return execution.onMutationConnection(existing, statements -> {
                statements.checkTransaction(execution.client().isMutationTransactionRequired());
                return submit.apply(statements, plan);
            });
        } catch (RuntimeException failure) {
            return CompletableFuture.failedFuture(failure);
        }
    }

    private synchronized <R> QueryPlan<R> prepare(
            @Nullable List<Selection<?>> selections,
            @Nullable TupleCreator<R> tupleCreator
    ) {
        validateCommand(selections);
        validateNativePlan();
        AstContext astContext = new AstContext(getSqlClient());
        SqlBuilder builder = SqlBuilder.withVariablePositions(astContext);
        astContext.pushStatement(this);
        try {
            MutationQueryAnalyzer.apply(builder, analysisAst, sourceAst);
        } finally {
            astContext.popStatement();
        }
        freeze(astContext);
        renderMutation(builder, selections);
        var sql = builder.build();
        return new QueryPlan<>(
                sql.get_1(), sql.get_2(), sql.get_3(), selections != null ? selections : List.of(),
                tupleCreator, ExecutionPurpose.UPDATE, null
        );
    }

    abstract void validateSemantics();

    abstract boolean isUpsert();

    abstract boolean isConflictIgnored();

    abstract List<Target> conflictTargets();

    private void validateCommand(@Nullable List<Selection<?>> returningSelections) {
        addImplicitAssignments();
        if (assignments.isEmpty()) {
            throw new IllegalStateException("At least one insert assignment is required");
        }
        validateSemantics();
        if (returningSelections != null) {
            if (returningSelections.isEmpty()) {
                throw new IllegalArgumentException("The returning selection list cannot be empty");
            }
            for (Selection<?> selection : returningSelections) {
                validateReturningSelection(selection);
            }
        }
    }

    private void addImplicitAssignments() {
        if (implicitAssignmentsAdded) {
            return;
        }
        implicitAssignmentsAdded = true;
        ImmutableType type = getType();
        InheritanceInfo inheritanceInfo = type.getInheritanceInfo();
        if (inheritanceInfo != null && type.getDiscriminatorValue() != null) {
            ImmutableProp prop = inheritanceInfo.getDiscriminatorProp(type);
            Object value = inheritanceInfo.getDiscriminatorValue(type);
            addImplicit(prop, value);
            if (isUpsert()) {
                PropExpression<Object> expression = ((Table<?>) getTable()).get(prop);
                discriminatorUpdatePredicate = expression.eq(value);
            }
        }
        LogicalDeletedInfo logicalDeletedInfo = type.getLogicalDeletedInfo();
        if (logicalDeletedInfo != null) {
            addImplicit(logicalDeletedInfo.getProp(), logicalDeletedInfo.allocateInitializedValue());
        }
        ImmutableProp versionProp = type.getVersionProp();
        if (versionProp != null) {
            addImplicit(versionProp, 0);
        }
        ImmutableProp idProp = type instanceof AssociationType ? null : type.getIdProp();
        if (idProp != null && assignmentByProp(idProp) == null) {
            IdGenerator generator = getSqlClient().getGeneratorContext().getIdGenerator(type);
            if (generator instanceof SequenceIdGenerator) {
                String sql = getSqlClient().getDialect().getSelectIdFromSequenceSql(
                        ((SequenceIdGenerator) generator).getSequenceName()
                );
                if (sql.regionMatches(true, 0, "select ", 0, 7)) {
                    sql = sql.substring(7);
                }
                int fromIndex = sql.toLowerCase(Locale.ROOT).lastIndexOf(" from ");
                if (fromIndex != -1) {
                    sql = sql.substring(0, fromIndex);
                }
                addImplicit(idProp, new NativeSqlExpression<>(idProp.getElementClass(), sql));
            } else if (generator != null && !(generator instanceof IdentityIdGenerator)) {
                materializedIdRequired = true;
            }
        }
    }

    // The JDBC implementation can materialize the source and replay individual saves.
    // This command guarantees a single statement, so reject those plans before borrowing.
    private void validateNativePlan() {
        if (materializedIdRequired) {
            throw unsupported("per-row id generation");
        }
        if (getType() instanceof AssociationType association &&
                (association.getJoinTableDeletedInfo() != null || association.getJoinTableFilterInfo() != null)) {
            throw unsupported("filtered or logically deleted association tables");
        }
        var client = getSqlClient();
        boolean observed = getType() instanceof AssociationType association ?
                client.hasTransactionListeners(association.getBaseProp()) :
                client.hasTransactionListeners(getType());
        if (observed) {
            throw unsupported("transaction triggers");
        }
    }

    private boolean isUpdateExpressionAliasingSupported() {
        Set<Object> availableSources = Collections.newSetFromMap(new IdentityHashMap<>());
        for (Assignment assignment : assignments.values()) {
            if (assignment.insertSource != null && assignment.target.definition.size() == 1) {
                availableSources.add(assignment.insertSource);
            }
        }
        for (Expression<?> expression : collectUpdateSourceExpressions()) {
            if (!availableSources.contains(expression)) {
                return false;
            }
        }
        for (Assignment assignment : assignments.values()) {
            if (assignment.updateExpression != null && assignment.target.definition.size() != 1) {
                return false;
            }
        }
        return true;
    }

    private boolean isSimpleInsertedValueUpdate() {
        if (hasNativeUpdatePredicates()) {
            return false;
        }
        for (Assignment assignment : assignments.values()) {
            if (assignment.updateExpression != null &&
                    (assignment.target.definition.size() != 1 ||
                            assignment.updateExpression != assignment.insertSource)) {
                return false;
            }
        }
        return true;
    }

    private boolean hasNativeUpdatePredicates() {
        return discriminatorUpdatePredicate != null || !updatePredicates.isEmpty();
    }

    private List<Target> nativeConflictTargets() {
        List<Target> targets = conflictTargets();
        if (targets.isEmpty() || isIdConflict(targets)) {
            return targets;
        }
        List<ImmutableProp> keyProps = new ArrayList<>(targets.size());
        for (Target target : targets) {
            keyProps.add(target.prop);
        }
        List<ImmutableProp> conflictProps = MutationKeys.keyAndLogicalDeletedProps(getType(), keyProps);
        if (conflictProps.size() == keyProps.size() || nativeConflictPredicate() != null) {
            return targets;
        }
        List<Target> nativeTargets = new ArrayList<>(targets);
        for (ImmutableProp conflictProp : conflictProps) {
            Assignment assignment = assignmentByProp(conflictProp);
            if (assignment != null && !nativeTargets.contains(assignment.target)) {
                nativeTargets.add(assignment.target);
            }
        }
        return nativeTargets;
    }

    @Nullable
    private LogicalDeletedInfo nativeConflictPredicate() {
        List<Target> targets = conflictTargets();
        if (targets.isEmpty() || isIdConflict(targets)) {
            return null;
        }
        return MutationKeys.logicalDeletedConflictPredicate(getType());
    }

    private boolean isIdConflict(Collection<Target> targets) {
        ImmutableProp idProp = getType() instanceof AssociationType ? null : getType().getIdProp();
        if (idProp == null) {
            return false;
        }
        Set<String> columns = new LinkedHashSet<>();
        for (Target target : targets) {
            columns.addAll(target.columnNames(getSqlClient().getMetadataStrategy()));
        }
        return columns.equals(columnNames(Collections.singleton(idProp)));
    }

    private boolean isConflictTargetUnambiguous() {
        Set<String> selectedColumns = new LinkedHashSet<>();
        for (Target target : conflictTargets()) {
            selectedColumns.addAll(target.columnNames(getSqlClient().getMetadataStrategy()));
        }
        ImmutableProp idProp = getType() instanceof AssociationType ? null : getType().getIdProp();
        if (idProp != null && selectedColumns.equals(columnNames(Collections.singleton(idProp)))) {
            return getType().getKeyMatcher().toMap().isEmpty();
        }
        if (idProp != null && assignmentByProp(idProp) != null) {
            return false;
        }
        ImmutableType keyConstraintType = keyConstraintType();
        KeyUniqueConstraint constraint = keyUniqueConstraint(keyConstraintType);
        if (constraint == null || !constraint.noMoreUniqueConstraints()) {
            return false;
        }
        Map<String, Set<ImmutableProp>> keyGroups = keyConstraintType.getKeyMatcher().toMap();
        return keyGroups.size() == 1 && selectedColumns.equals(columnNames(keyGroups.values().iterator().next()));
    }

    private boolean isNullableConflictTargetSupported() {
        boolean nullable = false;
        for (Target target : nativeConflictTargets()) {
            if (target.prop.isNullable()) {
                nullable = true;
                break;
            }
        }
        if (!nullable) {
            return true;
        }
        KeyUniqueConstraint constraint = keyUniqueConstraint(keyConstraintType());
        return constraint != null &&
                constraint.isNullNotDistinct() &&
                getSqlClient().getDialect().isUpsertWithNullableKeySupported();
    }

    private ImmutableType keyConstraintType() {
        ImmutableType type = getType();
        InheritanceInfo inheritanceInfo = type.getInheritanceInfo();
        return inheritanceInfo != null ? inheritanceInfo.getRootType() : type;
    }

    @Nullable
    private KeyUniqueConstraint keyUniqueConstraint(ImmutableType keyConstraintType) {
        KeyUniqueConstraint constraint = getType().getJavaClass().getAnnotation(KeyUniqueConstraint.class);
        if (constraint == null && keyConstraintType != getType()) {
            constraint = keyConstraintType.getJavaClass().getAnnotation(KeyUniqueConstraint.class);
        }
        return constraint;
    }

    private List<Expression<?>> collectUpdateSourceExpressions() {
        AstContext ctx = new AstContext(getSqlClient());
        List<Expression<?>> expressions = new ArrayList<>();
        Set<Expression<?>> visited = Collections.newSetFromMap(new IdentityHashMap<>());
        Set<Expression<?>> loadedSources = new HashSet<>();
        for (Assignment assignment : assignments.values()) {
            if (assignment.insertSource != null) {
                loadedSources.add(assignment.insertSource);
            }
        }
        AstVisitor visitor = new AstVisitor(ctx) {
            @Override
            public void visitBaseTableExpression(
                    BaseTableOwner baseTableOwner,
                    Expression<?> expression
            ) {
                if (baseTableOwner.getBaseTable() == sourceSymbol &&
                        !loadedSources.contains(expression) &&
                        visited.add(expression)) {
                    expressions.add(expression);
                }
            }
        };
        ctx.pushStatement(this);
        ctx.pushStatement(sourceQuery);
        try {
            for (Assignment assignment : assignments.values()) {
                if (assignment.updateExpression != null &&
                        assignment.updateExpression != assignment.insertSource) {
                    ((Ast) assignment.updateExpression).accept(visitor);
                }
            }
            for (Predicate predicate : updatePredicates) {
                ((Ast) predicate).accept(visitor);
            }
        } finally {
            ctx.popStatement();
            ctx.popStatement();
        }
        return expressions;
    }

    private InsertFromSelectMode mutationMode() {
        return isUpsert() ?
                InsertFromSelectMode.UPSERT :
                isConflictIgnored() ?
                        InsertFromSelectMode.INSERT_IF_ABSENT :
                        InsertFromSelectMode.INSERT;
    }

    @SuppressWarnings({"unchecked", "rawtypes"})
    private void addImplicit(ImmutableProp prop, Object value) {
        Assignment existing = assignmentByProp(prop);
        if (existing != null && existing.insertSource != null) {
            return;
        }
        PropExpression expression = ((Table<?>) getTable()).get(prop);
        Expression sourceExpression = value instanceof Expression<?> ?
                (Expression<?>) value :
                Expression.any().value(value);
        if (existing != null) {
            assignments.put(existing.target, new Assignment(existing.target, sourceExpression, existing.updateExpression, Role.MERGE));
        } else {
            addAssignment(expression, sourceExpression, null, Role.INSERT);
        }
    }

    final Assignment assignmentByProp(ImmutableProp prop) {
        ImmutableProp original = prop.toOriginal();
        for (Assignment assignment : assignments.values()) {
            if (assignment.target.prop.toOriginal() == original) {
                return assignment;
            }
        }
        return null;
    }

    final List<Target> validateUniqueTargets(Collection<Target> targets, String label) {
        if (targets.isEmpty()) {
            throw new IllegalArgumentException(label + " cannot be empty");
        }
        LinkedHashSet<Target> distinctTargets = new LinkedHashSet<>();
        for (Target target : targets) {
            if (!distinctTargets.add(target)) {
                throw new IllegalArgumentException(
                        "Duplicate " + label + " property \"" + target.expr + "\""
                );
            }
            if (!assignments.containsKey(target)) {
                throw new IllegalArgumentException(
                        "The " + label + " property \"" + target.expr + "\" has no insert assignment"
                );
            }
        }
        if (!isUnique(targets)) {
            throw new IllegalArgumentException(
                    "The " + label + " properties " + targets + " do not uniquely identify a target row"
            );
        }
        return new ArrayList<>(targets);
    }

    private boolean isUnique(Collection<Target> targets) {
        ImmutableType type = getType();
        Set<String> columns = new LinkedHashSet<>();
        for (Target target : targets) {
            columns.addAll(target.columnNames(getSqlClient().getMetadataStrategy()));
        }
        ImmutableProp idProp = type instanceof AssociationType ? null : type.getIdProp();
        if (idProp != null && columns.equals(columnNames(Collections.singleton(idProp)))) {
            return true;
        }
        if (type instanceof AssociationType) {
            return columns.equals(columnNames(Arrays.asList(
                    type.getProp("source"),
                    type.getProp("target")
            )));
        }
        for (Set<ImmutableProp> group : type.getKeyMatcher().toMap().values()) {
            if (columns.equals(columnNames(group))) {
                return true;
            }
        }
        return false;
    }

    private Set<String> columnNames(Collection<ImmutableProp> props) {
        Set<String> names = new LinkedHashSet<>();
        MetadataStrategy strategy = getSqlClient().getMetadataStrategy();
        for (ImmutableProp prop : props) {
            Storage storage = prop.getStorage(strategy);
            if (storage instanceof ColumnDefinition) {
                for (String name : (ColumnDefinition) storage) {
                    names.add(name);
                }
            }
        }
        return names;
    }

    final List<Target> inferConflictTargets() {
        ImmutableType type = getType();
        ImmutableProp idProp = type instanceof AssociationType ? null : type.getIdProp();
        if (idProp != null) {
            List<Target> idTargets = targetsForUniqueProps(Collections.singleton(idProp));
            if (!idTargets.isEmpty()) {
                return idTargets;
            }
        }
        if (type instanceof AssociationType) {
            List<Target> associationTargets = targetsForUniqueProps(Arrays.asList(
                    type.getProp("source"),
                    type.getProp("target")
            ));
            if (!associationTargets.isEmpty()) {
                return associationTargets;
            }
        }
        for (Set<ImmutableProp> group : type.getKeyMatcher().toMap().values()) {
            List<Target> targets = targetsForUniqueProps(group);
            if (!targets.isEmpty()) {
                return targets;
            }
        }
        throw new IllegalStateException(
                "Cannot infer an eligible conflict key for target type \"" + type + "\""
        );
    }

    private List<Target> targetsForUniqueProps(Collection<ImmutableProp> props) {
        Set<ImmutableProp> originals = new LinkedHashSet<>();
        for (ImmutableProp prop : props) {
            originals.add(prop.toOriginal());
        }
        List<Target> targets = new ArrayList<>();
        Set<String> assignedColumns = new LinkedHashSet<>();
        for (Assignment assignment : assignments.values()) {
            if (assignment.insertSource != null && originals.contains(assignment.target.prop.toOriginal())) {
                targets.add(assignment.target);
                assignedColumns.addAll(
                        assignment.target.columnNames(getSqlClient().getMetadataStrategy())
                );
            }
        }
        return assignedColumns.equals(columnNames(props)) ? targets : Collections.emptyList();
    }

    private void validateReturningSelection(Selection<?> selection) {
        if (!(selection instanceof PropExpression<?>)) {
            throw new IllegalArgumentException(
                    "Insert/upsert returning supports only physical target properties"
            );
        }
        Target target = Target.of(
                (PropExpression<?>) selection,
                getSqlClient().getMetadataStrategy()
        );
        validateTarget(target);
    }

    private void renderMutation(SqlBuilder builder, @Nullable List<Selection<?>> returningSelections) {
        Dialect dialect = getSqlClient().getDialect();
        InsertFromSelectContext ctx = new NativeInsertFromSelectContext(builder, returningSelections);
        InsertFromSelectRenderer renderer = dialect.getInsertFromSelectRenderer();
        if (!renderer.isSupported(ctx)) {
            throw unsupported("native " + mutationMode().name().toLowerCase(Locale.ROOT));
        }
        renderer.render(ctx);
    }

    private void renderSourceSelect(SqlBuilder builder) {
        List<Selection<?>> selections = new ArrayList<>(assignments.size());
        for (Assignment assignment : assignments.values()) {
            if (assignment.insertSource != null) {
                selections.add(assignment.insertSource);
            }
        }
        renderSourceSelect(builder, selections);
    }

    private void renderSourceSelect(SqlBuilder builder, List<Selection<?>> selections) {
        AstContext astContext = builder.getAstContext();
        astContext.pushStatement(this);
        astContext.pushStatement(sourceQuery);
        try {
            builder.enter(SqlBuilder.ScopeType.SELECT);
            for (Selection<?> selection : selections) {
                builder.separator();
                renderExpression(builder, (Expression<?>) selection, true);
            }
            builder.leave();
            builder.from();
            sourceTable.realTable(builder.getQueryRenderContext()).renderTo(builder, false);
        } finally {
            astContext.popStatement();
            astContext.popStatement();
        }
    }

    private List<Target> insertTargets() {
        List<Target> targets = new ArrayList<>(assignments.size());
        for (Assignment assignment : assignments.values()) {
            if (assignment.insertSource != null) {
                targets.add(assignment.target);
            }
        }
        return targets;
    }

    private List<Assignment> updateAssignments() {
        List<Assignment> list = new ArrayList<>();
        for (Assignment assignment : assignments.values()) {
            if (assignment.updateExpression != null) {
                list.add(assignment);
            }
        }
        return list;
    }

    private Target fakeUpdateTarget() {
        ImmutableProp prop = ((ImmutableTypeImplementor) getType()).getFakeUpdateProp();
        if (prop == null) {
            prop = getType().getIdProp();
        }
        if (prop == null) {
            throw unsupported("fake update column selection");
        }
        return Target.of(((Table<?>) getTable()).get(prop), getSqlClient().getMetadataStrategy());
    }

    private void renderTargets(SqlBuilder builder, Collection<Target> targets, @Nullable String prefix) {
        for (Target target : targets) {
            builder.separator();
            renderTarget(builder, target, prefix);
        }
    }

    private void renderTarget(SqlBuilder builder, Target target, @Nullable String prefix) {
        builder.definition(prefix, target.definition);
    }

    private void renderExpression(SqlBuilder builder, Expression<?> expression, boolean ignoreBrackets) {
        if (expression instanceof PropExpressionImplementor<?>) {
            ((PropExpressionImplementor<?>) expression).renderTo(builder, ignoreBrackets);
        } else {
            ((Ast) expression).renderTo(builder);
        }
    }

    private void renderReturningSelections(SqlBuilder builder, List<Selection<?>> selections) {
        builder.enter(SqlBuilder.ScopeType.COMMA);
        for (Selection<?> selection : selections) {
            Target target = Target.of(
                    (PropExpression<?>) selection,
                    getSqlClient().getMetadataStrategy()
            );
            builder.separator();
            renderTarget(builder, target, null);
        }
        builder.leave();
    }

    private String targetAlias(SqlBuilder builder) {
        return builder.alias(getTableLikeImplementor().realTable(builder.getQueryRenderContext()));
    }

    private final class NativeInsertFromSelectContext implements InsertFromSelectContext {

        private Map<Object, String> sourceTableReplacements = Collections.emptyMap();

        @Nullable
        private final SqlBuilder builder;

        @Nullable
        private final List<Selection<?>> returningSelections;

        private NativeInsertFromSelectContext(
                @Nullable SqlBuilder builder,
                @Nullable List<Selection<?>> returningSelections
        ) {
            this.builder = builder;
            this.returningSelections = returningSelections;
        }

        @Override
        public InsertFromSelectMode getMode() {
            return mutationMode();
        }

        @Override
        public boolean hasReturning() {
            return returningSelections != null;
        }

        @Override
        public boolean hasUpdateAssignments() {
            return !updateAssignments().isEmpty();
        }

        @Override
        public boolean hasUpdatePredicates() {
            return hasNativeUpdatePredicates();
        }

        @Override
        public boolean hasConflictPredicate() {
            return nativeConflictPredicate() != null;
        }

        @Override
        public boolean isUpdateExpressionAliasingSupported() {
            return ReactiveAbstractInsertFromSelectImpl.this.isUpdateExpressionAliasingSupported();
        }

        @Override
        public boolean isSimpleInsertedValueUpdate() {
            return ReactiveAbstractInsertFromSelectImpl.this.isSimpleInsertedValueUpdate();
        }

        @Override
        public boolean isConflictTargetUnambiguous() {
            return ReactiveAbstractInsertFromSelectImpl.this.isConflictTargetUnambiguous();
        }

        @Override
        public boolean isNullableConflictTargetSupported() {
            return ReactiveAbstractInsertFromSelectImpl.this.isNullableConflictTargetSupported();
        }

        @Override
        public InsertFromSelectContext sql(String sql) {
            builder().sql(sql);
            return this;
        }

        @Override
        public InsertFromSelectContext enter(AbstractSqlBuilder.ScopeType type) {
            builder().enter(type);
            return this;
        }

        @Override
        public InsertFromSelectContext separator() {
            builder().separator();
            return this;
        }

        @Override
        public InsertFromSelectContext leave() {
            builder().leave();
            return this;
        }

        @Override
        public InsertFromSelectContext appendTableName() {
            builder().sql(getType().getTableName(getSqlClient().getMetadataStrategy()));
            return this;
        }

        @Override
        public InsertFromSelectContext appendTargetAlias() {
            SqlBuilder builder = builder();
            builder.sql(targetAlias(builder));
            return this;
        }

        @Override
        public InsertFromSelectContext appendInsertColumns() {
            renderTargets(builder(), insertTargets(), null);
            return this;
        }

        @Override
        public InsertFromSelectContext appendConflictColumns() {
            renderTargets(builder(), nativeConflictTargets(), null);
            return this;
        }

        @Override
        public InsertFromSelectContext appendConflictPredicate(boolean targetAlias) {
            LogicalDeletedInfo logicalDeletedInfo = nativeConflictPredicate();
            if (logicalDeletedInfo == null) {
                throw new IllegalStateException("No conflict predicate is available");
            }
            SqlBuilder builder = builder();
            builder.logicalDeleteConflictPredicate(
                    logicalDeletedInfo,
                    targetAlias ? targetAlias(builder) : null
            );
            return this;
        }

        @Override
        public InsertFromSelectContext appendSourceSelect() {
            renderSourceSelect(builder());
            return this;
        }

        @Override
        public InsertFromSelectContext appendSourceTable() {
            SqlBuilder builder = builder();
            withSourceScope(() -> {
                if (!hasSourceTableJoins(builder.getAstContext())) {
                    sourceTable.realTable(builder.getQueryRenderContext()).renderTo(builder, false);
                    return;
                }
                // MERGE requires one source relation whose columns are visible to
                // ON, UPDATE and INSERT, including values from joins added outside the base query.
                Set<Expression<?>> expressions = new LinkedHashSet<>();
                acceptForAnalysis(new AstVisitor(builder.getAstContext()) {
                    @Override
                    public void visitPropExpression(RealTable table, PropExpressionImplementor<?> expression) {
                        BaseTableOwner owner = table.getBaseTableOwner();
                        if (owner != null && owner.getBaseTable() == sourceSymbol) {
                            expressions.add(expression);
                        }
                    }

                    @Override
                    public void visitBaseTableExpression(BaseTableOwner owner, Expression<?> expression) {
                        if (owner.getBaseTable() == sourceSymbol) {
                            expressions.add(expression);
                        }
                    }
                });
                builder.enter(SqlBuilder.ScopeType.SUB_QUERY);
                renderSourceSelect(builder, new ArrayList<>(expressions));
                String sourceAlias = builder.alias(sourceTable.realTable(builder.getQueryRenderContext()));
                builder.leave().sql(" ").sql(sourceAlias).enter(SqlBuilder.ScopeType.TUPLE);
                Map<Object, String> replacements = new HashMap<>();
                int index = 0;
                for (Expression<?> expression : expressions) {
                    int size = ValueGetter.valueGetters(getSqlClient(), expression, null).size();
                    StringJoiner columns = new StringJoiner(", ", size > 1 ? "(" : "", size > 1 ? ")" : "");
                    for (int i = 0; i < size; i++) {
                        String column = "c" + ++index;
                        builder.separator().sql(column);
                        columns.add(sourceAlias + '.' + column);
                    }
                    replacements.put(expression, columns.toString());
                }
                builder.leave();
                sourceTableReplacements = replacements;
            });
            return this;
        }

        private boolean hasSourceTableJoins(AstContext ctx) {
            for (Selection<?> selection : ((BaseTableImplementor) sourceTable).getSelections()) {
                if (selection instanceof Table<?>) {
                    TableImplementor<?> table = TableProxies.resolve((Table<?>) selection, ctx);
                    for (RealTable child : table.realTable(ctx)) {
                        if (ctx.getTableUsedState(child) != TableUsedState.NONE) {
                            return true;
                        }
                    }
                }
            }
            return false;
        }

        @Override
        public InsertFromSelectContext appendConflictCondition() {
            SqlBuilder builder = builder();
            withSourceScope(() -> {
                String targetAlias = targetAlias(builder);
                for (Target conflictTarget : nativeConflictTargets()) {
                    Assignment assignment = assignments.get(conflictTarget);
                    builder.separator();
                    renderTarget(builder, conflictTarget, targetAlias);
                    builder.sql(" = ");
                    renderExpression(builder, assignment.insertSource, false);
                }
            });
            return this;
        }

        @Override
        public InsertFromSelectContext appendInsertValues() {
            SqlBuilder builder = builder();
            withSourceScope(() -> {
                for (Assignment assignment : assignments.values()) {
                    if (assignment.insertSource == null) {
                        continue;
                    }
                    builder.separator();
                    String replacement = sourceTableReplacements.get(assignment.insertSource);
                    if (replacement != null && replacement.startsWith("(")) {
                        builder.sql(replacement.substring(1, replacement.length() - 1));
                    } else {
                        renderExpression(builder, assignment.insertSource, true);
                    }
                }
            });
            return this;
        }

        @Override
        public InsertFromSelectContext appendUpdateAssignments(
                boolean targetAlias,
                @Nullable String insertedValuePrefix,
                @Nullable String insertedValueSuffix
        ) {
            SqlBuilder builder = builder();
            withSourceScope(insertedValueReplacements(insertedValuePrefix, insertedValueSuffix), () -> {
                String targetPrefix = targetAlias ? targetAlias(builder) : null;
                for (Assignment assignment : updateAssignments()) {
                    builder.separator();
                    renderTarget(builder, assignment.target, targetPrefix);
                    builder.sql(" = ");
                    if (insertedValuePrefix != null && assignment.updateExpression == assignment.insertSource) {
                        builder.sql(insertedValuePrefix);
                        renderTarget(builder, assignment.target, null);
                        if (insertedValueSuffix != null) {
                            builder.sql(insertedValueSuffix);
                        }
                    } else {
                        renderExpression(builder, assignment.updateExpression, false);
                    }
                }
            });
            return this;
        }

        @Override
        public InsertFromSelectContext appendFakeUpdateAssignment(
                boolean leftTargetAlias,
                boolean rightTargetAlias
        ) {
            SqlBuilder builder = builder();
            Target fake = fakeUpdateTarget();
            renderTarget(builder, fake, leftTargetAlias ? targetAlias(builder) : null);
            builder.sql(" = ");
            renderTarget(builder, fake, rightTargetAlias ? targetAlias(builder) : null);
            return this;
        }

        @Override
        public InsertFromSelectContext appendUpdatePredicates(
                @Nullable String insertedValuePrefix,
                @Nullable String insertedValueSuffix
        ) {
            SqlBuilder builder = builder();
            withSourceScope(insertedValueReplacements(insertedValuePrefix, insertedValueSuffix), () -> {
                if (discriminatorUpdatePredicate != null) {
                    builder.separator();
                    ((Ast) discriminatorUpdatePredicate).renderTo(builder);
                }
                for (Predicate predicate : updatePredicates) {
                    builder.separator();
                    ((Ast) predicate).renderTo(builder);
                }
            });
            return this;
        }

        @Override
        public InsertFromSelectContext appendReturning() {
            if (returningSelections == null) {
                throw new IllegalStateException("No returning selections are available");
            }
            renderReturningSelections(builder(), returningSelections);
            return this;
        }

        private SqlBuilder builder() {
            if (builder == null) {
                throw new IllegalStateException("The capability context cannot render SQL");
            }
            return builder;
        }

        private Map<Object, String> insertedValueReplacements(
                @Nullable String prefix,
                @Nullable String suffix
        ) {
            if (prefix == null) {
                return Collections.emptyMap();
            }
            String actualSuffix = suffix != null ? suffix : "";
            Map<Object, String> map = new HashMap<>();
            for (Assignment assignment : assignments.values()) {
                if (assignment.insertSource != null && assignment.target.definition.size() == 1) {
                    map.put(
                            assignment.insertSource,
                            prefix + assignment.target.definition.name(0) + actualSuffix
                    );
                }
            }
            return map;
        }

        private void withSourceScope(Runnable block) {
            withSourceScope(Collections.emptyMap(), block);
        }

        private void withSourceScope(Map<Object, String> replacements, Runnable block) {
            AstContext astContext = builder().getAstContext();
            astContext.pushStatement(ReactiveAbstractInsertFromSelectImpl.this);
            astContext.pushStatement(sourceQuery);
            Map<Object, String> sourceReplacements = sourceTableReplacements;
            if (!sourceReplacements.isEmpty()) {
                astContext.pushMutationExpressionMap(sourceReplacements);
            }
            if (!replacements.isEmpty()) {
                astContext.pushMutationExpressionMap(replacements);
            }
            try {
                block.run();
            } finally {
                if (!replacements.isEmpty()) {
                    astContext.popMutationExpressionMap();
                }
                if (!sourceReplacements.isEmpty()) {
                    astContext.popMutationExpressionMap();
                }
                astContext.popStatement();
                astContext.popStatement();
            }
        }
    }

    final ExecutionException unsupported(String capability) {
        return new ExecutionException(
                "Dialect \"" + getSqlClient().getDialect().getClass().getName() +
                        "\" cannot preserve " + (isUpsert() ? "upsert" : "insert") +
                        "-from-select semantics: unsupported " + capability
        );
    }

    private void acceptForAnalysis(@NotNull AstVisitor visitor) {
        AstContext astContext = visitor.getAstContext();
        astContext.pushStatement(this);
        astContext.pushStatement(sourceQuery);
        try {
            visitor.visitStatement(this);
            visitor.visitStatement(sourceQuery);
            for (Assignment assignment : assignments.values()) {
                ((Ast) assignment.target.expr).accept(visitor);
                if (assignment.insertSource != null) {
                    ((Ast) assignment.insertSource).accept(visitor);
                }
                if (assignment.updateExpression != null) {
                    ((Ast) assignment.updateExpression).accept(visitor);
                }
            }
            for (Predicate predicate : updatePredicates) {
                ((Ast) predicate).accept(visitor);
            }
            if (discriminatorUpdatePredicate != null) {
                ((Ast) discriminatorUpdatePredicate).accept(visitor);
            }
        } finally {
            astContext.popStatement();
            astContext.popStatement();
        }
    }

    @Override
    public <R> ReactiveExecutable<List<R>> returning(Selection<R> selection) {
        return returning0(Collections.singletonList(selection), null);
    }

    @Override
    public <T1, T2> ReactiveExecutable<List<Tuple2<T1, T2>>> returning(Selection<T1> s1, Selection<T2> s2) {
        return returning0(Arrays.asList(s1, s2), null);
    }

    @Override
    public <T1, T2, T3> ReactiveExecutable<List<Tuple3<T1, T2, T3>>> returning(
            Selection<T1> s1,
            Selection<T2> s2,
            Selection<T3> s3
    ) {
        return returning0(Arrays.asList(s1, s2, s3), null);
    }

    @Override
    public <T1, T2, T3, T4> ReactiveExecutable<List<Tuple4<T1, T2, T3, T4>>> returning(
            Selection<T1> s1,
            Selection<T2> s2,
            Selection<T3> s3,
            Selection<T4> s4
    ) {
        return returning0(Arrays.asList(s1, s2, s3, s4), null);
    }

    @Override
    public <T1, T2, T3, T4, T5> ReactiveExecutable<List<Tuple5<T1, T2, T3, T4, T5>>> returning(
            Selection<T1> s1,
            Selection<T2> s2,
            Selection<T3> s3,
            Selection<T4> s4,
            Selection<T5> s5
    ) {
        return returning0(Arrays.asList(s1, s2, s3, s4, s5), null);
    }

    @Override
    public <T1, T2, T3, T4, T5, T6> ReactiveExecutable<List<Tuple6<T1, T2, T3, T4, T5, T6>>> returning(
            Selection<T1> s1,
            Selection<T2> s2,
            Selection<T3> s3,
            Selection<T4> s4,
            Selection<T5> s5,
            Selection<T6> s6
    ) {
        return returning0(Arrays.asList(s1, s2, s3, s4, s5, s6), null);
    }

    @Override
    public <T1, T2, T3, T4, T5, T6, T7> ReactiveExecutable<List<Tuple7<T1, T2, T3, T4, T5, T6, T7>>> returning(
            Selection<T1> s1,
            Selection<T2> s2,
            Selection<T3> s3,
            Selection<T4> s4,
            Selection<T5> s5,
            Selection<T6> s6,
            Selection<T7> s7
    ) {
        return returning0(Arrays.asList(s1, s2, s3, s4, s5, s6, s7), null);
    }

    @Override
    public <T1, T2, T3, T4, T5, T6, T7, T8> ReactiveExecutable<List<Tuple8<T1, T2, T3, T4, T5, T6, T7, T8>>> returning(
            Selection<T1> s1,
            Selection<T2> s2,
            Selection<T3> s3,
            Selection<T4> s4,
            Selection<T5> s5,
            Selection<T6> s6,
            Selection<T7> s7,
            Selection<T8> s8
    ) {
        return returning0(Arrays.asList(s1, s2, s3, s4, s5, s6, s7, s8), null);
    }

    @Override
    public <T1, T2, T3, T4, T5, T6, T7, T8, T9>
    ReactiveExecutable<List<Tuple9<T1, T2, T3, T4, T5, T6, T7, T8, T9>>> returning(
            Selection<T1> s1,
            Selection<T2> s2,
            Selection<T3> s3,
            Selection<T4> s4,
            Selection<T5> s5,
            Selection<T6> s6,
            Selection<T7> s7,
            Selection<T8> s8,
            Selection<T9> s9
    ) {
        return returning0(Arrays.asList(s1, s2, s3, s4, s5, s6, s7, s8, s9), null);
    }

    @Override
    public <R> ReactiveExecutable<List<R>> returning(TupleMapper<R> mapper) {
        Objects.requireNonNull(mapper, "mapper cannot be null");
        return returning0(mapper.getSelections(), mapper);
    }

    private <R> ReactiveExecutable<List<R>> returning0(
            List<Selection<?>> selections,
            @Nullable TupleCreator<R> tupleCreator
    ) {
        validateMutable();
        List<Selection<?>> immutableSelections = Collections.unmodifiableList(new ArrayList<>(selections));
        return new ReactiveStatements.Prepared<>(execution, scope ->
                execute(scope, immutableSelections, tupleCreator, (statements, plan) ->
                        statements.select(plan).thenApply(rows -> QueryRows.read(scope.client(), plan, rows))));
    }

    static final class Assignment {

        final Target target;
        @Nullable
        final Expression<?> insertSource;
        @Nullable
        final Expression<?> updateExpression;
        final Role role;

        Assignment(Target target, @Nullable Expression<?> insertSource, @Nullable Expression<?> updateExpression, Role role) {
            this.target = target;
            this.insertSource = insertSource;
            this.updateExpression = updateExpression;
            this.role = role;
        }
    }

    static final class Target {

        final Table<?> table;
        final ImmutableProp prop;
        final PropExpressionImplementor<?> expr;
        final ColumnDefinition definition;

        private Target(
                Table<?> table,
                ImmutableProp prop,
                PropExpressionImplementor<?> expr,
                ColumnDefinition definition
        ) {
            this.table = table;
            this.prop = prop;
            this.expr = expr;
            this.definition = definition;
        }

        static Target of(PropExpression<?> expression, MetadataStrategy strategy) {
            if (!(expression instanceof PropExpressionImplementor<?>)) {
                throw new IllegalArgumentException("The target must be a property expression");
            }
            PropExpressionImplementor<?> implementor = (PropExpressionImplementor<?>) expression;
            Table<?> targetTable = implementor.getTable();
            Table<?> parent;
            ImmutableProp prop;
            if (targetTable instanceof TableImplementor<?>) {
                parent = ((TableImplementor<?>) targetTable).getParent();
                prop = ((TableImplementor<?>) targetTable).getJoinProp();
            } else {
                parent = ((TableProxy<?>) targetTable).__parent();
                prop = ((TableProxy<?>) targetTable).__prop();
            }
            if (parent != null && prop != null && implementor.getProp().isId()) {
                targetTable = parent;
            } else {
                prop = implementor.getProp();
            }
            EmbeddedColumns.Partial partial = implementor.getPartial(strategy);
            ColumnDefinition definition = partial != null ? partial : prop.getStorage(strategy);
            return new Target(targetTable, prop, implementor, definition);
        }

        Set<String> columnNames(MetadataStrategy strategy) {
            Set<String> names = new LinkedHashSet<>();
            for (String name : definition) {
                names.add(name);
            }
            return names;
        }

        @Override
        public boolean equals(Object o) {
            // Repeated sourceId()/targetId() calls can allocate distinct delayed joins.
            // All targets have already been checked against the same root table.
            return o instanceof Target other && definition.equals(other.definition);
        }

        @Override
        public int hashCode() {
            return definition.hashCode();
        }

        @Override
        public String toString() {
            return expr.toString();
        }
    }

    private static final class NativeSqlExpression<T> implements ExpressionImplementor<T>, Ast {

        private final Class<T> type;
        private final String sql;

        @SuppressWarnings("unchecked")
        NativeSqlExpression(Class<?> type, String sql) {
            this.type = (Class<T>) type;
            this.sql = sql;
        }

        @Override
        public Class<T> getType() {
            return type;
        }

        @Override
        public int precedence() {
            return 0;
        }

        @Override
        public void accept(@NotNull AstVisitor visitor) {
        }

        @Override
        public void renderTo(@NotNull AbstractSqlBuilder<?> builder) {
            builder.sql(sql);
        }

        @Override
        public boolean hasVirtualPredicate() {
            return false;
        }

        @Override
        public Ast resolveVirtualPredicate(AstContext ctx) {
            return this;
        }
    }

    private final class AnalysisAst implements TypedQueryImplementor {

        @Override
        public List<Selection<?>> getSelections() {
            return Collections.emptyList();
        }

        @Override
        public ReactiveJSqlClientImplementor getSqlClient() {
            return ReactiveAbstractInsertFromSelectImpl.this.getSqlClient();
        }

        @Override
        public void accept(@NotNull AstVisitor visitor) {
            acceptForAnalysis(visitor);
        }

        @Override
        public void renderTo(@NotNull AbstractSqlBuilder<?> builder) {
            renderMutation(builder.assertSimple(), null);
        }

        @Override
        public boolean hasVirtualPredicate() {
            return false;
        }

        @Override
        public Ast resolveVirtualPredicate(AstContext ctx) {
            return this;
        }
    }
}
