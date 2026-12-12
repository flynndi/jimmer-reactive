// Jimmer Reactive: Use the shared query and metadata contract.
package org.babyfish.jimmer.sql.ast.impl.mutation;

import org.babyfish.jimmer.meta.ImmutableProp;
import org.babyfish.jimmer.meta.ImmutableType;
import org.babyfish.jimmer.meta.KeyMatcher;
import org.babyfish.jimmer.meta.MappedId;
import org.babyfish.jimmer.runtime.ImmutableSpi;
import org.babyfish.jimmer.sql.InheritanceType;
import org.babyfish.jimmer.sql.ast.impl.value.PropertyGetter;
import org.babyfish.jimmer.sql.runtime.ReactiveJSqlClientImplementor;
import org.jetbrains.annotations.NotNull;
import org.jspecify.annotations.Nullable;

import java.util.*;
import java.util.function.Predicate;

public final class Shape {

    private final ImmutableType type;

    private final List<PropertyGetter> getters;

    private final int hash;
    
    private Map<ImmutableProp, List<PropertyGetter>> getterMap;

    private Set<PropertyGetter> getterSet;

    private List<PropertyGetter> columnDefinitionGetters;

    private Boolean isIdOnly;

    Shape(ImmutableType type, List<PropertyGetter> getters) {
        this.type = type;
        this.getters = List.copyOf(getters);
        this.hash = this.getters.hashCode();
    }

    public static Shape of(ReactiveJSqlClientImplementor sqlClient, ImmutableSpi spi, Predicate<ImmutableProp> propFilter) {
        return of(sqlClient, spi.__type(), spi, propFilter);
    }

    public static Shape of(
            ReactiveJSqlClientImplementor sqlClient,
            ImmutableType type,
            ImmutableSpi spi,
            Predicate<ImmutableProp> propFilter
    ) {
        return new Shape(
                type,
                PropertyGetter.entityGetters(sqlClient, type, spi, withoutMappedIdProps(type, propFilter))
        );
    }

    public static Shape fullOf(ReactiveJSqlClientImplementor sqlClient, Class<?> type) {
        ImmutableType immutableType = ImmutableType.get(type);
        return new Shape(
                immutableType,
                PropertyGetter.entityGetters(sqlClient, immutableType, null, withoutMappedIdProps(immutableType, null))
        );
    }

    Shape withId(ReactiveJSqlClientImplementor sqlClient) {
        if (!getIdGetters().isEmpty()) {
            return this;
        }
        List<PropertyGetter> newGetters = new ArrayList<>(PropertyGetter.propertyGetters(sqlClient, type.getIdProp()));
        newGetters.addAll(getters);
        return new Shape(type, newGetters);
    }

    @NotNull
    public ImmutableType getType() {
        return type;
    }

    @NotNull
    public List<PropertyGetter> getGetters() {
        return getters;
    }

    public boolean isIdOnly() {
        Boolean isIdOnly = this.isIdOnly;
        if (isIdOnly == null) {
            boolean hasId = false;
            boolean hasNonId = false;
            for (PropertyGetter getter : getters) {
                if (getter.prop().isId()) {
                    hasId = true;
                } else {
                    hasNonId = true;
                    break;
                }
            }
            this.isIdOnly = isIdOnly = hasId && !hasNonId;
        }
        return isIdOnly;
    }

    public boolean isWild(Set<ImmutableProp> keyProps) {
        for (PropertyGetter getter : getters) {
            if (getter.prop().isId()) {
                return false;
            }
            if (keyProps != null && keyProps.contains(getter.prop())) {
                return false;
            }
        }
        return true;
    }

    public Map<ImmutableProp, List<PropertyGetter>> getGetterMap() {
        Map<ImmutableProp, List<PropertyGetter>> getterMap = this.getterMap;
        if (getterMap == null) {
            getterMap = new TreeMap<>(Comparator.comparing(ImmutableProp::getName));
            for (PropertyGetter getter : getters) {
                getterMap.computeIfAbsent(getter.prop(), it -> new ArrayList<>()).add(getter);
            }
            for (Map.Entry<ImmutableProp, List<PropertyGetter>> e : getterMap.entrySet()) {
                e.setValue(Collections.unmodifiableList(e.getValue()));
            }
            this.getterMap = getterMap = Collections.unmodifiableMap(getterMap);
        }
        return getterMap;
    }

    public List<PropertyGetter> getColumnDefinitionGetters() {
        List<PropertyGetter> columnDefinitionGetters = this.columnDefinitionGetters;
        if (columnDefinitionGetters == null) {
            columnDefinitionGetters = new ArrayList<>();
            for (PropertyGetter getter : getters) {
                if (getter.prop().isColumnDefinition()) {
                    columnDefinitionGetters.add(getter);
                }
            }
            this.columnDefinitionGetters = columnDefinitionGetters;
        }
        return columnDefinitionGetters;
    }

    public List<PropertyGetter> getIdGetters() {
        return propertyGetters(type.getIdProp());
    }

    /** Resolve the discriminator on the full shape, including when a new draft omits it. */
    public @Nullable PropertyGetter getSingleTableDiscriminator(ImmutableSpi entity) {
        var info = type.getInheritanceInfo();
        if (info == null) return null;
        if (info.getStrategy() != InheritanceType.SINGLE_TABLE || !type.isInstantiable()) {
            throw new UnsupportedOperationException("Expected a concrete single-table type for " + type);
        }
        var prop = info.getDiscriminatorProp(type);
        if (entity.__isLoaded(prop.getId()) && !Objects.equals(entity.__get(prop.getId()), info.getDiscriminatorValue(type))) {
            throw new IllegalArgumentException("Discriminator " + prop + " does not match " + type);
        }
        return propertyGetters(prop).getFirst();
    }

    public PropertyGetter getVersionGetter() {
        List<PropertyGetter> items = propertyGetters(type.getVersionProp());
        return items.isEmpty() ? null : items.get(0);
    }

    public List<PropertyGetter> propertyGetters(ImmutableProp prop) {
        List<PropertyGetter> items;
        if (prop == null) {
            items = null;
        } else {
            items = getGetterMap().get(prop);
        }
        if (items == null) {
            return Collections.emptyList();
        }
        return items;
    }

    public boolean contains(PropertyGetter getter) {
        Set<PropertyGetter> set = this.getterSet;
        if (set == null) {
            this.getterSet = set = new HashSet<>(getters);
        }
        return set.contains(getter);
    }

    public KeyMatcher.Group group(KeyMatcher keyMatcher) {
        return group(keyMatcher, Collections.emptySet());
    }

    public KeyMatcher.Group group(KeyMatcher keyMatcher, Collection<ImmutableProp> implicitProps) {
        List<ImmutableProp> props = new ArrayList<>(getters.size());
        for (PropertyGetter getter : getters) {
            props.add(getter.prop());
        }
        props.addAll(implicitProps);
        return keyMatcher.match(props);
    }

    public Set<ImmutableProp> keyProps(KeyMatcher keyMatcher) {
        return keyProps(keyMatcher, Collections.emptySet());
    }

    public Set<ImmutableProp> keyProps(KeyMatcher keyMatcher, Collection<ImmutableProp> implicitProps) {
        KeyMatcher.Group group = group(keyMatcher, implicitProps);
        if (group == null) {
            return Collections.emptySet();
        }
        return group.getProps();
    }

    @Override
    public int hashCode() {
        return hash;
    }

    @Override
    public boolean equals(Object obj) {
        if (this == obj) {
            return true;
        }
        if (!(obj instanceof Shape)) {
            return false;
        }
        Shape other = (Shape) obj;
        return hash == other.hash && getters.equals(other.getters);
    }

    @Override
    public String toString() {
        StringBuilder builder = new StringBuilder();
        builder.append('[');
        boolean addComma = false;
        for (PropertyGetter getter : getters) {
            if (addComma) {
                builder.append(", ");
            } else {
                addComma = true;
            }
            builder.append(getter);
        }
        builder.append(']');
        return builder.toString();
    }

    private static Predicate<ImmutableProp> withoutMappedIdProps(
            ImmutableType type,
            Predicate<ImmutableProp> propFilter
    ) {
        List<MappedId> mappedIds = type.getMappedIds();
        if (mappedIds.isEmpty()) {
            return propFilter;
        }
        Set<ImmutableProp> mappedIdProps = new HashSet<>(mappedIds.size());
        for (MappedId mappedId : mappedIds) {
            mappedIdProps.add(mappedId.getProp());
        }
        if (propFilter == null) {
            return prop -> !mappedIdProps.contains(prop);
        }
        return prop -> !mappedIdProps.contains(prop) && propFilter.test(prop);
    }
}
