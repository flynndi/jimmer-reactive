package io.github.flynndi.jimmer.reactive.quarkus.runtime.di;

import java.lang.annotation.Annotation;
import java.lang.reflect.Type;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;

import jakarta.annotation.PreDestroy;
import jakarta.enterprise.context.Dependent;
import jakarta.enterprise.event.Event;
import jakarta.enterprise.inject.AmbiguousResolutionException;
import jakarta.enterprise.inject.Any;
import jakarta.enterprise.inject.Default;
import jakarta.enterprise.inject.literal.NamedLiteral;
import jakarta.enterprise.util.TypeLiteral;

import org.jspecify.annotations.Nullable;

import io.quarkus.arc.ArcContainer;
import io.quarkus.arc.InjectableBean;
import io.quarkus.arc.InstanceHandle;
import io.quarkus.datasource.common.runtime.DataSourceUtil;
import io.quarkus.reactive.datasource.ReactiveDataSource;
import io.quarkus.reactive.datasource.ReactiveDataSource.ReactiveDataSourceLiteral;
import io.quarkus.runtime.types.ParameterizedTypeImpl;

/** Resolves application strategies for one managed SQL client. */
public final class SqlClientBeans {
    private final ArcContainer container;
    private final ReactiveDataSourceLiteral dataSourceQualifier;
    private final Dependencies dependencies;

    public SqlClientBeans(ArcContainer container, String dataSourceName, Dependencies dependencies) {
        this.container = container;
        this.dataSourceQualifier = new ReactiveDataSourceLiteral(dataSourceName);
        this.dependencies = dependencies;
    }

    public String dataSourceName() {
        return dataSourceQualifier.value();
    }

    /** Resolve the same concrete {@code Event<T>} and qualifiers that ArC would use at an injection point. */
    public <T> @Nullable Event<T> event(Type payload) {
        Annotation[] qualifiers = DataSourceUtil.isDefault(dataSourceName())
                ? new Annotation[] { Any.Literal.INSTANCE, Default.Literal.INSTANCE, dataSourceQualifier }
                : new Annotation[] { Any.Literal.INSTANCE, dataSourceQualifier };
        // Only a synchronous observer warrants the extra reads and transaction checks on a write.
        if (container.resolveObserverMethods(payload, qualifiers).stream().allMatch(observer -> observer.isAsync())) {
            return null;
        }
        return dependencies.get(container.instance(new ParameterizedTypeImpl(Event.class, payload), qualifiers));
    }

    public <T> @Nullable T optional(Class<T> type) {
        return optional(type, null);
    }

    public <T> @Nullable T optional(TypeLiteral<T> type) {
        return optional(type.getType(), null);
    }

    <T> T named(TypeLiteral<T> type, String ref) {
        T bean = optional(type.getType(), NamedLiteral.of(ref));
        if (bean == null) {
            throw new IllegalArgumentException("No Jimmer bean named '" + ref + "' for data source '" + dataSourceName() + "'");
        }
        return bean;
    }

    private <T> @Nullable T optional(Type type, @Nullable NamedLiteral ref) {
        List<InstanceHandle<T>> selected = candidates(type, dataSourceQualifier, ref);
        if (selected.isEmpty()) {
            selected = candidates(type, Default.Literal.INSTANCE, ref);
        }
        if (selected.size() > 1) {
            throw new AmbiguousResolutionException("Multiple beans of type " + type.getTypeName() +
                    " for Jimmer data source '" + dataSourceName() + "'");
        }
        return selected.isEmpty() ? null : dependencies.get(selected.getFirst());
    }

    private <T> List<InstanceHandle<T>> candidates(Type type, Annotation qualifier, @Nullable NamedLiteral ref) {
        return ref == null ? container.listAll(type, qualifier) : container.listAll(type, qualifier, ref);
    }

    public <T> List<T> matching(Class<T> type) {
        return matching(type, null);
    }

    public <T> List<T> matching(Class<? super T> rawType, @Nullable TypeLiteral<T> parameterizedType) {
        List<T> result = new ArrayList<>();
        Set<InjectableBean<?>> seen = new HashSet<>();
        // Resolve qualifiers separately so another data source's alternative cannot hide a global bean.
        for (Annotation qualifier : List.of(Default.Literal.INSTANCE, dataSourceQualifier)) {
            collectMatching(container.listAll((Type) rawType, qualifier), seen, result);
            if (parameterizedType != null) {
                collectMatching(container.listAll(parameterizedType, qualifier), seen, result);
            }
        }
        return result;
    }

    private <T> void collectMatching(
            List<InstanceHandle<T>> handles,
            Set<InjectableBean<?>> seen,
            List<T> destination) {
        for (InstanceHandle<T> handle : handles) {
            InjectableBean<T> bean = handle.getBean();
            // Inspect qualifiers before get(): unrelated data source beans must not be instantiated.
            if (bean.getQualifiers().stream()
                    .noneMatch(q -> q instanceof ReactiveDataSource ds && !dataSourceQualifier.equals(ds))
                    && seen.add(bean)) {
                T value = dependencies.get(handle);
                if (value != null) {
                    destination.add(value);
                }
            }
        }
    }

    /** Dependent on the synthetic Java client, including strategies resolved lazily after startup. */
    @Dependent
    public static class Dependencies {
        private final ArrayDeque<InstanceHandle<?>> owned = new ArrayDeque<>();
        private boolean closed;

        <T> T get(InstanceHandle<T> handle) {
            T value = handle.get();
            if (value != null && handle.getBean().getScope() == Dependent.class) {
                synchronized (owned) {
                    if (!closed) {
                        owned.push(handle);
                        return value;
                    }
                }
                // A late resolver may have been created while the client was being destroyed.
                handle.destroy();
                throw new IllegalStateException("The Jimmer client has been destroyed");
            }
            return value;
        }

        @PreDestroy
        void destroy() {
            synchronized (owned) {
                if (closed) {
                    return;
                }
                closed = true;
            }
            owned.forEach(InstanceHandle::destroy);
            owned.clear();
        }
    }
}
