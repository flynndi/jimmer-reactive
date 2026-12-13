package io.github.flynndi.jimmer.reactive.quarkus.runtime.meta;

import java.util.Set;

import org.babyfish.jimmer.sql.meta.MetaStringResolver;
import org.eclipse.microprofile.config.ConfigProvider;

import io.quarkus.runtime.configuration.ConfigurationException;
import io.smallrye.common.expression.Expression;

/** Resolves configuration expressions and the legacy {key} shorthand in Jimmer annotations. */
public enum QuarkusMetaStringResolver implements MetaStringResolver {
    INSTANCE;

    @Override
    public String resolve(String propertyValue) {
        String value = propertyValue.stripLeading();
        if (value.startsWith("{") && value.stripTrailing().endsWith("}")) {
            value = '$' + value;
        } else if (!value.contains("${")) {
            return value;
        }
        var config = ConfigProvider.getConfig();
        var expression = Expression.compile(value, Expression.Flag.LENIENT_SYNTAX, Expression.Flag.NO_TRIM);
        return expression.evaluate((context, result) -> {
            String key = context.getKey();
            var resolved = config.getOptionalValue(key, String.class);
            if (resolved.isPresent()) {
                result.append(resolved.get());
            } else if (context.hasDefault()) {
                context.expandDefault();
            } else {
                throw new ConfigurationException("Cannot resolve '" + key + "' in Jimmer mapping '" +
                        propertyValue + "'", Set.of(key));
            }
        });
    }
}
