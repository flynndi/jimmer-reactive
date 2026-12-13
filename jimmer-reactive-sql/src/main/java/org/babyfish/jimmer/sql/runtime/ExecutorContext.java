// Jimmer Reactive: Capture the application stack before asynchronous connection acquisition.
package org.babyfish.jimmer.sql.runtime;

import java.util.List;

import org.jspecify.annotations.Nullable;

/** The call site associated with one SQL operation and all its follow-up statements. */
public final class ExecutorContext {

    private final List<StackTraceElement> elements;
    private final List<StackTraceElement> matchedElements;

    private ExecutorContext(List<StackTraceElement> elements, List<StackTraceElement> matchedElements) {
        this.elements = elements;
        this.matchedElements = matchedElements;
    }

    public StackTraceElement getPrimaryElement() {
        return matchedElements.getFirst();
    }

    public List<StackTraceElement> getMatchedElements() {
        return matchedElements;
    }

    public List<StackTraceElement> getElements() {
        return elements;
    }

    public static @Nullable ExecutorContext create(ReactiveJSqlClientImplementor client) {
        var prefixes = client.getExecutorContextPrefixes();
        if (prefixes.isEmpty()) {
            return null;
        }
        var elements = List.of(Thread.currentThread().getStackTrace());
        var matched = elements.stream().filter(frame -> frame.getLineNumber() >= 0 &&
                prefixes.stream().anyMatch(frame.getClassName()::startsWith)).toList();
        return matched.isEmpty() ? null : new ExecutorContext(elements, matched);
    }
}
