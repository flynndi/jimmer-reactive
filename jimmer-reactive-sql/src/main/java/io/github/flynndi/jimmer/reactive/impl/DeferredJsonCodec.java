package io.github.flynndi.jimmer.reactive.impl;

import static org.babyfish.jimmer.jackson.ClassUtils.classExists;

import java.util.List;
import java.util.Map;
import java.util.ServiceLoader;
import java.util.function.Supplier;

import org.babyfish.jimmer.jackson.codec.*;

public final class DeferredJsonCodec implements JsonCodec<Object> {

    private final Supplier<JsonCodec<Object>> factory;
    private volatile JsonCodec<Object> delegate;

    public DeferredJsonCodec() {
        this(DeferredJsonCodec::defaultCodec);
    }

    private DeferredJsonCodec(Supplier<JsonCodec<Object>> factory) {
        this.factory = factory;
    }

    @SuppressWarnings("unchecked")
    private static JsonCodec<Object> defaultCodec() {
        // A failed JsonCodecDetector static initializer would poison subsequent JSON requests.
        if (!classExists("tools.jackson.databind.ObjectMapper") &&
                !classExists("com.fasterxml.jackson.databind.ObjectMapper") &&
                !ServiceLoader.load(JsonCodecProvider.class).iterator().hasNext()) {
            throw new IllegalStateException("JSON support requires Jackson Databind 2 or 3 or a JsonCodecProvider");
        }
        return (JsonCodec<Object>) JsonCodec.jsonCodec();
    }

    private JsonCodec<Object> codec() {
        JsonCodec<Object> result = delegate;
        if (result == null) {
            synchronized (this) {
                result = delegate;
                if (result == null) {
                    delegate = result = factory.get();
                }
            }
        }
        return result;
    }

    @Override
    public JsonCodec<Object> withCustomizations(JsonCodecCustomization... customizations) {
        // BinLogParser customizes a separate codec while the query client is being built.
        var copy = customizations.clone();
        return new DeferredJsonCodec(() -> codec().withCustomizations(copy));
    }

    @Override
    public JsonConverter converter() {
        return codec().converter();
    }

    @Override
    public <T> JsonReader<T> readerFor(Class<T> type) {
        return codec().readerFor(type);
    }

    @Override
    public <T> JsonReader<T> readerFor(TypeCreator<Object> type) {
        return codec().readerFor(type);
    }

    @Override
    public <T> JsonReader<T[]> readerForArrayOf(Class<T> type) {
        return codec().readerForArrayOf(type);
    }

    @Override
    public <T> JsonReader<List<T>> readerForListOf(Class<T> type) {
        return codec().readerForListOf(type);
    }

    @Override
    public <V> JsonReader<Map<String, V>> readerForMapOf(Class<V> type) {
        return codec().readerForMapOf(type);
    }

    @Override
    public JsonReader<Node> treeReader() {
        return codec().treeReader();
    }

    @Override
    public JsonWriter writer() {
        return codec().writer();
    }

    @Override
    public JsonWriter writerFor(Class<?> type) {
        return codec().writerFor(type);
    }

    @Override
    public JsonWriter writerFor(TypeCreator<Object> type) {
        return codec().writerFor(type);
    }

    @Override
    public JacksonVersion version() {
        return codec().version();
    }
}
