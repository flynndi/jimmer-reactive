package io.github.flynndi.jimmer.reactive.quarkus.example.event;

import jakarta.enterprise.event.Observes;
import jakarta.inject.Singleton;

import org.babyfish.jimmer.sql.event.EntityEvent;

import io.github.flynndi.jimmer.reactive.quarkus.example.entity.Book;
import io.quarkus.logging.Log;

@Singleton
public class BookEvents {
    void onChange(@Observes EntityEvent<Book> event) {
        Log.infof("Book %s %s", event.getId(), event.getType());
    }
}
