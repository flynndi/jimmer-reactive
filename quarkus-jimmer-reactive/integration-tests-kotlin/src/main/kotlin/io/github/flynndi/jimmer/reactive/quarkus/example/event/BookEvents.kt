package io.github.flynndi.jimmer.reactive.quarkus.example.event

import io.github.flynndi.jimmer.reactive.quarkus.example.entity.Book
import io.quarkus.logging.Log
import jakarta.enterprise.event.Observes
import jakarta.inject.Singleton
import org.babyfish.jimmer.sql.event.EntityEvent

@Singleton
class BookEvents {
    fun onChange(@Observes event: EntityEvent<Book>) {
        Log.infof("Book %s %s", event.id, event.type)
    }
}
