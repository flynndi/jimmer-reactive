package io.github.flynndi.jimmer.reactive.spring.example.event

import io.github.flynndi.jimmer.reactive.spring.example.entity.Book
import org.babyfish.jimmer.sql.event.EntityEvent
import org.slf4j.LoggerFactory
import org.springframework.context.event.EventListener
import org.springframework.stereotype.Component

@Component
class BookEvents {
    private val log = LoggerFactory.getLogger(BookEvents::class.java)

    @EventListener
    fun onChange(event: EntityEvent<Book>) {
        log.info("Book {} {}", event.id, event.type)
    }
}
