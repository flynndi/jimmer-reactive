package io.github.flynndi.jimmer.reactive.spring.example.event;

import org.babyfish.jimmer.sql.event.EntityEvent;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.context.event.EventListener;
import org.springframework.stereotype.Component;

import io.github.flynndi.jimmer.reactive.spring.example.entity.Book;

@Component
public class BookEvents {
    private static final Logger LOGGER = LoggerFactory.getLogger(BookEvents.class);

    @EventListener
    public void onChange(EntityEvent<Book> event) {
        LOGGER.info("Book {} {}", event.getId(), event.getType());
    }
}
