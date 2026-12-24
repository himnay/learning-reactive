package com.reactivespring.outbox;

import org.springframework.data.annotation.Id;
import org.springframework.data.mongodb.core.mapping.Document;

import java.time.Instant;

/**
 * One row of the outbox: an event saved next to the movie it describes. A relay later reads the
 * PENDING events, publishes them to the message broker and marks them SENT, so an event isn't lost
 * when the broker is down.
 *
 * Here the movie and its event are two separate writes, so a crash between them still loses the
 * event. The full pattern puts both into one database transaction, which MongoDB offers only on a
 * replica set.
 */
@Document(collection = "outbox_events")
public record OutboxEvent(
        @Id String eventId,
        String aggregateId,
        String eventType,
        String payload,
        String status,   // PENDING | SENT
        Instant createdAt
) {
    public static final String PENDING = "PENDING";
    public static final String SENT = "SENT";
}
