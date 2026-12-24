package com.reactivespring.outbox;

import lombok.RequiredArgsConstructor;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Service;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

import java.time.Instant;
import java.util.UUID;

@Service
@RequiredArgsConstructor
public class OutboxService {

    private static final Logger log = LoggerFactory.getLogger(OutboxService.class);

    private final OutboxRepository outboxRepository;

    /**
     * Persists an outbox event as PENDING. The controller calls it right after saving the movie, as a
     * second write and not in the same transaction (see OutboxEvent).
     */
    public Mono<OutboxEvent> saveEvent(String aggregateId, String eventType, String payload) {
        OutboxEvent event = new OutboxEvent(
                UUID.randomUUID().toString(),
                aggregateId,
                eventType,
                payload,
                OutboxEvent.PENDING,
                Instant.now());
        return outboxRepository.save(event);
    }

    /**
     * Relay: runs on a fixed schedule, finds PENDING events, "publishes" them (here: logs),
     * and marks them SENT.  In production, replace the log statement with an actual
     * message broker call (Kafka/RabbitMQ) before marking SENT.
     *
     * Spring subscribes to the returned Flux and starts the 5s delay only when it completes, so two
     * runs never overlap and publish the same event twice. Subscribing here instead would end the
     * method at once and lose that. Spring also logs an error; the next run then tries again.
     */
    @Scheduled(fixedDelay = 5000)
    public Flux<OutboxEvent> relayPendingEvents() {
        return outboxRepository.findByStatus(OutboxEvent.PENDING)
                .concatMap(event -> {     // one after the other, so events keep the order they are read in
                    log.info("Relaying outbox event: type={} aggregateId={}", event.eventType(), event.aggregateId());
                    OutboxEvent sent = new OutboxEvent(
                            event.eventId(),
                            event.aggregateId(),
                            event.eventType(),
                            event.payload(),
                            OutboxEvent.SENT,
                            event.createdAt());
                    return outboxRepository.save(sent);
                })
                .doOnNext(e -> log.debug("Marked event {} as SENT", e.eventId()));
    }
}
