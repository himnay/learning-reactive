package com.reactivespring.outbox;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.context.annotation.AnnotationConfigApplicationContext;
import org.springframework.scheduling.annotation.EnableScheduling;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

import java.time.Duration;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

class OutboxServiceTest {

    @EnableScheduling
    static class SchedulingConfig {
    }

    @Test
    @DisplayName("A relay run that takes longer than the 5s delay is not overtaken by the next one")
    void relayRunsDoNotOverlap() throws InterruptedException {
        AtomicInteger runsStarted = new AtomicInteger();
        OutboxEvent pending = new OutboxEvent("e1", "m1", "MOVIE_CREATED", "Batman", OutboxEvent.PENDING, null);
        OutboxRepository repository = mock(OutboxRepository.class);
        when(repository.findByStatus(OutboxEvent.PENDING)).thenReturn(Flux.defer(() -> {
            runsStarted.incrementAndGet();
            return Flux.just(pending);
        }));
        when(repository.save(any())).thenReturn(Mono.never());   // a database that doesn't answer

        try (var context = new AnnotationConfigApplicationContext()) {
            context.register(SchedulingConfig.class);
            context.registerBean(OutboxService.class, () -> new OutboxService(repository));
            context.refresh();
            Thread.sleep(Duration.ofSeconds(6));
        }

        assertThat(runsStarted).hasValue(1);
    }
}
