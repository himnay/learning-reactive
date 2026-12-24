package com.learnreactiveprogramming.advanced;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import reactor.test.StepVerifier;

import java.time.Duration;
import java.util.List;

@DisplayName("VirtualTime advanced tests")
class VirtualTimeTest {

    @Test
    @DisplayName("interval with virtual time avoids real sleeping")
    void testIntervalWithVirtualTime() {
        StepVerifier.withVirtualTime(() -> Flux.interval(Duration.ofSeconds(1)).take(3))
                .expectSubscription()
                .thenAwait(Duration.ofSeconds(3))
                .expectNext(0L, 1L, 2L)
                .verifyComplete();
    }

    @Test
    @DisplayName("buffer(Duration) groups items emitted within the window")
    void testBufferWithDuration() {
        StepVerifier.withVirtualTime(() ->
                        Flux.interval(Duration.ofMillis(200))
                                .take(4)
                                .buffer(Duration.ofSeconds(1)))
                .expectSubscription()
                .thenAwait(Duration.ofSeconds(2))
                .expectNext(List.of(0L, 1L, 2L, 3L)) // the source completes at 800ms, inside the first window
                .verifyComplete();
    }

    @Test
    @DisplayName("delayElements shifts each item by the given duration")
    void testDelayElements() {
        StepVerifier.withVirtualTime(() ->
                        Flux.just("a", "b", "c")
                                .delayElements(Duration.ofSeconds(1)))
                .expectSubscription()
                .thenAwait(Duration.ofSeconds(3))
                .expectNext("a", "b", "c")
                .verifyComplete();
    }

    @Test
    @DisplayName("sample emits the latest item at every tick, even while the source is busy")
    void testSample() {
        // items 0..9 at 100ms, 200ms … 1000ms; ticks at 330, 660 and 990ms; completion flushes the last item
        StepVerifier.withVirtualTime(() ->
                        Flux.interval(Duration.ofMillis(100)).take(10).sample(Duration.ofMillis(330)))
                .thenAwait(Duration.ofSeconds(1))
                .expectNext(2L, 5L, 8L, 9L)
                .verifyComplete();
    }

    @Test
    @DisplayName("sampleTimeout is debounce: it emits an item only after a quiet period")
    void testDebounce() {
        // same source: items keep coming every 100ms, so 330ms of silence never happens before the end
        StepVerifier.withVirtualTime(() ->
                        Flux.interval(Duration.ofMillis(100)).take(10)
                                .sampleTimeout(item -> Mono.delay(Duration.ofMillis(330))))
                .thenAwait(Duration.ofSeconds(2))
                .expectNext(9L)
                .verifyComplete();
    }
}
