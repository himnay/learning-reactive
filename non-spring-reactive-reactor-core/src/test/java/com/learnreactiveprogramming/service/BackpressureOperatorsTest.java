package com.learnreactiveprogramming.service;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import reactor.core.publisher.Flux;
import reactor.test.StepVerifier;
import reactor.test.subscriber.TestSubscriber;

import java.util.List;
import java.util.stream.IntStream;

import static org.assertj.core.api.Assertions.assertThat;

@DisplayName("BackpressureOperators")
class BackpressureOperatorsTest {

    private final BackpressureOperators ops = new BackpressureOperators();

    /** Asks for 10 items, lets the source push everything it has, and only then asks for the rest. */
    private static List<Integer> receivedBySlowSubscriber(Flux<Integer> source) {
        TestSubscriber<Integer> subscriber = TestSubscriber.builder().initialRequest(10).build();
        source.subscribe(subscriber);
        subscriber.request(Long.MAX_VALUE);
        subscriber.block();
        return subscriber.getReceivedOnNext();
    }

    private static List<Integer> range(int first, int last) {
        return IntStream.rangeClosed(first, last).boxed().toList();
    }

    @Test
    @DisplayName("onBackpressureBuffer keeps the newest 10 of the items nobody had asked for")
    void onBackpressureBuffer_dropsOldest() {
        List<Integer> received = receivedBySlowSubscriber(ops.onBackpressureBuffer());

        assertThat(received.subList(0, 10)).isEqualTo(range(1, 10));
        assertThat(received.subList(10, received.size())).isEqualTo(range(91, 100));
    }

    @Test
    @DisplayName("onBackpressureDrop loses every item beyond the demand")
    void onBackpressureDrop_dropsBeyondDemand() {
        assertThat(receivedBySlowSubscriber(ops.onBackpressureDrop())).isEqualTo(range(1, 10));
    }

    @Test
    @DisplayName("onBackpressureLatest keeps only the last item beyond the demand")
    void onBackpressureLatest_keepsLastItem() {
        assertThat(receivedBySlowSubscriber(ops.onBackpressureLatest()))
                .containsExactly(1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 100);
    }

    @Test
    @DisplayName("limitRate emits all 100 items via throttled prefetch")
    void limitRate_emitsAllItems() {
        StepVerifier.create(ops.limitRate())
                .expectNextCount(100)
                .verifyComplete();
    }

    @Test
    @DisplayName("limitRequest emits exactly 5 items and completes")
    void limitRequest_emitsFiveItems() {
        StepVerifier.create(ops.limitRequest())
                .expectNext(1, 2, 3, 4, 5)
                .verifyComplete();
    }
}
