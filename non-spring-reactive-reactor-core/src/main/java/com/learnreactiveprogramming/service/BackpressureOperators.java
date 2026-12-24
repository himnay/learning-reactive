package com.learnreactiveprogramming.service;

import reactor.core.publisher.BufferOverflowStrategy;
import reactor.core.publisher.Flux;
import reactor.core.publisher.FluxSink;

/**
 * Backpressure: a subscriber asks for n items with request(n), and a publisher may not send more.
 * A source that cannot slow down (a sensor, a clock, a message listener) needs a rule for the
 * items nobody has asked for yet: buffer them, drop them, or keep only the latest.
 *
 * The rule only shows with a subscriber that asks for less than the source emits. A plain
 * subscribe() asks for Long.MAX_VALUE items, so nothing is ever buffered or dropped. The tests
 * ask for 10 items first and for the rest only after the source has pushed everything.
 */
public class BackpressureOperators {

    /**
     * BUFFER, with a limit: items wait in a buffer of 10.  When it is full, DROP_OLDEST
     * discards the oldest one to make room.  Without a limit the buffer grows until memory runs out.
     * With a demand of 10: 1..10 are delivered, 11..90 are dropped, 91..100 wait in the buffer.
     */
    public Flux<Integer> onBackpressureBuffer() {
        return Flux.range(1, 100)
                .onBackpressureBuffer(10, dropped ->
                        System.out.println("Dropped oldest: " + dropped),
                        BufferOverflowStrategy.DROP_OLDEST);
    }

    /**
     * DROP: items that arrive without outstanding demand are silently discarded.
     * Here the rule is set on Flux.create; onBackpressureDrop() does the same for an existing Flux.
     * Best for metrics/telemetry where losing a sample is acceptable.
     */
    public Flux<Integer> onBackpressureDrop() {
        return Flux.<Integer>create(sink -> {
            for (int i = 1; i <= 100; i++) {
                sink.next(i);
            }
            sink.complete();
        }, FluxSink.OverflowStrategy.DROP);
    }

    /**
     * LATEST: only the most recent unseen item is kept when subscriber is slow.
     * Earlier pending items are replaced by the newer one.
     * Good for UI state updates where only the freshest value matters.
     */
    public Flux<Integer> onBackpressureLatest() {
        return Flux.range(1, 100)
                .onBackpressureLatest();
    }

    /**
     * limitRate(n) splits a large demand into small requests to the source: 10 at first, then
     * 8 more each time 75% of the batch has been consumed.  The source is throttled, nothing is lost.
     */
    public Flux<Integer> limitRate() {
        return Flux.range(1, 100)
                .doOnRequest(n -> System.out.println("Requested: " + n))
                .limitRate(10);
    }

    /**
     * take(n) requests at most n items, then cancels the source and completes.
     * limitRate() only throttles; take() ends the stream.
     */
    public Flux<Integer> limitRequest() {
        return Flux.range(1, 100)
                .take(5);
    }
}
