package com.learnreactiveprogramming.service;

import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

import java.time.Duration;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Caching and multicasting operators control when the upstream source is subscribed
 * and how many times the "expensive" operation is actually executed.
 *
 * cache(): subscribes once and replays the result to every later subscriber.
 * share(): one subscription for everyone who is subscribed at the same time; nothing is replayed.
 * replay(n): keeps n items in history for late subscribers.
 */
public class CachingOperators {

    private final AtomicInteger dbCallCount = new AtomicInteger(0);

    private Flux<String> expensiveDbQuery() {
        return Flux.defer(() -> {
            int callNo = dbCallCount.incrementAndGet();
            System.out.println("DB query executed, call #" + callNo);
            return Flux.just("row1-" + callNo, "row2-" + callNo);
        });
    }

    /**
     * cache(): the first subscriber triggers the upstream; subsequent subscribers
     * receive the cached (replayed) items without re-triggering the source.
     * An error is cached too: after a failed first call every subscriber gets that error.
     */
    public Flux<String> cacheFlux() {
        return expensiveDbQuery().cache();
    }

    /**
     * cache() on Mono works identically: executes once, replays to all subscribers.
     */
    public Mono<String> cacheMono() {
        return Mono.defer(() -> {
            System.out.println("Mono DB query executed");
            return Mono.just("mono-result");
        }).cache();
    }

    /**
     * cache(Duration): cached items expire after the TTL.
     * After expiry, the next subscriber re-triggers the upstream source.
     */
    public Flux<String> cacheWithTtl() {
        return expensiveDbQuery().cache(Duration.ofSeconds(5));
    }

    /**
     * share(): the first subscriber starts the source, and later ones join it and miss what was
     * already emitted.  A subscriber that arrives AFTER the source has completed starts it again,
     * so here it runs a second query (cache() would replay the first).  Use for live events.
     */
    public Flux<String> shareFlux() {
        return expensiveDbQuery().share();
    }

    /**
     * replay(n): creates a ConnectableFlux that keeps the last n items in a buffer.
     * Late subscribers (after connection) still receive the last n items.
     * autoConnect(1) connects when the first subscriber arrives.
     */
    public Flux<String> replayFlux() {
        return expensiveDbQuery()
                .replay(3)
                .autoConnect(1);
    }
}
