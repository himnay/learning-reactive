package com.learnreactiveprogramming.service;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import reactor.core.publisher.Flux;
import reactor.test.StepVerifier;

import java.time.Duration;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

@DisplayName("CachingOperators")
class CachingOperatorsTest {

    @Test
    @DisplayName("cacheFlux executes source only once for multiple subscribers")
    void cacheFlux_sourceExecutedOnce() {
        CachingOperators ops = new CachingOperators();
        var cached = ops.cacheFlux();

        List<String> first = cached.collectList().block();
        List<String> second = cached.collectList().block();

        // Each row carries the number of the query that produced it
        assertThat(first).containsExactly("row1-1", "row2-1");
        assertThat(second).isEqualTo(first);
    }

    @Test
    @DisplayName("cacheMono returns same value on repeated subscription")
    void cacheMono_returnsCachedValue() {
        CachingOperators ops = new CachingOperators();
        var cached = ops.cacheMono();

        StepVerifier.create(cached)
                .expectNext("mono-result")
                .verifyComplete();

        StepVerifier.create(cached)
                .expectNext("mono-result")
                .verifyComplete();
    }

    @Test
    @DisplayName("cacheWithTtl replays for 5 seconds, then queries again")
    void cacheWithTtl_reloadsAfterExpiry() {
        StepVerifier.withVirtualTime(() -> {
                    Flux<String> cached = new CachingOperators().cacheWithTtl();
                    return cached
                            .concatWith(cached.delaySubscription(Duration.ofSeconds(4)))
                            .concatWith(cached.delaySubscription(Duration.ofSeconds(2)));
                })
                .expectNext("row1-1", "row2-1")
                .thenAwait(Duration.ofSeconds(4))
                .expectNext("row1-1", "row2-1")
                .thenAwait(Duration.ofSeconds(2))
                .expectNext("row1-2", "row2-2")
                .verifyComplete();
    }

    @Test
    @DisplayName("shareFlux runs the source again for a subscriber that arrives after completion")
    void shareFlux_resubscribesAfterCompletion() {
        var shared = new CachingOperators().shareFlux();

        assertThat(shared.collectList().block()).containsExactly("row1-1", "row2-1");
        assertThat(shared.collectList().block()).containsExactly("row1-2", "row2-2");
    }

    @Test
    @DisplayName("replayFlux allows late subscriber to get last n items")
    void replayFlux_allowsLateSubscriber() {
        CachingOperators ops = new CachingOperators();
        var replayed = ops.replayFlux();

        // First subscriber triggers the source
        List<String> first = replayed.collectList().block();
        assertThat(first).containsExactly("row1-1", "row2-1");

        // The late one gets the same items from the replay buffer, without a second query
        List<String> late = replayed.collectList().block();
        assertThat(late).isEqualTo(first);
    }
}
