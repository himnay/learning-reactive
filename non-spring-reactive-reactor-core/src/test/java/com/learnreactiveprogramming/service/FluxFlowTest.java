package com.learnreactiveprogramming.service;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import reactor.core.publisher.Flux;
import reactor.test.StepVerifier;

import java.time.Duration;

class FluxFlowTest {

    private FluxFlow fluxFlow = new FluxFlow();

    @Test
    @DisplayName("expectNext() using flux stream")
    void fluxStreamEventTest() {
        var stringFlux = fluxFlow.fluxPublisher();

        StepVerifier.create(stringFlux)
                .expectNext("******Himansu******", "******Sanjay******")
                .verifyComplete();
    }

    @Test
    @DisplayName("expectNextCount() using flux stream")
    void fluxStreamEventCountTest() {
        Flux<String> stringFlux = fluxFlow.fluxPublisher();

        StepVerifier.create(stringFlux)
                .expectNextCount(2)
                .verifyComplete();
    }

    @Test
    @DisplayName("expectNext() and expectNextCount() using flux stream")
    void fluxStreamEventEventAndCountTest() {
        var stringFlux = fluxFlow.fluxPublisher();

        StepVerifier.create(stringFlux)
                .expectNext("******Himansu******")
                .expectNextCount(1)
                .verifyComplete();
    }

    @Test
    @DisplayName("map() using flux stream")
    void fluxStreamEventMapTest() {
        StepVerifier.create(fluxFlow.fluxTransformUsingMapPublisher())
                .expectNext("19-******HIMANSU******", "18-******SANJAY******")
                .verifyComplete();
    }

    @Test
    @DisplayName("transform() using flux stream")
    void fluxStreamEventTransformTest() {
        var stringFlux = fluxFlow.fluxTransformPublisher();

        StepVerifier.create(stringFlux)
                .expectNext("HIMANSU")
                .verifyComplete();
    }

    @Test
    @DisplayName("filter() using flux stream")
    void fluxStreamEventFilterTest() {
        var stringFlux = fluxFlow.fluxFilterPublisher("himansu");

        StepVerifier.create(stringFlux)
                .expectNext("******Himansu******")
                .verifyComplete();
    }

    @Test
    @DisplayName("flatMap() using flux stream")
    void fluxStreamEventFlatMapTest() {
        var stringFlux = fluxFlow.fluxFlatMapPublisher();

        StepVerifier.create(stringFlux)
                .expectNext("H", "i", "m", "a", "n", "s", "u", "N", "a", "y", "a", "k")
                .verifyComplete();
    }

    @Test
    @DisplayName("flatMap() with random delays: all letters arrive, in no fixed order")
    void fluxStreamEventFlatMapDelayTest() {
        StepVerifier.withVirtualTime(fluxFlow::fluxFlatMapDelayPublisher)
                .thenAwait(Duration.ofSeconds(10))
                .expectNextCount(12)
                .verifyComplete();
    }

    @Test
    @DisplayName("concatMap() with random delays: the second name waits for the first")
    void fluxStreamEventConcatMapDelayTest() {
        StepVerifier.withVirtualTime(fluxFlow::fluxConcatMapDelayPublisher)
                .thenAwait(Duration.ofSeconds(20))
                .expectNext("H", "i", "m", "a", "n", "s", "u", "N", "a", "y", "a", "k")
                .verifyComplete();
    }

    @Test
    @DisplayName("defaultIfEmpty() using flux stream")
    void fluxDefaultIfEmptyTest() {
        Flux<String> stringMono = fluxFlow.fluxEmptyPublisher();

        StepVerifier.create(stringMono)
                .expectNext("default")
                .verifyComplete();
    }

    @Test
    @DisplayName("switchIfEmpty() using flux stream")
    void fluxSwitchIfEmptyTest() {
        Flux<String> stringMono = fluxFlow.fluxSwitchIfEmptyPublisher();

        StepVerifier.create(stringMono)
                .expectNext("default")
                .verifyComplete();
    }
}