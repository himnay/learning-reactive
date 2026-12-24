package com.learnreactiveprogramming.service;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import reactor.test.StepVerifier;

import static org.assertj.core.api.Assertions.assertThat;

@DisplayName("SchedulerOperators")
class SchedulerOperatorsTest {

    private final SchedulerOperators ops = new SchedulerOperators();

    @Test
    @DisplayName("subscribeOnBoundedElastic runs the source on boundedElastic thread")
    void subscribeOnBoundedElastic_runsOnCorrectThread() {
        var thread = new String[1];

        StepVerifier.create(ops.subscribeOnBoundedElastic().doOnNext(v -> thread[0] = Thread.currentThread().getName()))
                .expectNext("result")
                .verifyComplete();

        assertThat(thread[0]).startsWith("boundedElastic");
    }

    @Test
    @DisplayName("publishOnParallel maps items on a parallel thread")
    void publishOnParallel_mapsItemsOnParallelThread() {
        var thread = new String[1];

        StepVerifier.create(ops.publishOnParallel().doOnNext(i -> thread[0] = Thread.currentThread().getName()))
                .expectNext(2, 4, 6, 8, 10)
                .verifyComplete();

        assertThat(thread[0]).startsWith("parallel");
    }

    @Test
    @DisplayName("subscribeOnVsPublishOn produces uppercase items")
    void subscribeOnVsPublishOn_producesUppercase() {
        StepVerifier.create(ops.subscribeOnVsPublishOn())
                .expectNext("A", "B", "C")
                .verifyComplete();
    }

    @Test
    @DisplayName("wrapBlockingCall runs the blocking code on boundedElastic")
    void wrapBlockingCall_runsOnBoundedElastic() {
        StepVerifier.create(ops.wrapBlockingCall())
                .expectNextMatches(v -> v.startsWith("legacy-result-boundedElastic"))
                .verifyComplete();
    }
}
