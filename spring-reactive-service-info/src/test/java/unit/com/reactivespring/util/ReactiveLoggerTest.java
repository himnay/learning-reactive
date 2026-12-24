package com.reactivespring.util;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.slf4j.MDC;
import reactor.core.publisher.Mono;
import reactor.core.scheduler.Schedulers;

import java.util.ArrayList;
import java.util.List;

import static com.reactivespring.util.ReactiveLogger.withCorrelationId;
import static com.reactivespring.util.ReactiveLogger.withMdc;
import static org.assertj.core.api.Assertions.assertThat;

class ReactiveLoggerTest {

    @Test
    @DisplayName("The correlation id reaches the MDC on another thread, and is gone after the log action")
    void contextValueIsInTheMdcOnlyWhileLogging() {
        List<String> seen = new ArrayList<>();

        Mono.just("movie")
                .publishOn(Schedulers.parallel())
                .doOnEach(withMdc("correlationId", _ -> seen.add(MDC.get("correlationId"))))
                .doOnNext(_ -> seen.add(MDC.get("correlationId")))
                .transform(withCorrelationId("abc-123"))
                .block();

        assertThat(seen).containsExactly("abc-123", null);
    }
}
