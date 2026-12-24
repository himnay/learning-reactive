package com.reactivespring.util;

import org.slf4j.MDC;
import reactor.core.publisher.Mono;
import reactor.core.publisher.Signal;

import java.util.function.Consumer;
import java.util.function.Function;

/**
 * Utility for propagating MDC correlation data in reactive pipelines.
 *
 * MDC is a ThreadLocal, and a reactive stream may change threads between any two operators, so a
 * value put there at the start of a request can't be trusted later on. The value therefore travels
 * in the Reactor Context, and is copied into the MDC only while one log statement runs.
 */
public final class ReactiveLogger {

    private ReactiveLogger() {}

    /**
     * Runs a log action for each element, with one Context value in the MDC while it runs.
     * Use it with doOnEach, whose signals carry the subscriber's Context (doOnNext has no access to it):
     * <pre>{@code
     * mono.doOnEach(withMdc("correlationId", movie -> log.info("Saved {}", movie)))
     *     .transform(withCorrelationId("abc-123"))
     * }</pre>
     */
    public static <T> Consumer<Signal<T>> withMdc(String contextKey, Consumer<T> logAction) {
        return signal -> {
            if (!signal.isOnNext()) {
                return;
            }
            String value = signal.getContextView().getOrDefault(contextKey, "unknown");
            // Closing removes the key again, so it can't leak into the thread's next task.
            try (var _ = MDC.putCloseable(contextKey, value)) {
                logAction.accept(signal.get());
            }
        };
    }

    /**
     * Adds correlationId to the Reactor Context so it is available to all upstream
     * operators that call withMdc().  Call this at the outermost layer (e.g., a WebFilter
     * that reads X-Correlation-Id from the request header).
     */
    public static <T> Function<Mono<T>, Mono<T>> withCorrelationId(String correlationId) {
        return mono -> mono.contextWrite(ctx -> ctx.put("correlationId", correlationId));
    }
}
