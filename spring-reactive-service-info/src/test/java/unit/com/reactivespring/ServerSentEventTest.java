package com.reactivespring;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import reactor.core.publisher.Sinks;
import reactor.test.StepVerifier;

import java.util.ArrayList;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

/** Which events does a late subscriber see? The answer depends on the kind of sink. */
class ServerSentEventTest {

    private final List<Integer> subscriber1 = new ArrayList<>();
    private final List<Integer> subscriber2 = new ArrayList<>();

    @Test
    @DisplayName("replay(): every subscriber gets everything, however late it arrives")
    void serverSentEventsUsingSink() {
        Sinks.Many<Integer> replaySink = Sinks.many().replay().all();
        replaySink.emitNext(1, Sinks.EmitFailureHandler.FAIL_FAST);
        replaySink.emitNext(2, Sinks.EmitFailureHandler.FAIL_FAST);

        replaySink.asFlux().subscribe(subscriber1::add);
        replaySink.asFlux().subscribe(subscriber2::add);
        replaySink.emitNext(3, Sinks.EmitFailureHandler.FAIL_FAST);

        assertThat(subscriber1).containsExactly(1, 2, 3);
        assertThat(subscriber2).containsExactly(1, 2, 3);
    }

    @Test
    @DisplayName("multicast(): the first subscriber gets the backlog, a later one only what comes after it")
    void serverSentEventsUsingMultiCastSink() {
        Sinks.Many<Integer> multicastSink = Sinks.many().multicast().onBackpressureBuffer();
        multicastSink.emitNext(1, Sinks.EmitFailureHandler.FAIL_FAST);
        multicastSink.emitNext(2, Sinks.EmitFailureHandler.FAIL_FAST);

        multicastSink.asFlux().subscribe(subscriber1::add);
        multicastSink.asFlux().subscribe(subscriber2::add);
        multicastSink.emitNext(3, Sinks.EmitFailureHandler.FAIL_FAST);
        multicastSink.emitNext(4, Sinks.EmitFailureHandler.FAIL_FAST);

        assertThat(subscriber1).containsExactly(1, 2, 3, 4);
        assertThat(subscriber2).containsExactly(3, 4);
    }

    @Test
    @DisplayName("unicast(): one subscriber only; the second one gets an error")
    void serverSentEventsUsingUniCastSink() {
        Sinks.Many<Integer> unicastSink = Sinks.many().unicast().onBackpressureBuffer();
        unicastSink.emitNext(1, Sinks.EmitFailureHandler.FAIL_FAST);
        unicastSink.emitNext(2, Sinks.EmitFailureHandler.FAIL_FAST);

        unicastSink.asFlux().subscribe(subscriber1::add);

        assertThat(subscriber1).containsExactly(1, 2);
        StepVerifier.create(unicastSink.asFlux())
                .verifyError(IllegalStateException.class);
    }
}
