package com.learnreactiveprogramming.service;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import reactor.test.StepVerifier;

import java.io.ByteArrayOutputStream;
import java.io.PrintStream;

import static org.assertj.core.api.Assertions.assertThat;

@DisplayName("ResourceOperators")
class ResourceOperatorsTest {

    private final ResourceOperators ops = new ResourceOperators();

    // The examples report acquire and release on System.out, so capture it to check that they happen.
    private final ByteArrayOutputStream printed = new ByteArrayOutputStream();
    private final PrintStream originalOut = System.out;

    @BeforeEach
    void captureOutput() {
        System.setOut(new PrintStream(printed, true));
    }

    @AfterEach
    void restoreOutput() {
        System.setOut(originalOut);
    }

    @Test
    @DisplayName("doFinally runs the cleanup on completion")
    void doFinally_runsCleanupOnComplete() {
        StepVerifier.create(ops.doFinally())
                .expectNext("a", "b", "c")
                .verifyComplete();

        assertThat(printed.toString()).contains("Stream ended via: onComplete");
    }

    @Test
    @DisplayName("doFinally also runs the cleanup on cancel")
    void doFinally_runsCleanupOnCancel() {
        StepVerifier.create(ops.doFinally())
                .expectNext("a")
                .thenCancel()
                .verify();

        assertThat(printed.toString()).contains("Stream ended via: cancel");
    }

    @Test
    @DisplayName("usingWhen opens a connection per subscription and closes it after the query")
    void usingWhen_opensAndClosesPerSubscription() {
        var query = ops.usingWhen();
        assertThat(printed.toString()).isEmpty();   // assembled, not subscribed: nothing opened yet

        String first = query.block();
        String second = query.block();

        assertThat(first).startsWith("result of: SELECT 1 on conn-");
        assertThat(second).isNotEqualTo(first);     // a different connection
        assertThat(printed.toString().lines().map(line -> line.split(" ")[0]))
                .containsExactly("Opening", "Closing", "Opening", "Closing");
    }

    @Test
    @DisplayName("using releases the resource once the items are consumed")
    void using_acquiresAndReleasesSync() {
        StepVerifier.create(ops.using())
                .expectNext("item-from-resource-handle", "item2-from-resource-handle")
                .verifyComplete();

        assertThat(printed.toString().lines()).containsExactly(
                "Sync resource acquired",
                "Sync resource released: resource-handle");
    }
}
