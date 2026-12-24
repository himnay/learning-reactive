package com.learnreactiveprogramming.model;

import reactor.core.publisher.Mono;

// Fake "connection" resource for demo purposes. open() and close() do their work when subscribed,
// as a real driver does; Mono.just(new FakeConnection(...)) would open one connection up front
// and hand the same one to every subscriber.
public record FakeConnection(String id) {
    public static Mono<FakeConnection> open() {
        return Mono.fromSupplier(() -> {
            System.out.println("Opening connection");
            return new FakeConnection("conn-" + System.nanoTime());
        });
    }

    public Mono<Void> close() {
        return Mono.fromRunnable(() -> System.out.println("Closing connection: " + id));
    }

    public Mono<String> query(String sql) {
        return Mono.just("result of: " + sql + " on " + id);
    }
}
