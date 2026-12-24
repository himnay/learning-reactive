package com.reactivespring.websocket;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;
import org.springframework.web.reactive.socket.WebSocketHandler;
import org.springframework.web.reactive.socket.WebSocketMessage;
import org.springframework.web.reactive.socket.WebSocketSession;
import reactor.core.publisher.BufferOverflowStrategy;
import reactor.core.publisher.Mono;
import reactor.core.publisher.Sinks;
import reactor.util.concurrent.Queues;

@Component
public class MovieInfoWebSocketHandler implements WebSocketHandler {

    private static final Logger log = LoggerFactory.getLogger(MovieInfoWebSocketHandler.class);

    // Multicast sink: each message received from any client is broadcast to all connected clients.
    // autoCancel = false keeps it alive when the last client leaves; with the default (true) it would
    // end for good at that moment, and every later client would be disconnected at once.
    private final Sinks.Many<String> messageSink =
            Sinks.many().multicast().onBackpressureBuffer(Queues.SMALL_BUFFER_SIZE, false);

    @Override
    public Mono<Void> handle(WebSocketSession session) {
        // Receive messages from the client, broadcast each one via the shared sink
        Mono<Void> receive = session.receive()
                .map(WebSocketMessage::getPayloadAsText)
                .doOnNext(this::broadcast)
                .then();

        // Send all broadcast messages (including from other sessions) back to this client
        // The sink waits for its slowest subscriber, so one client that stops reading would hold up all of
        // them. With a buffer of its own, that client only loses its own oldest messages.
        Mono<Void> send = session.send(messageSink.asFlux()
                .onBackpressureBuffer(Queues.SMALL_BUFFER_SIZE, BufferOverflowStrategy.DROP_OLDEST)
                .map(session::textMessage));

        // zip subscribes to both, so they run concurrently. send never ends by itself, because the sink
        // doesn't; when the client leaves, receive completes and zip then cancels send.
        return Mono.zip(receive, send).then();
    }

    // Clients are served by different threads, but a sink accepts one emission at a time and rejects
    // a concurrent one. synchronized makes them take turns.
    private synchronized void broadcast(String message) {
        Sinks.EmitResult result = messageSink.tryEmitNext(message);
        if (result.isFailure()) {
            log.warn("WebSocket message dropped: {}", result);
        }
    }
}
