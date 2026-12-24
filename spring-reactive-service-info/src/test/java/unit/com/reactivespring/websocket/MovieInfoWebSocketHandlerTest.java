package com.reactivespring.websocket;

import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.reactivestreams.Subscription;
import org.springframework.context.annotation.AnnotationConfigApplicationContext;
import org.springframework.core.io.buffer.DefaultDataBufferFactory;
import org.springframework.http.server.reactive.ReactorHttpHandlerAdapter;
import org.springframework.web.reactive.config.EnableWebFlux;
import org.springframework.web.reactive.socket.WebSocketMessage;
import org.springframework.web.reactive.socket.WebSocketSession;
import org.springframework.web.reactive.socket.client.ReactorNettyWebSocketClient;
import org.springframework.web.server.adapter.WebHttpHandlerBuilder;
import reactor.core.publisher.BaseSubscriber;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import reactor.core.publisher.Sinks;
import reactor.netty.DisposableServer;
import reactor.netty.http.server.HttpServer;

import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

/** Talks to the handler over a real WebSocket; needs no Spring Boot and no database. */
class MovieInfoWebSocketHandlerTest {

    @EnableWebFlux
    static class WebConfig {
    }

    private static AnnotationConfigApplicationContext context;
    private static DisposableServer server;

    @BeforeAll
    static void startServer() {
        context = new AnnotationConfigApplicationContext(
                WebConfig.class, WebSocketConfig.class, MovieInfoWebSocketHandler.class);
        server = HttpServer.create()
                .port(0)
                .handle(new ReactorHttpHandlerAdapter(WebHttpHandlerBuilder.applicationContext(context).build()))
                .bindNow();
    }

    @AfterAll
    static void stopServer() {
        server.disposeNow();
        context.close();
    }

    @Test
    @DisplayName("The broadcast still works for a client that connects after everybody else has left")
    void broadcastSurvivesTheLastClientLeaving() {
        assertThat(sendAndAwaitEcho("first")).isEqualTo("first");
        assertThat(sendAndAwaitEcho("second")).isEqualTo("second");
    }

    @Test
    @DisplayName("A client that stops reading doesn't hold up the others")
    void slowClientDoesNotBlockTheOthers() {
        MovieInfoWebSocketHandler handler = new MovieInfoWebSocketHandler();
        List<String> received = new ArrayList<>();
        Sinks.Many<WebSocketMessage> fastClient = Sinks.many().unicast().onBackpressureBuffer();

        handler.handle(session(Flux.never(), 1, new ArrayList<>())).subscribe();   // reads one message, then no more
        handler.handle(session(fastClient.asFlux(), Long.MAX_VALUE, received)).subscribe();
        for (int i = 0; i < 1_000; i++) {
            fastClient.tryEmitNext(text("message " + i)).orThrow();
        }

        assertThat(received).hasSize(1_000);
    }

    /** A session whose client sends the given messages and asks for a limited number of answers. */
    private static WebSocketSession session(Flux<WebSocketMessage> fromClient, long demand, List<String> received) {
        WebSocketSession session = mock(WebSocketSession.class);
        when(session.receive()).thenReturn(fromClient);
        when(session.textMessage(anyString())).thenAnswer(call -> text(call.getArgument(0)));
        when(session.send(any())).thenAnswer(call -> {
            Flux.<WebSocketMessage>from(call.getArgument(0)).subscribe(new BaseSubscriber<>() {
                @Override
                protected void hookOnSubscribe(Subscription subscription) {
                    subscription.request(demand);
                }

                @Override
                protected void hookOnNext(WebSocketMessage message) {
                    received.add(message.getPayloadAsText());
                }
            });
            return Mono.never();
        });
        return session;
    }

    private static WebSocketMessage text(String text) {
        return new WebSocketMessage(WebSocketMessage.Type.TEXT,
                DefaultDataBufferFactory.sharedInstance.wrap(text.getBytes(StandardCharsets.UTF_8)));
    }

    /** Connects, sends one message, waits for its broadcast and disconnects. */
    private String sendAndAwaitEcho(String message) {
        AtomicReference<String> echo = new AtomicReference<>();
        new ReactorNettyWebSocketClient()
                .execute(URI.create("ws://localhost:" + server.port() + "/ws/movieInfo"), session ->
                        session.send(Mono.just(session.textMessage(message)))
                                .thenMany(session.receive().map(WebSocketMessage::getPayloadAsText).take(1))
                                .doOnNext(echo::set)
                                .then())
                .block(Duration.ofSeconds(5));
        return echo.get();
    }
}
