package com.reactivespring.websocket;

import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.core.Ordered;
import org.springframework.web.reactive.HandlerMapping;
import org.springframework.web.reactive.handler.SimpleUrlHandlerMapping;

import java.util.Map;

@Configuration
public class WebSocketConfig {

    /** Defines the web socket handler mapping bean. */
    @Bean
    public HandlerMapping webSocketHandlerMapping(MovieInfoWebSocketHandler handler) {
        // SimpleUrlHandlerMapping wires URL paths to WebSocketHandler beans.
        // It must come before the mapping for @RestController methods, so that WebSocket
        // upgrade requests reach this handler first.
        SimpleUrlHandlerMapping mapping = new SimpleUrlHandlerMapping();
        mapping.setUrlMap(Map.of("/ws/movieInfo", handler));
        mapping.setOrder(Ordered.HIGHEST_PRECEDENCE);
        return mapping;
    }
}
