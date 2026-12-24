package com.reactivespring.client;

import org.springframework.web.reactive.function.client.ClientResponse;
import reactor.core.publisher.Mono;

final class ErrorMessages {

    private ErrorMessages() {
    }

    /**
     * The error text a service sent, or its status when the body is empty. Without the default an
     * empty body would make the whole onStatus handler empty, which tells WebClient "not an error".
     */
    static Mono<String> of(ClientResponse response) {
        return response.bodyToMono(String.class)
                .defaultIfEmpty("HTTP " + response.statusCode().value());
    }
}
