package com.reactivespring.client;

import com.reactivespring.entity.MovieInfo;
import com.reactivespring.exception.MoviesInfoClientException;
import com.reactivespring.exception.MoviesInfoServerException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.http.HttpStatus;
import org.springframework.http.HttpStatusCode;
import org.springframework.stereotype.Component;
import org.springframework.web.reactive.function.client.ClientResponse;
import org.springframework.web.reactive.function.client.WebClient;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import reactor.netty.http.client.HttpClientRequest;
import reactor.util.retry.Retry;

import java.time.Duration;

@Component
public class MovieInfoRestClient {

    private static final Logger log = LoggerFactory.getLogger(MovieInfoRestClient.class);

    private final WebClient webClient;
    private final String movieInfoUrl;

    public MovieInfoRestClient(WebClient webClient,
                               @Value("${movies.url.movieInfo}") String movieInfoUrl) {
        this.webClient = webClient;
        this.movieInfoUrl = movieInfoUrl;
    }

    /** Returns the retrieve movie info. */
    public Mono<MovieInfo> retrieveMovieInfo(String movieId) {
        return webClient
                .get()
                .uri(movieInfoUrl + "/{movieInfoId}", movieId)
                .retrieve()
                .onStatus(HttpStatusCode::is4xxClientError, response -> {
                    log.warn("4xx from MovieInfoService [movieId={}]: {}", movieId, response.statusCode());
                    if (response.statusCode().equals(HttpStatus.NOT_FOUND)) {
                        return Mono.just(new MoviesInfoClientException(
                                "No movie info found for id: " + movieId, HttpStatus.NOT_FOUND.value()));
                    }
                    return clientError(response);
                })
                .onStatus(HttpStatusCode::is5xxServerError, MovieInfoRestClient::serverError)
                .bodyToMono(MovieInfo.class)
                // Retry up to 3 times on server errors with exponential backoff
                .retryWhen(Retry.backoff(3, Duration.ofSeconds(1))
                        .filter(ex -> ex instanceof MoviesInfoServerException)
                        .onRetryExhaustedThrow((spec, signal) ->
                                signal.failure()))
                .log();
    }

    /** Returns the retrieve movie info stream. */
    public Flux<MovieInfo> retrieveMovieInfoStream() {
        return webClient
                .get()
                .uri(movieInfoUrl + "/stream")
                // The shared WebClient's 5s responseTimeout is Reactor Netty's maximum gap between
                // reads. An SSE stream is silent until its next event, so lift it for this request
                // (0 disables the read-timeout handler) or the stream dies after 5 idle seconds.
                .httpRequest(request -> request.<HttpClientRequest>getNativeRequest()
                        .responseTimeout(Duration.ZERO))
                .retrieve()
                .onStatus(HttpStatusCode::is4xxClientError, MovieInfoRestClient::clientError)
                .onStatus(HttpStatusCode::is5xxServerError, MovieInfoRestClient::serverError)
                .bodyToFlux(MovieInfo.class)
                // When the server ends the stream, connect again after a second. A plain repeat() would
                // reconnect at once, and in a tight loop if every new stream ended immediately.
                .repeatWhen(completions -> completions.delayElements(Duration.ofSeconds(1)))
                .log();
    }

    private static Mono<MoviesInfoClientException> clientError(ClientResponse response) {
        return ErrorMessages.of(response)
                .map(msg -> new MoviesInfoClientException(msg, response.statusCode().value()));
    }

    private static Mono<MoviesInfoServerException> serverError(ClientResponse response) {
        return ErrorMessages.of(response)
                .map(msg -> new MoviesInfoServerException("Server error in MovieInfoService: " + msg));
    }
}
