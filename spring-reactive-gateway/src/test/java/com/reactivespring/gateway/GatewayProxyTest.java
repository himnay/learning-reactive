package com.reactivespring.gateway;

import com.reactivespring.gateway.filter.TokenUtil;
import io.github.resilience4j.bulkhead.BulkheadRegistry;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.cloud.gateway.filter.ratelimit.RateLimiter;
import org.springframework.cloud.gateway.filter.ratelimit.RedisRateLimiter;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpStatus;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.test.context.bean.override.mockito.MockitoBean;
import org.springframework.test.web.reactive.server.WebTestClient;
import reactor.core.publisher.Mono;
import reactor.netty.DisposableServer;
import reactor.netty.http.server.HttpServer;

import java.time.Duration;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.when;

/** Sends real requests through the gateway to one stub backend that plays all three services. */
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
@DisplayName("Gateway in front of a stub backend")
class GatewayProxyTest {

    private static final AtomicInteger failingCalls = new AtomicInteger();

    private static final DisposableServer backend = HttpServer.create()
            .port(0)
            .route(routes -> routes
                    .get("/v1/movieInfos", (request, response) -> response.sendString(Mono.just("[]")))
                    .get("/v1/reviews", (request, response) -> response.sendString(Mono.just("[]")))
                    .get("/v1/movieInfo/failing", (request, response) -> {
                        failingCalls.incrementAndGet();
                        return response.status(500).sendString(Mono.just("backend error"));
                    })
                    .get("/v1/movieInfo/hanging", (request, response) -> response.sendString(Mono.never()))
                    // like WebFlux, which sends the response headers together with the first event
                    .get("/v1/movieInfo/stream", (request, response) -> Mono.delay(Duration.ofSeconds(6))
                            .then(Mono.defer(() -> response.sendString(Mono.just("data:first\n\n")).then())))
                    .get("/v1/movies/slow", (request, response) -> Mono.delay(Duration.ofSeconds(6))
                            .then(Mono.defer(() -> response.sendString(Mono.just("{}")).then()))))
            .bindNow();

    /** The real one needs Redis. */
    @MockitoBean
    private RedisRateLimiter rateLimiter;

    @Autowired
    private BulkheadRegistry bulkheads;

    @LocalServerPort
    private int port;

    @Value("${security.jwt.secret}")
    private String jwtSecret;

    private WebTestClient client;

    @DynamicPropertySource
    static void backendUrls(DynamicPropertyRegistry registry) {
        for (String service : new String[]{"info", "review", "movies"}) {
            registry.add("services." + service + "-url", () -> "http://localhost:" + backend.port());
        }
    }

    @AfterAll
    static void stopBackend() {
        backend.disposeNow();
    }

    @BeforeEach
    void setUp() {
        rateLimiterAllows(true);
        client = WebTestClient.bindToServer()
                .baseUrl("http://localhost:" + port)
                .responseTimeout(Duration.ofSeconds(20))
                .defaultHeader(HttpHeaders.AUTHORIZATION, "Bearer " + TokenUtil.generateToken("alice", jwtSecret, 60_000))
                .build();
    }

    private void rateLimiterAllows(boolean allowed) {
        when(rateLimiter.isAllowed(anyString(), anyString()))
                .thenReturn(Mono.just(new RateLimiter.Response(allowed, Map.of())));
    }

    @Test
    @DisplayName("The rate limiter and the security headers cover every route, not only the YAML ones")
    void everyRouteHasTheDefaultFilters() {
        client.get().uri("/v1/movieInfos").exchange()
                .expectStatus().isOk()
                .expectHeader().valueEquals("X-Powered-By", "Spring-Cloud-Gateway")
                .expectHeader().exists("X-Frame-Options");

        rateLimiterAllows(false);
        for (String path : new String[]{"/v1/movieInfos", "/v1/movieInfo/42", "/v1/reviews", "/v1/movies/42",
                "/v1/movieInfo/stream", "/v1/reviews/stream", "/v1/movies/stream"}) {
            client.get().uri(path).exchange()
                    .expectStatus().isEqualTo(HttpStatus.TOO_MANY_REQUESTS);
        }
    }

    @Test
    @DisplayName("A 500 from the backend is retried 3 times and then passed on; it is not a circuit-breaker failure")
    void serverErrorsAreRetriedThenPassedOn() {
        client.get().uri("/v1/movieInfo/failing").exchange()
                .expectStatus().isEqualTo(500)
                .expectBody(String.class).isEqualTo("backend error");

        assertThat(failingCalls).hasValue(4);
    }

    @Test
    @DisplayName("A backend that never answers ends in the 503 fallback after 5 seconds")
    void hangingBackendFallsBack() {
        client.get().uri("/v1/movieInfo/hanging").exchange()
                .expectStatus().isEqualTo(HttpStatus.SERVICE_UNAVAILABLE)
                .expectBody(String.class).value(body -> assertThat(body).contains("temporarily unavailable"));
    }

    @Test
    @DisplayName("The bulkhead limit from application.yml is the one the circuit breaker filter uses")
    void bulkheadLimitIsApplied() {
        client.get().uri("/v1/movieInfos").exchange().expectStatus().isOk();

        assertThat(bulkheads.bulkhead("movieInfoCB").getBulkheadConfig().getMaxConcurrentCalls()).isEqualTo(10);
    }

    @Test
    @DisplayName("An SSE stream may stay silent longer than the 5s response timeout before its first event")
    void silentStreamIsNotCutOff() {
        client.get().uri("/v1/movieInfo/stream").exchange()
                .expectStatus().isOk()
                .expectBody(String.class).value(body -> assertThat(body).contains("first"));
    }

    @Test
    @DisplayName("The movies route waits up to 10 seconds, because that service retries its own calls")
    void moviesRouteHasALongerTimeout() {
        client.get().uri("/v1/movies/slow").exchange().expectStatus().isOk();
    }
}
