package com.reactivespring;

import com.github.tomakehurst.wiremock.WireMockServer;
import com.github.tomakehurst.wiremock.client.WireMock;
import com.github.tomakehurst.wiremock.core.WireMockConfiguration;
import com.reactivespring.entity.Movie;
import com.reactivespring.entity.MovieInfo;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.http.MediaType;
import org.springframework.test.context.ActiveProfiles;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.test.web.reactive.server.WebTestClient;
import reactor.test.StepVerifier;

import java.time.Duration;

import static com.github.tomakehurst.wiremock.client.WireMock.*;
import static org.assertj.core.api.Assertions.assertThat;

@ActiveProfiles("test")
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
class MoviesControllerWireMockInt {

    /** One stub server plays both downstream services, on a free port. */
    static WireMockServer wireMockServer = new WireMockServer(WireMockConfiguration.wireMockConfig().dynamicPort());

    @LocalServerPort
    int port;

    WebTestClient webTestClient;

    private static final String MOVIE_INFO_JSON = """
            {"movieInfoId":"1","name":"Batman Begins","year":2005,"cast":["Christian Bale","Michael Cane"],"release_date":"2005-06-15"}
            """;

    private static final String REVIEWS_JSON = """
            [{"reviewId":"1","movieInfoId":1,"comment":"Awesome Movie","rating":9.0},{"reviewId":"2","movieInfoId":1,"comment":"Excellent Movie","rating":8.0}]
            """;

    @BeforeAll
    static void startWireMock() {
        wireMockServer.start();
        WireMock.configureFor("localhost", wireMockServer.port());
    }

    @DynamicPropertySource
    static void downstreamUrls(DynamicPropertyRegistry registry) {
        registry.add("movies.url.movieInfo", () -> wireMockServer.baseUrl() + "/v1/movieInfo");
        registry.add("movies.url.reviews", () -> wireMockServer.baseUrl() + "/v1/reviews");
    }

    @AfterAll
    static void stopWireMock() {
        wireMockServer.stop();
    }

    @BeforeEach
    void setup() {
        webTestClient = WebTestClient.bindToServer()
                .baseUrl("http://localhost:" + port)
                .build();
        WireMock.reset();
    }

    @Test
    @DisplayName("GET /v1/movies/{id} — aggregates movie info and reviews")
    void retrieveMovieById_returnsAggregatedMovie() {
        var movieId = "abc";

        stubFor(get(urlEqualTo("/v1/movieInfo/" + movieId))
                .willReturn(aResponse()
                        .withHeader("Content-Type", MediaType.APPLICATION_JSON_VALUE)
                        .withBody(MOVIE_INFO_JSON)));

        stubFor(get(urlPathEqualTo("/v1/reviews"))
                .willReturn(aResponse()
                        .withHeader("Content-Type", MediaType.APPLICATION_JSON_VALUE)
                        .withBody(REVIEWS_JSON)));

        webTestClient.get()
                .uri("/v1/movies/{id}", movieId)
                .exchange()
                .expectStatus().isOk()
                .expectBody(Movie.class)
                .consumeWith(result -> {
                    var movie = result.getResponseBody();
                    assertThat(movie).isNotNull();
                    assertThat(movie.movieInfo().movieInfoId()).isEqualTo("1");
                    assertThat(movie.movieInfo().name()).isEqualTo("Batman Begins");
                    assertThat(movie.reviewList()).hasSize(2);
                    assertThat(movie.reviewList().get(0).comment()).isEqualTo("Awesome Movie");
                    assertThat(movie.reviewList().get(1).comment()).isEqualTo("Excellent Movie");
                });
    }

    @Test
    @DisplayName("GET /v1/movies/{id} — returns 404 when movie info not found")
    void retrieveMovieById_returns404WhenMovieInfoMissing() {
        var movieId = "unknown";

        stubFor(get(urlEqualTo("/v1/movieInfo/" + movieId))
                .willReturn(aResponse()
                        .withStatus(404)
                        .withHeader("Content-Type", MediaType.APPLICATION_JSON_VALUE)
                        .withBody("Movie info not found")));

        webTestClient.get()
                .uri("/v1/movies/{id}", movieId)
                .exchange()
                .expectStatus().isNotFound();
    }

    @Test
    @DisplayName("GET /v1/movies/{id} — a movie without reviews returns an empty review list, not 500")
    void retrieveMovieById_reviewService404_returnsMovieWithNoReviews() {
        var movieId = "abc";

        stubFor(get(urlEqualTo("/v1/movieInfo/" + movieId))
                .willReturn(aResponse()
                        .withHeader("Content-Type", MediaType.APPLICATION_JSON_VALUE)
                        .withBody(MOVIE_INFO_JSON)));

        // exactly what the real review service answers: 404 with a plain-text body
        stubFor(get(urlPathEqualTo("/v1/reviews"))
                .willReturn(aResponse()
                        .withStatus(404)
                        .withBody("Review not found for movie " + movieId)));

        webTestClient.get()
                .uri("/v1/movies/{id}", movieId)
                .exchange()
                .expectStatus().isOk()
                .expectBody(Movie.class)
                .consumeWith(result -> {
                    var movie = result.getResponseBody();
                    assertThat(movie).isNotNull();
                    assertThat(movie.movieInfo().releaseDate()).hasToString("2005-06-15");
                    assertThat(movie.reviewList()).isEmpty();
                });
    }

    @Test
    @DisplayName("GET /v1/movies/{id} — a 5xx from the info service is retried 3 times, then answered as 500")
    void infoServiceError_isRetriedThenReported() {
        // no body: an onStatus handler that ends empty would let WebClient treat the 500 as success
        stubFor(get(urlEqualTo("/v1/movieInfo/abc")).willReturn(aResponse().withStatus(500)));
        stubFor(get(urlPathEqualTo("/v1/reviews"))
                .willReturn(aResponse()
                        .withHeader("Content-Type", MediaType.APPLICATION_JSON_VALUE)
                        .withBody(REVIEWS_JSON)));

        getMovie("abc").expectStatus().isEqualTo(500);

        WireMock.verify(4, getRequestedFor(urlEqualTo("/v1/movieInfo/abc")));   // 1 call + 3 retries
    }

    @Test
    @DisplayName("GET /v1/movies/{id} — a 5xx from the review service is not an empty review list")
    void reviewServiceError_isReported() {
        stubFor(get(urlEqualTo("/v1/movieInfo/abc"))
                .willReturn(aResponse()
                        .withHeader("Content-Type", MediaType.APPLICATION_JSON_VALUE)
                        .withBody(MOVIE_INFO_JSON)));
        stubFor(get(urlPathEqualTo("/v1/reviews")).willReturn(aResponse().withStatus(503)));

        getMovie("abc").expectStatus().isEqualTo(500);
    }

    @Test
    @DisplayName("GET /v1/movies/{id} — a 4xx without a body keeps its status and is not retried")
    void clientErrorWithoutBody_keepsItsStatus() {
        stubFor(get(urlEqualTo("/v1/movieInfo/abc")).willReturn(aResponse().withStatus(401)));
        stubFor(get(urlPathEqualTo("/v1/reviews")).willReturn(aResponse().withStatus(404)));

        getMovie("abc").expectStatus().isUnauthorized();

        WireMock.verify(1, getRequestedFor(urlEqualTo("/v1/movieInfo/abc")));
    }

    @Test
    @DisplayName("GET /v1/movies/{id} — an id cannot add query parameters to the review call")
    void movieIdIsEncodedInTheReviewCall() {
        stubFor(get(urlPathMatching("/v1/movieInfo/.*")).willReturn(aResponse().withStatus(404)));
        stubFor(get(urlPathEqualTo("/v1/reviews")).willReturn(aResponse().withStatus(404)));

        getMovie("1&all=true");

        WireMock.verify(getRequestedFor(urlPathEqualTo("/v1/reviews"))
                .withQueryParam("movieInfoId", equalTo("1&all=true")));
    }

    private WebTestClient.ResponseSpec getMovie(String movieId) {
        return webTestClient.mutate().responseTimeout(Duration.ofSeconds(30)).build()   // the retries take 7 seconds
                .get().uri("/v1/movies/{id}", movieId).exchange();
    }

    @Test
    @DisplayName("GET /v1/movies/stream reconnects after a pause when the upstream stream ends")
    void movieInfoStreamReconnectsWithAPause() {
        stubFor(get(urlEqualTo("/v1/movieInfo/stream"))
                .willReturn(aResponse()
                        .withHeader("Content-Type", MediaType.TEXT_EVENT_STREAM_VALUE)
                        .withBody("data:{\"movieInfoId\":\"1\",\"name\":\"Batman Begins\",\"year\":2005,\"cast\":[\"Christian Bale\"]}\n\n")));

        long start = System.nanoTime();
        webTestClient.get().uri("/v1/movies/stream").exchange()
                .returnResult(MovieInfo.class).getResponseBody()
                .as(StepVerifier::create)
                .expectNextCount(3)     // one per connection, so there were two pauses of a second
                .thenCancel()
                .verify(Duration.ofSeconds(10));

        assertThat(Duration.ofNanos(System.nanoTime() - start)).isGreaterThanOrEqualTo(Duration.ofSeconds(2));
    }

    @Test
    @DisplayName("GET /v1/movies/stream survives an upstream SSE stream that stays silent longer than the 5s read timeout")
    void movieInfoStreamSurvivesIdleUpstream() {
        // An SSE stream sends nothing until the next event; model a 6s wait for the first one.
        stubFor(get(urlEqualTo("/v1/movieInfo/stream"))
                .willReturn(aResponse()
                        .withHeader("Content-Type", MediaType.TEXT_EVENT_STREAM_VALUE)
                        .withBody("data:{\"movieInfoId\":\"1\",\"name\":\"Batman Begins\",\"year\":2005,\"cast\":[\"Christian Bale\"]}\n\n")
                        .withFixedDelay(6_000)));

        webTestClient.mutate().responseTimeout(Duration.ofSeconds(30)).build()
                .get()
                .uri("/v1/movies/stream")
                .accept(MediaType.APPLICATION_NDJSON)
                .exchange()
                .expectStatus().isOk()
                .returnResult(MovieInfo.class)
                .getResponseBody()
                .take(1)
                .as(StepVerifier::create)
                .assertNext(movieInfo -> assertThat(movieInfo.name()).isEqualTo("Batman Begins"))
                .verifyComplete();
    }
}
