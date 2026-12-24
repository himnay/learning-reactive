import com.reactivespring.entity.ReviewDocument;
import com.reactivespring.handler.GlobalExceptionHandler;
import com.reactivespring.handler.ReviewHandler;
import com.reactivespring.repository.ReviewRepository;
import com.reactivespring.router.ReviewRouter;
import com.reactivespring.validator.ReviewValidator;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.webtestclient.autoconfigure.AutoConfigureWebTestClient;
import org.springframework.boot.webflux.test.autoconfigure.WebFluxTest;
import org.springframework.http.MediaType;
import org.springframework.test.context.bean.override.mockito.MockitoBean;
import org.springframework.test.context.ContextConfiguration;
import org.springframework.test.web.reactive.server.WebTestClient;
import org.springframework.web.util.UriComponentsBuilder;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import reactor.core.scheduler.Schedulers;
import reactor.test.StepVerifier;

import java.time.Duration;
import java.util.List;
import java.util.UUID;
import java.util.stream.Collectors;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

@WebFluxTest
@AutoConfigureWebTestClient
@ContextConfiguration(classes = {ReviewRouter.class, ReviewHandler.class, ReviewValidator.class, GlobalExceptionHandler.class})
class ReviewTest {

    @MockitoBean
    private ReviewRepository reviewRepository;

    @Autowired
    private WebTestClient webTestClient;

    @Test
    @DisplayName("POST review")
    void createReviewsTest() {
        var reviewId = UUID.randomUUID().toString();
        var reviewInfo = new ReviewDocument(reviewId, 1L, "awesome movie", 9.0);

        when(reviewRepository.save(reviewInfo)).thenReturn(Mono.just(reviewInfo));

        webTestClient.post()
                .uri("/v1/reviews")
                .bodyValue(reviewInfo)
                .exchange()
                .expectStatus().isCreated()
                .expectBody(ReviewDocument.class)
                .consumeWith(result -> {
                    var response = result.getResponseBody();
                    assertThat(response).isNotNull();
                    assertThat(response.reviewId()).isEqualTo(reviewId);
                });
    }

    @Test
    @DisplayName("POST review with validation errors")
    void createReviewsWitWrongReviewDocumentTest() {
        var reviewId = UUID.randomUUID().toString();
        var reviewInfo = new ReviewDocument(reviewId, null, "awesome movie", -9.0);

        webTestClient.post()
                .uri("/v1/reviews")
                .bodyValue(reviewInfo)
                .exchange()
                .expectStatus().isBadRequest()
                .expectBody(String.class)
                .isEqualTo("Review.movieInfoId cannot be null,rating.negative : please pass a non-negative value");
    }

    @Test
    @DisplayName("GET all reviews")
    void getAllReviewsTest() {
        var reviewInfos = List.of(
                new ReviewDocument(null, 1L, "awesome movie", 9.0),
                new ReviewDocument(null, 2L, "awesome movie", 9.0),
                new ReviewDocument("abc", 3L, "awesome movie", 8.0)
        );

        when(reviewRepository.findAll()).thenReturn(Flux.fromIterable(reviewInfos));

        webTestClient.get()
                .uri("/v1/reviews")
                .exchange()
                .expectStatus().isOk()
                .expectBodyList(ReviewDocument.class)
                .hasSize(3)
                .consumeWith(result -> assertThat(result.getResponseBody()).hasSize(3));
    }

    @Test
    @DisplayName("GET review by id")
    void getReviewsByIDTest() {
        var review = new ReviewDocument("abc", 3L, "awesome movie", 8.0);

        when(reviewRepository.findById("abc")).thenReturn(Mono.just(review));

        webTestClient.get()
                .uri("/v1/reviews/{reviewId}", "abc")
                .exchange()
                .expectStatus().isOk()
                .expectBodyList(ReviewDocument.class)
                .hasSize(1)
                .consumeWith(result -> {
                    var reviews = result.getResponseBody();
                    assertThat(reviews.get(0).reviewId()).isEqualTo("abc");
                });
    }

    @Test
    @DisplayName("GET reviews by movieInfoId")
    void getAllReviewsByMovieInfoIDTest() {
        var review = new ReviewDocument("abc", 3L, "awesome movie", 8.0);

        var uri = UriComponentsBuilder.fromUriString("/v1/reviews")
                .queryParam("movieInfoId", 3L)
                .buildAndExpand().toUri();

        when(reviewRepository.findByMovieInfoId(3L)).thenReturn(Flux.just(review));

        webTestClient.get()
                .uri(uri)
                .exchange()
                .expectStatus().is2xxSuccessful()
                .expectBodyList(ReviewDocument.class)
                .hasSize(1)
                .consumeWith(result -> {
                    var reviews = result.getResponseBody();
                    assertThat(reviews.get(0).comment()).isEqualTo("awesome movie");
                    assertThat(reviews.get(0).rating()).isEqualTo(8.0);
                });
    }

    @Test
    @DisplayName("PUT review - update existing")
    void upsertReviewTest() {
        var reviewId = UUID.randomUUID().toString();
        var reviewInfo = new ReviewDocument(reviewId, 1L, "awesome movie", 9.0);

        when(reviewRepository.findById(reviewId)).thenReturn(Mono.just(reviewInfo));
        when(reviewRepository.save(reviewInfo)).thenReturn(Mono.just(reviewInfo));

        webTestClient.put()
                .uri("/v1/reviews/{reviewId}", reviewId)
                .bodyValue(reviewInfo)
                .exchange()
                .expectStatus().is2xxSuccessful()
                .expectBody(ReviewDocument.class)
                .consumeWith(result -> {
                    var response = result.getResponseBody();
                    assertThat(response).isNotNull();
                    assertThat(response.reviewId()).isEqualTo(reviewId);
                    assertThat(response.comment()).isEqualTo("awesome movie");
                });
    }

    @Test
    @DisplayName("PUT review - not found")
    void upsertReviewNotFoundTest() {
        var reviewId = UUID.randomUUID().toString();
        var reviewInfo = new ReviewDocument(reviewId, 1L, "awesome movie", 9.0);

        when(reviewRepository.findById(reviewId)).thenReturn(Mono.empty());

        webTestClient.put()
                .uri("/v1/reviews/{reviewId}", reviewId)
                .bodyValue(reviewInfo)
                .exchange()
                .expectStatus().isNotFound();
    }

    @Test
    @DisplayName("DELETE review")
    void deleteReviewTest() {
        var reviewId = UUID.randomUUID().toString();

        when(reviewRepository.deleteById(reviewId)).thenReturn(Mono.empty());

        webTestClient.delete()
                .uri("/v1/reviews/{reviewId}", reviewId)
                .exchange()
                .expectStatus().isNoContent()
                .expectBody(Void.class);
    }

    @Test
    @DisplayName("GET /v1/reviews/stream reaches the stream handler, not GET /v1/reviews/{reviewId}")
    void streamDeliversTheLatestReview() {
        var review = new ReviewDocument("abc", 3L, "awesome movie", 8.0);
        when(reviewRepository.save(review)).thenReturn(Mono.just(review));
        when(reviewRepository.findById("stream")).thenReturn(Mono.empty());

        webTestClient.post().uri("/v1/reviews").bodyValue(review).exchange().expectStatus().isCreated();

        webTestClient.get()
                .uri("/v1/reviews/stream")
                .exchange()
                .expectStatus().isOk()
                .expectHeader().contentTypeCompatibleWith(MediaType.APPLICATION_NDJSON)
                .returnResult(ReviewDocument.class)
                .getResponseBody()
                .as(StepVerifier::create)
                .expectNext(review)
                .thenCancel()
                .verify(Duration.ofSeconds(5));
    }

    @Test
    @DisplayName("Reviews posted at the same moment all reach the stream")
    void concurrentPostsAllReachTheStream() {
        when(reviewRepository.save(any())).thenAnswer(call -> Mono.just(call.getArgument(0)));
        int posts = 200;

        // the response starts with the first event, so there has to be one before exchange() can return
        webTestClient.post().uri("/v1/reviews").bodyValue(new ReviewDocument("first", 1L, "awesome movie", 9.0))
                .exchange().expectStatus().isCreated();
        var received = webTestClient.get().uri("/v1/reviews/stream").exchange()
                .returnResult(ReviewDocument.class).getResponseBody()
                .map(ReviewDocument::reviewId)
                .filter(id -> id.startsWith("concurrent-"))
                .take(posts)
                .collect(Collectors.toSet())
                .toFuture();

        Flux.range(0, posts)
                .flatMap(i -> Mono.fromRunnable(() -> webTestClient.post().uri("/v1/reviews")
                                .bodyValue(new ReviewDocument("concurrent-" + i, 1L, "awesome movie", 9.0))
                                .exchange().expectStatus().isCreated())
                        .subscribeOn(Schedulers.boundedElastic()), 32)
                .blockLast(Duration.ofSeconds(30));

        assertThat(received).succeedsWithin(Duration.ofSeconds(5))
                .satisfies(ids -> assertThat(ids).hasSize(posts));
    }

    @Test
    @DisplayName("Malformed JSON is a 400 and an unknown path a 404")
    void frameworkErrorsKeepTheirStatus() {
        webTestClient.post().uri("/v1/reviews")
                .contentType(MediaType.APPLICATION_JSON).bodyValue("{ not json")
                .exchange().expectStatus().isBadRequest();

        webTestClient.get().uri("/v1/nowhere")
                .exchange().expectStatus().isNotFound();
    }

    @Test
    @DisplayName("An unexpected failure is a 500 that doesn't reveal its message, even when it has none")
    void unexpectedFailureIsAGeneric500() {
        when(reviewRepository.findAll()).thenReturn(
                Flux.error(new IllegalStateException("db host 10.0.0.7 refused")), Flux.error(new RuntimeException()));

        for (int i = 0; i < 2; i++) {
            webTestClient.get().uri("/v1/reviews")
                    .exchange()
                    .expectStatus().is5xxServerError()
                    .expectBody(String.class).isEqualTo("Internal server error");
        }
    }

    @Test
    @DisplayName("POST and PUT without a body are a 400")
    void missingBodyIsABadRequest() {
        when(reviewRepository.findById("abc")).thenReturn(Mono.just(new ReviewDocument("abc", 3L, "awesome movie", 8.0)));

        webTestClient.post().uri("/v1/reviews").contentType(MediaType.APPLICATION_JSON)
                .exchange().expectStatus().isBadRequest();
        webTestClient.put().uri("/v1/reviews/abc").contentType(MediaType.APPLICATION_JSON)
                .exchange().expectStatus().isBadRequest();
    }

    @Test
    @DisplayName("PUT with an invalid rating is a 400 and saves nothing")
    void updateValidatesTheBody() {
        when(reviewRepository.findById("abc")).thenReturn(Mono.just(new ReviewDocument("abc", 3L, "awesome movie", 8.0)));

        webTestClient.put().uri("/v1/reviews/abc")
                .bodyValue(new ReviewDocument(null, null, "worse", -1.0))
                .exchange().expectStatus().isBadRequest();

        verify(reviewRepository, never()).save(any());
    }

    @Test
    @DisplayName("GET /v1/reviews?movieInfoId=<not a number> is a 400, not a 500")
    void getReviewsWithNonNumericMovieInfoId() {
        webTestClient.get()
                .uri("/v1/reviews?movieInfoId=65f1c0ffee")
                .exchange()
                .expectStatus().isBadRequest()
                .expectBody(String.class)
                .value(body -> assertThat(body).contains("movieInfoId must be a number"));
    }
}
