package com.reactivespring.handler;

import com.reactivespring.entity.ReviewDocument;
import com.reactivespring.exception.ReviewDataException;
import com.reactivespring.exception.ReviewNotFoundException;
import com.reactivespring.repository.ReviewRepository;
import com.reactivespring.validator.ReviewValidator;
import lombok.RequiredArgsConstructor;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.stereotype.Component;
import org.springframework.util.StringUtils;
import org.springframework.web.reactive.function.server.ServerRequest;
import org.springframework.web.reactive.function.server.ServerResponse;
import reactor.core.publisher.Mono;
import reactor.core.publisher.Sinks;

import java.time.Duration;

@Component
@RequiredArgsConstructor
public class ReviewHandler {

    // Sinks.many().replay().latest() — hot publisher replaying only the latest event to new subscribers
    private final Sinks.Many<ReviewDocument> reviewInfoSinks = Sinks.many().replay().latest();

    private final ReviewValidator reviewValidator;
    private final ReviewRepository reviewRepository;

    /** Adds review. */
    public Mono<ServerResponse> addReview(ServerRequest request) {
        return readReview(request)
                .doOnNext(reviewValidator::validate)
                .flatMap(reviewRepository::save)
                .doOnNext(this::publish)
                .flatMap(ServerResponse.status(HttpStatus.CREATED)::bodyValue);
    }

    /** bodyToMono is empty for a request without a body, which would skip the save and still answer 200. */
    private static Mono<ReviewDocument> readReview(ServerRequest request) {
        return request.bodyToMono(ReviewDocument.class)
                .switchIfEmpty(Mono.error(new ReviewDataException("A review is required in the request body")));
    }

    /**
     * Two requests can finish at the same moment on different event-loop threads. A sink accepts only
     * one emission at a time, and tryEmitNext would return FAIL_NON_SERIALIZED and lose the review,
     * so retry for up to a second. The other emission takes microseconds.
     */
    private void publish(ReviewDocument review) {
        reviewInfoSinks.emitNext(review, Sinks.EmitFailureHandler.busyLooping(Duration.ofSeconds(1)));
    }

    public Mono<ServerResponse> getReviews(ServerRequest request) {
        var movieInfoId = request.queryParam("movieInfoId");
        var reviewId = request.pathVariables().get("reviewId");
        if (movieInfoId.isPresent()) {
            long id;
            try {
                id = Long.parseLong(movieInfoId.get());
            } catch (NumberFormatException e) {
                // Reviews store movieInfoId as a number; anything else (e.g. a Mongo ObjectId) is a
                // client error, not a 500 that the movies service would then retry three times.
                return Mono.error(new ReviewDataException("movieInfoId must be a number: " + movieInfoId.get()));
            }
            var reviews = reviewRepository.findByMovieInfoId(id)
                    .switchIfEmpty(Mono.error(new ReviewNotFoundException("Review not found for movie " + movieInfoId.get())));
            return ServerResponse.ok().body(reviews, ReviewDocument.class);
        } else if (StringUtils.hasLength(reviewId)) {
            return reviewRepository.findById(reviewId)
                    .flatMap(ServerResponse.ok()::bodyValue)
                    .switchIfEmpty(Mono.error(new ReviewNotFoundException("Review not found for " + reviewId)));
        }
        return ServerResponse.ok().body(reviewRepository.findAll(), ReviewDocument.class);
    }

    /** Returns the upsert review. */
    public Mono<ServerResponse> upsertReview(ServerRequest request) {
        var reviewId = request.pathVariable("reviewId");
        return reviewRepository.findById(reviewId)
                .switchIfEmpty(Mono.error(new ReviewNotFoundException("Review not found for " + reviewId)))
                .flatMap(existing -> readReview(request)
                        .map(incoming -> new ReviewDocument(
                                existing.reviewId(),
                                existing.movieInfoId(),
                                incoming.comment(),
                                incoming.rating()))
                        .doOnNext(reviewValidator::validate)
                        .flatMap(reviewRepository::save)
                        .flatMap(ServerResponse.ok()::bodyValue))
                .log();
    }

    /** Deletes review. */
    public Mono<ServerResponse> deleteReview(ServerRequest request) {
        return reviewRepository.deleteById(request.pathVariable("reviewId"))
                .then(ServerResponse.noContent().build());
    }

    public Mono<ServerResponse> getReviewsStream(ServerRequest request) {
        return ServerResponse.ok()
                .contentType(MediaType.APPLICATION_NDJSON)
                .body(reviewInfoSinks.asFlux(), ReviewDocument.class)
                .log();
    }
}
