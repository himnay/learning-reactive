# <span style="color:hsl(48,80%,50%)">spring-reactive-service-review</span>

This service stores movie reviews in MongoDB. It does much the same as `spring-reactive-service-info`, but it is written in the other WebFlux style: routes and handlers in plain Java instead of an annotated controller. Read the two side by side to see one kind of problem solved in two ways.

```
Port:    8081
MongoDB: localhost:27017 (database: learning_reactive)
```

The basics of reactive programming are in the root [`README.md`](../README.md).

---

<a id="table-of-contents"></a>
## <span style="color:hsl(186,80%,58%)"><a name="h-00-table-of-contents"><img src="images/icons/heading/README/00-table-of-contents.svg" height="36" align="middle" alt="Table of Contents"></a></span>

1. [Functional Routing: Router + Handler](#1-functional-routing-router--handler)
2. [Request Flow](#2-request-flow)
3. [Manual Validation Instead of `@Valid`](#3-manual-validation-instead-of-valid)
4. [Global Error Handling: `ErrorWebExceptionHandler`](#4-global-error-handling-errorwebexceptionhandler)
5. [SSE with `Sinks.many().replay().latest()`](#5-sse-with-sinksmanyreplaylatest)
6. [Endpoints](#6-endpoints)
7. [Testing](#7-testing)
8. [Running This Module](#8-running-this-module)

---

<a id="1-functional-routing-router--handler"></a>
## <span style="color:hsl(323,80%,58%)">1. <a name="h-01-functional-routing-router-handler"><img src="images/icons/heading/README/01-functional-routing-router-handler.svg" height="36" align="middle" alt="Functional Routing: Router + Handler"></a></span>

In the annotated style, Spring searches your classes for [`@GetMapping`][GetMapping] and builds the route table from them. In the functional style you write the table yourself. It is a bean of type [`RouterFunction`][RouterFunction]:

```java
@Bean
public RouterFunction<ServerResponse> reviewRouterFunction() {
    return route()
            .nest(path("/v1/reviews"), builder -> builder
                    .POST("", reviewHandler::addReview)
                    .GET("", reviewHandler::getReviews)
                    // routes are tried in this order, so /stream must come before /{reviewId}
                    .GET("/stream", reviewHandler::getReviewsStream)
                    .GET("/{reviewId}", reviewHandler::getReviews)
                    .PUT("/{reviewId}", reviewHandler::upsertReview)
                    .DELETE("/{reviewId}", reviewHandler::deleteReview))
            .GET("/v1/helloworld", req -> ServerResponse.ok().bodyValue("helloworld"))
            .build();
}
```

`nest` puts a common path in front of a group of routes. The table is read **from top to bottom**, and the first match wins. If `/{reviewId}` came first, a request for `/stream` would look for a review with the id "stream" and answer 404. Annotated controllers don't have this problem, because Spring compares the patterns and prefers the more specific one.

The work itself is in `ReviewHandler`. Each method takes a [`ServerRequest`][ServerRequest] and returns a [`ServerResponse`][ServerResponse] in a `Mono`:

```java
public Mono<ServerResponse> addReview(ServerRequest request) {
    return readReview(request)
            .doOnNext(reviewValidator::validate)
            .flatMap(reviewRepository::save)
            .doOnNext(this::publish)
            .flatMap(ServerResponse.status(HttpStatus.CREATED)::bodyValue);
}
```

**Which style is better?** The functional one shows all routes in one place and has no hidden rules. The annotated one is what most Spring developers know, and it does more by itself: it reads parameters, validates them and finds the exception handler. The next sections show what that means here.

<a id="2-request-flow"></a>
## <span style="color:hsl(101,80%,58%)">2. <a name="h-02-request-flow"><img src="images/icons/heading/README/02-request-flow.svg" height="36" align="middle" alt="Request Flow"></a></span>

This is what `addReview` does with one request:

<img src="images/diagrams/readme-01-request-flow.jpg" width="1000" alt="Request Flow">

The method only describes these steps. They run when WebFlux subscribes to the returned `Mono`. While MongoDB is saving, no thread waits.

`readReview` covers a case that is easy to miss: a request without a body. `bodyToMono` is then empty, and an empty `Mono` skips every step below it. The client would get `200 OK` although nothing was saved. `switchIfEmpty` turns that into an error:

```java
request.bodyToMono(ReviewDocument.class)
        .switchIfEmpty(Mono.error(new ReviewDataException("A review is required in the request body")));
```

<a id="3-manual-validation-instead-of-valid"></a>
## <span style="color:hsl(238,80%,58%)">3. <a name="h-03-manual-validation-instead-of-valid"><img src="images/icons/heading/README/03-manual-validation-instead-of-valid.svg" height="36" align="middle" alt="Manual Validation Instead of @Valid"></a></span>

In a controller, [`@Valid`][Valid] on a parameter is enough. A handler has no such parameter, so it has to start the check itself. The rules are the same annotations as elsewhere, here on `ReviewDocument`:

```java
@NotNull(message = "Review.movieInfoId cannot be null") Long movieInfoId,
@Min(value = 0L, message = "rating.negative : please pass a non-negative value") Double rating
```

`ReviewValidator` passes the review to Jakarta's [`Validator`][Validator]. If rules are broken, it throws a `ReviewDataException` with all messages. Throwing is allowed inside an operator: Reactor turns it into an error signal, and the steps below are skipped.

A PUT is validated as well, after the new comment and rating have been merged into the stored review.

<a id="4-global-error-handling-errorwebexceptionhandler"></a>
## <span style="color:hsl(16,80%,58%)">4. <a name="h-04-global-error-handling-errorwebexceptionhandler"><img src="images/icons/heading/README/04-global-error-handling-errorwebexceptionhandler.svg" height="36" align="middle" alt="Global Error Handling: ErrorWebExceptionHandler"></a></span>

[`@RestControllerAdvice`][RestControllerAdvice] handles exceptions from annotated controllers, and there are none here. This service implements the interface below it, [`ErrorWebExceptionHandler`][ErrorWebExceptionHandler], which sees every error that nobody else has handled:

```java
public Mono<Void> handle(ServerWebExchange exchange, Throwable ex) {
    return switch (ex) {
        case ReviewDataException e -> respond(exchange, HttpStatus.BAD_REQUEST, e.getMessage());
        case ReviewNotFoundException e -> respond(exchange, HttpStatus.NOT_FOUND, e.getMessage());
        default -> {
            // the details belong in the log, not in the client's response
            log.error("Unexpected error", ex);
            yield respond(exchange, HttpStatus.INTERNAL_SERVER_ERROR, "Internal server error");
        }
    };
}
```

At this level there is no JSON conversion, so `respond` writes the text into the response as bytes.

<img src="images/tables/README/global-error-handling-errorwebexceptionhandler.webp" width="700" alt="Table: Global Error Handling: ErrorWebExceptionHandler (ReviewDataException: missing body, broken rule, or a movieInfoId that is not a number, ReviewNotFoundException: no such review, or no reviews for this movie, …)">

<details><summary>Table as text (to search, copy and use the links)</summary>

<!-- title: Global Error Handling: ErrorWebExceptionHandler -->
| Error | Status |
|---|---|
| `ReviewDataException`: missing body, broken rule, or a `movieInfoId` that is not a number | `400` |
| `ReviewNotFoundException`: no such review, or no reviews for this movie | `404` |
| errors with a status of their own, such as malformed JSON or an unknown path; Spring answers them earlier | `400`, `404`, … |
| anything else | `500` without details |

</details>

<a id="5-sse-with-sinksmanyreplaylatest"></a>
## <span style="color:hsl(153,80%,58%)">5. <a name="h-05-sse-with-sinks-many-replay-latest"><img src="images/icons/heading/README/05-sse-with-sinks-many-replay-latest.svg" height="36" align="middle" alt="SSE with Sinks.many().replay().latest()"></a></span>

`GET /v1/reviews/stream` stays open and sends each new review as one line of JSON (NDJSON). It starts with the latest review, if there is one:

```java
private final Sinks.Many<ReviewDocument> reviewInfoSinks = Sinks.many().replay().latest();

public Mono<ServerResponse> getReviewsStream(ServerRequest request) {
    return ServerResponse.ok()
            .contentType(MediaType.APPLICATION_NDJSON)
            .body(reviewInfoSinks.asFlux(), ReviewDocument.class);
}
```

The info service replays its whole history instead. That is more complete, but its memory use grows with every event, while `latest()` keeps exactly one. The root README compares all kinds of sinks and explains why `publish` uses `emitNext` with a retry ([§11](../README.md#10-server-sent-events-and-sinks)).

<a id="6-endpoints"></a>
## <span style="color:hsl(291,80%,58%)">6. <a name="h-06-endpoints"><img src="images/icons/heading/README/06-endpoints.svg" height="36" align="middle" alt="Endpoints"></a></span>

<img src="images/tables/README/endpoints.webp" width="700" alt="Table: Endpoints (POST, GET, GET, GET, PUT, DELETE, GET, GET)">

<details><summary>Table as text (to search, copy and use the links)</summary>

<!-- title: Endpoints -->
| Method | Path | Description | Response |
|---|---|---|---|
| POST | `/v1/reviews` | Create a review | `201`, `400` if invalid |
| GET | `/v1/reviews` | All reviews | `200` array |
| GET | `/v1/reviews?movieInfoId=1` | Reviews of one movie | `200` array, `404` if there are none, `400` if not a number |
| GET | `/v1/reviews/{reviewId}` | One review | `200` or `404` |
| PUT | `/v1/reviews/{reviewId}` | Change comment and rating; the movie stays the same | `200`, `400` or `404` |
| DELETE | `/v1/reviews/{reviewId}` | Delete a review | `204` |
| GET | `/v1/reviews/stream` | The latest review, then live ones | `application/x-ndjson` |
| GET | `/v1/helloworld` | Shows a route outside the nest | `200` `helloworld` |

</details>

```json
{ "reviewId": "r1", "movieInfoId": 1, "comment": "Excellent film", "rating": 9.5 }
```

Leave out `reviewId` in a POST and MongoDB creates one.

### <span style="color:hsl(68,80%,50%)">Example</span>

```bash
curl -N http://localhost:8081/v1/reviews/stream      # terminal A: prints nothing until a review exists

curl -i -X POST http://localhost:8081/v1/reviews \
  -H "Content-Type: application/json" \
  -d '{"movieInfoId":1,"comment":"Awesome Movie","rating":9.0}'

curl "http://localhost:8081/v1/reviews?movieInfoId=1"
```

Through the gateway (port 8765) the same requests need a token ([root README §22](../README.md#21-running-the-project)).

<a id="7-testing"></a>
## <span style="color:hsl(206,80%,58%)">7. <a name="h-07-testing"><img src="images/icons/heading/README/07-testing.svg" height="36" align="middle" alt="Testing"></a></span>

<img src="images/tables/README/testing.webp" width="700" alt="Table: Testing (unit/ReviewTest, intg/…/ReviewRepositoryInt, intg/…/ReviewInt)">

<details><summary>Table as text (to search, copy and use the links)</summary>

<!-- title: Testing -->
| Test | What runs | What it checks |
|---|---|---|
| `unit/ReviewTest` | router, handler, validator and error handler; the repository is a mock | routes, status codes, validation, the stream |
| `intg/…/ReviewRepositoryInt` | the repository against MongoDB in Docker | the queries |
| `intg/…/ReviewInt` | the whole service against MongoDB in Docker | everything together |

</details>

`ReviewTest` uses `@WebFluxTest`, which starts the web layer only. That test slice looks for controllers and doesn't know routers and handlers, so the test has to list them:

```java
@WebFluxTest
@ContextConfiguration(classes = {ReviewRouter.class, ReviewHandler.class, ReviewValidator.class, GlobalExceptionHandler.class})
```

<a id="8-running-this-module"></a>
## <span style="color:hsl(343,80%,58%)">8. <a name="h-08-running-this-module"><img src="images/icons/heading/README/08-running-this-module.svg" height="36" align="middle" alt="Running This Module"></a></span>

```bash
# From the root of the repository, with MongoDB started by docker compose
mvn spring-boot:run -pl spring-reactive-service-review
mvn verify -pl spring-reactive-service-review        # tests; needs Docker
```

<!-- Library classes mentioned above, linked to their source at the versions this project builds with. -->

[ErrorWebExceptionHandler]: https://github.com/spring-projects/spring-boot/blob/v4.1.2/module/spring-boot-webflux/src/main/java/org/springframework/boot/webflux/error/ErrorWebExceptionHandler.java
[GetMapping]: https://github.com/spring-projects/spring-framework/blob/v7.0.10/spring-web/src/main/java/org/springframework/web/bind/annotation/GetMapping.java
[RestControllerAdvice]: https://github.com/spring-projects/spring-framework/blob/v7.0.10/spring-web/src/main/java/org/springframework/web/bind/annotation/RestControllerAdvice.java
[RouterFunction]: https://github.com/spring-projects/spring-framework/blob/v7.0.10/spring-webflux/src/main/java/org/springframework/web/reactive/function/server/RouterFunction.java
[ServerRequest]: https://github.com/spring-projects/spring-framework/blob/v7.0.10/spring-webflux/src/main/java/org/springframework/web/reactive/function/server/ServerRequest.java
[ServerResponse]: https://github.com/spring-projects/spring-framework/blob/v7.0.10/spring-webflux/src/main/java/org/springframework/web/reactive/function/server/ServerResponse.java
[Valid]: https://github.com/jakartaee/validation/blob/3.1.1/src/main/java/jakarta/validation/Valid.java
[Validator]: https://github.com/jakartaee/validation/blob/3.1.1/src/main/java/jakarta/validation/Validator.java
