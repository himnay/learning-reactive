# <span style="color:hsl(48,80%,50%)">spring-reactive-service-review</span>

A reactive CRUD service for movie reviews, backed by MongoDB. Architecturally, this is the **deliberate counterpart** to `spring-reactive-service-info`: both are WebFlux + reactive MongoDB services doing similar CRUD + SSE work, but this module is written entirely in Spring WebFlux's **functional** style ([`RouterFunction`][RouterFunction] + `Handler`) instead of the annotation-based [`@RestController`][RestController] style used by the info service. Read both modules side by side to see the same problem solved two different ways.

```
Port:    8081
MongoDB: localhost:27017 (database: local)
```

This document assumes you've read the root [`README.md`](../README.md) for general reactive-programming background. What follows is specific to this module.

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

Spring WebFlux offers two ways to declare HTTP endpoints. `spring-reactive-service-info` uses the annotation-based style ([`@RestController`][RestController], [`@GetMapping`][GetMapping]) — see the root README's [§9](../README.md#9-spring-webflux-deep-dive). This module uses the **functional** style instead: routes are declared as data (a [`RouterFunction<ServerResponse>`][RouterFunction] bean), and request handling logic lives in a separate `Handler` class with no Spring annotations on its methods at all.

```java
// ReviewRouter — pure routing table. No business logic, no annotations on the target methods.
@Configuration
public class ReviewRouter {
    @Bean
    public RouterFunction<ServerResponse> reviewRouterFunction() {
        return route()
                .nest(path("/v1/reviews"), builder -> builder
                        .POST("", reviewHandler::addReview)
                        .GET("", reviewHandler::getReviews)
                        .GET("", queryParam("movieInfoId", i -> true), reviewHandler::getReviews)
                        .GET("/{reviewId}", reviewHandler::getReviews)
                        .GET("/stream", reviewHandler::getReviewsStream)
                        .PUT("/{reviewId}", reviewHandler::upsertReview)
                        .DELETE("/{reviewId}", reviewHandler::deleteReview))
                .GET("/v1/helloworld", req -> ServerResponse.ok().bodyValue("helloworld"))
                .build();
    }
}
```

```java
// ReviewHandler — reads the ServerRequest, returns Mono<ServerResponse>. Pure application logic.
public Mono<ServerResponse> addReview(ServerRequest request) {
    return request.bodyToMono(ReviewDocument.class)
            .doOnNext(reviewValidator::validate)
            .flatMap(reviewRepository::save)
            .doOnNext(reviewInfoSinks::tryEmitNext)
            .flatMap(ServerResponse.status(HttpStatus.CREATED)::bodyValue);
}
```

`.nest(path("/v1/reviews"), ...)` groups every review route under a shared path prefix, so the individual route declarations only specify the suffix (`""`, `"/{reviewId}"`, `"/stream"`). Two routes are registered for plain `GET ""`: one unconditional, and one additionally guarded by `queryParam("movieInfoId", i -> true)` — Spring evaluates route predicates in declaration order, so `GET /v1/reviews?movieInfoId=5` matches the queryParam-guarded route (letting `getReviews` branch on the presence of that parameter), while `GET /v1/reviews` with no query string falls through to the plain route. A `GET /v1/helloworld` route outside the `/v1/reviews` nest shows that a `RouterFunction` can freely mix nested and top-level routes in the same bean.

**Why this style, and when to prefer it over annotations:** functional routing makes the entire route table visible in one place as ordinary Java — no scanning for [`@RequestMapping`][RequestMapping]-annotated classes, no reflection-based route resolution. It is also directly unit-testable: `reviewRouterFunction()` returns a plain `RouterFunction<ServerResponse>` you can invoke against a mock [`ServerRequest`][ServerRequest] without booting any web server. The annotation style (used by the info service) reads more familiarly to anyone coming from Spring MVC and integrates more naturally with tools that inspect `@RequestMapping` metadata (like springdoc/OpenAPI generators).

<a id="2-request-flow"></a>
## <span style="color:hsl(101,80%,58%)">2. <a name="h-02-request-flow"><img src="images/icons/heading/README/02-request-flow.svg" height="36" align="middle" alt="Request Flow"></a></span>

```mermaid
sequenceDiagram
    participant C as Client
    participant R as ReviewRouter (RouterFunction)
    participant H as ReviewHandler
    participant V as ReviewValidator
    participant Repo as ReviewRepository (reactive Mongo)
    participant Sink as Sinks.many().replay().latest()

    C->>R: POST /v1/reviews {json body}
    R->>H: route match → addReview(ServerRequest)
    H->>H: request.bodyToMono(ReviewDocument.class)
    H->>V: doOnNext(reviewValidator::validate)
    alt validation fails
        V-->>H: throws ReviewDataException
        H-->>C: (via GlobalExceptionHandler) 400 Bad Request
    else validation passes
        H->>Repo: flatMap(reviewRepository::save)
        Repo-->>H: saved ReviewDocument
        H->>Sink: doOnNext(reviewInfoSinks::tryEmitNext)
        H-->>C: 201 Created, saved ReviewDocument
    end
```

Every step in `addReview` is one non-blocking operator in a single chain: deserialize the body, validate (synchronously, but as a pipeline side-effect via `doOnNext`), save to MongoDB, publish to the SSE sink, then serialize the response. No step blocks the Netty event-loop thread — `bodyToMono`, `reviewRepository.save`, and [`ServerResponse...bodyValue`][ServerResponse] are all asynchronous under the hood.

<a id="3-manual-validation-instead-of-valid"></a>
## <span style="color:hsl(238,80%,58%)">3. <a name="h-03-manual-validation-instead-of-valid"><img src="images/icons/heading/README/03-manual-validation-instead-of-valid.svg" height="36" align="middle" alt="Manual Validation Instead of @Valid"></a></span>

[`ServerRequest.bodyToMono(...)`][ServerRequest] in functional routing does **not** trigger Spring's Bean Validation automatically — there is no controller-method parameter for [`@Valid`][Valid] to attach to. This module works around that with an explicit `ReviewValidator` component that runs Jakarta Bean Validation's [`Validator`][Validator] programmatically:

```java
@Component
public class ReviewValidator {
    private final Validator validator;

    public void validate(ReviewDocument reviewDocument) {
        Set<ConstraintViolation<ReviewDocument>> violations = validator.validate(reviewDocument);
        if (!violations.isEmpty()) {
            var errorMessage = violations.stream()
                    .map(ConstraintViolation::getMessage)
                    .sorted()
                    .collect(joining(","));
            throw new ReviewDataException(errorMessage);
        }
    }
}
```

`ReviewDocument`'s constraints ([`@NotNull`][NotNull] on `movieInfoId`, [`@Min(0)`][Min] on `rating`) are ordinary Jakarta Validation annotations — the same annotation vocabulary as the info service's [`@NotBlank`][NotBlank]/[`@Positive`][Positive] on `MovieInfoDocument`. What differs is *who* triggers the check: in the annotation-based info service, `@Valid` on the controller parameter makes Spring do it; here, `ReviewHandler.addReview` explicitly calls `reviewValidator.validate(...)` inside a `.doOnNext(...)` step of its own pipeline. `ReviewValidator` throws a plain [`RuntimeException`][RuntimeException] (`ReviewDataException`) rather than emitting a reactive error signal directly — Reactor treats an exception thrown from within an operator's lambda the same as an explicit [`Mono.error(...)`][Mono], so it still propagates downstream as an error signal, just via a different syntax.

<a id="4-global-error-handling-errorwebexceptionhandler"></a>
## <span style="color:hsl(16,80%,58%)">4. <a name="h-04-global-error-handling-errorwebexceptionhandler"><img src="images/icons/heading/README/04-global-error-handling-errorwebexceptionhandler.svg" height="36" align="middle" alt="Global Error Handling: ErrorWebExceptionHandler"></a></span>

The info and movies services use [`@RestControllerAdvice`][RestControllerAdvice] + [`@ExceptionHandler`][ExceptionHandler] for centralized error mapping — an annotation-based mechanism that only applies to annotated controller methods. Functional routing has no controller methods for `@ExceptionHandler` to attach to, so this module instead implements Spring WebFlux's lower-level [`ErrorWebExceptionHandler`][ErrorWebExceptionHandler] SPI directly:

```java
@Component
public class GlobalExceptionHandler implements ErrorWebExceptionHandler {
    @Override
    public Mono<Void> handle(ServerWebExchange exchange, Throwable ex) {
        DataBufferFactory factory = exchange.getResponse().bufferFactory();
        var buffer = factory.wrap(ex.getMessage().getBytes());

        if (ex instanceof ReviewDataException) {
            exchange.getResponse().setStatusCode(HttpStatus.BAD_REQUEST);
        } else if (ex instanceof ReviewNotFoundException) {
            exchange.getResponse().setStatusCode(HttpStatus.NOT_FOUND);
        } else {
            exchange.getResponse().setStatusCode(HttpStatus.INTERNAL_SERVER_ERROR);
        }
        return exchange.getResponse().writeWith(Mono.just(buffer));
    }
}
```

`ErrorWebExceptionHandler` sits below the [`DispatcherHandler`][DispatcherHandler]/routing layer entirely — it intercepts *any* unhandled exception that escapes a [`RouterFunction`][RouterFunction]'s handler chain, regardless of whether the app is written functionally or with annotations. This module writes the response body directly to a [`DataBuffer`][DataBuffer] rather than returning a typed object, because at this layer there is no content-negotiation/[`HttpMessageWriter`][HttpMessageWriter] machinery available the way there is inside a normal handler method — it is working one level closer to the raw [`ServerWebExchange`][ServerWebExchange].

| Exception                 | Meaning                                              | Status                      |
|---------------------------|------------------------------------------------------|-----------------------------|
| `ReviewDataException`     | Bean Validation failed (thrown by `ReviewValidator`) | `400 Bad Request`           |
| `ReviewNotFoundException` | `reviewId` (or `movieInfoId`) not found in MongoDB   | `404 Not Found`             |
| anything else             | Unexpected failure                                   | `500 Internal Server Error` |

<a id="5-sse-with-sinksmanyreplaylatest"></a>
## <span style="color:hsl(153,80%,58%)">5. <a name="h-05-sse-with-sinks-many-replay-latest"><img src="images/icons/heading/README/05-sse-with-sinks-many-replay-latest.svg" height="36" align="middle" alt="SSE with Sinks.many().replay().latest()"></a></span>

```java
private final Sinks.Many<ReviewDocument> reviewInfoSinks = Sinks.many().replay().latest();

public Mono<ServerResponse> getReviewsStream(ServerRequest request) {
    return ServerResponse.ok()
            .contentType(MediaType.APPLICATION_NDJSON)
            .body(reviewInfoSinks.asFlux(), ReviewDocument.class);
}
```

Contrast this with the info service's [`Sinks.many().replay().all()`][Sinks] (root README [§10](../README.md#10-server-sent-events-and-sinks)): `replay().latest()` means a *new* SSE subscriber only receives the single most-recently-emitted review, plus everything emitted after it subscribes — not the full history since service startup. This is the right choice for a "what just happened" live feed where an unbounded replay buffer would otherwise grow forever; the info service's `replay().all()`, by contrast, is appropriate when new subscribers genuinely need the full event history (e.g., an audit trail). The output format also differs from the info service: this endpoint emits `application/x-ndjson` (newline-delimited raw JSON objects), not the `text/event-stream` framing (`id`/`event`/`data`) the info service now uses.

<a id="6-endpoints"></a>
## <span style="color:hsl(291,80%,58%)">6. <a name="h-06-endpoints"><img src="images/icons/heading/README/06-endpoints.svg" height="36" align="middle" alt="Endpoints"></a></span>

| Method | Path                          | Description                                      | Body                  | Response                                        |
|--------|-------------------------------|--------------------------------------------------|-----------------------|-------------------------------------------------|
| POST   | `/v1/reviews`                 | Create a review                                  | `ReviewDocument` JSON | `201 Created`                                   |
| GET    | `/v1/reviews`                 | List all reviews                                 | —                     | `200 OK` array                                  |
| GET    | `/v1/reviews?movieInfoId=123` | Reviews for one movie                            | —                     | `200 OK` filtered array, or `404` if none exist |
| GET    | `/v1/reviews/{reviewId}`      | Get one review by ID                             | —                     | `200 OK` or `404`                               |
| PUT    | `/v1/reviews/{reviewId}`      | Update comment and rating                        | `ReviewDocument` JSON | `200 OK` or `404`                               |
| DELETE | `/v1/reviews/{reviewId}`      | Delete a review                                  | —                     | `204 No Content`                                |
| GET    | `/v1/reviews/stream`          | SSE — most recent review + live updates          | —                     | `application/x-ndjson`                          |
| GET    | `/v1/helloworld`              | Smoke-test route, outside the `/v1/reviews` nest | —                     | `200 OK` `"helloworld"`                         |

`ReviewDocument` schema:
```json
{
  "reviewId": "r1",
  "movieInfoId": 123,
  "comment": "Excellent film",
  "rating": 9.5
}
```
`rating` must be `>= 0`; `movieInfoId` must be present. `reviewId` is server-generated (MongoDB [`@Id`][Id]) — omit it on `POST`.

### <span style="color:hsl(68,80%,50%)">Example</span>

```bash
# Prerequisite: MongoDB running (see root docker-compose.yml)

curl -i -X POST http://localhost:8081/v1/reviews \
  -H "Content-Type: application/json" \
  -d '{"movieInfoId":1,"comment":"Awesome Movie","rating":9.0}'

curl -s "http://localhost:8081/v1/reviews?movieInfoId=1"

curl -N -H "Accept: application/x-ndjson" http://localhost:8081/v1/reviews/stream
```

Calling this service through the gateway (`http://localhost:8765/v1/reviews/**`) instead of its own port additionally requires a `Bearer` JWT — see the root README's [§21 Running the Project](../README.md#21-running-the-project).

<a id="7-testing"></a>
## <span style="color:hsl(206,80%,58%)">7. <a name="h-07-testing"><img src="images/icons/heading/README/07-testing.svg" height="36" align="middle" alt="Testing"></a></span>

```bash
mvn test
```

- **`unit/ReviewTest`** — plain unit test, no Spring context.
- **`intg/.../repository/ReviewRepositoryInt`** — repository-level integration test.
- **`intg/.../router/ReviewInt`** — full [`@SpringBootTest`][SpringBootTest] + Testcontainers integration test:
  ```java
  @SpringBootTest
  @Testcontainers
  @AutoConfigureWebTestClient
  class ReviewInt {
      @Container
      @ServiceConnection
      static MongoDBContainer mongo = new MongoDBContainer("mongo:7");
      ...
  }
  ```
  [`@ServiceConnection`][ServiceConnection] auto-configures `spring.data.mongodb.uri` to point at the Testcontainers-managed MongoDB instance — no hardcoded port in the test `application.yml`. This exercises the real [`RouterFunction`][RouterFunction] → `ReviewHandler` → `ReviewRepository` chain end to end via [`WebTestClient`][WebTestClient], against a real (containerized) MongoDB.

<a id="8-running-this-module"></a>
## <span style="color:hsl(343,80%,58%)">8. <a name="h-08-running-this-module"><img src="images/icons/heading/README/08-running-this-module.svg" height="36" align="middle" alt="Running This Module"></a></span>

```bash
# From this directory
mvn clean package
java -jar target/spring-reactive-service-review-0.0.1-SNAPSHOT.jar

# Or from the root multi-module project
cd .. && mvn clean package -pl spring-reactive-service-review
```

This module inherits shared dependency management from the root `learning-reactive-parent` POM. See the root [`README.md`](../README.md) for the full multi-module build, the whole system's `docker-compose.yml`-based infrastructure startup, and how this service fits into the gateway-fronted architecture.

<!-- Library classes mentioned above, linked to their source at the versions this project builds with. -->

[DataBuffer]: https://github.com/spring-projects/spring-framework/blob/v7.0.9/spring-core/src/main/java/org/springframework/core/io/buffer/DataBuffer.java
[DispatcherHandler]: https://github.com/spring-projects/spring-framework/blob/v7.0.9/spring-webflux/src/main/java/org/springframework/web/reactive/DispatcherHandler.java
[ErrorWebExceptionHandler]: https://github.com/spring-projects/spring-boot/blob/v4.1.1/module/spring-boot-webflux/src/main/java/org/springframework/boot/webflux/error/ErrorWebExceptionHandler.java
[ExceptionHandler]: https://github.com/spring-projects/spring-framework/blob/v7.0.9/spring-web/src/main/java/org/springframework/web/bind/annotation/ExceptionHandler.java
[GetMapping]: https://github.com/spring-projects/spring-framework/blob/v7.0.9/spring-web/src/main/java/org/springframework/web/bind/annotation/GetMapping.java
[HttpMessageWriter]: https://github.com/spring-projects/spring-framework/blob/v7.0.9/spring-web/src/main/java/org/springframework/http/codec/HttpMessageWriter.java
[Id]: https://github.com/spring-projects/spring-data-commons/blob/4.1.1/src/main/java/org/springframework/data/annotation/Id.java
[Min]: https://github.com/jakartaee/validation/blob/3.1.1/src/main/java/jakarta/validation/constraints/Min.java
[Mono]: https://github.com/reactor/reactor-core/blob/v3.8.7/reactor-core/src/main/java/reactor/core/publisher/Mono.java
[NotBlank]: https://github.com/jakartaee/validation/blob/3.1.1/src/main/java/jakarta/validation/constraints/NotBlank.java
[NotNull]: https://github.com/jakartaee/validation/blob/3.1.1/src/main/java/jakarta/validation/constraints/NotNull.java
[Positive]: https://github.com/jakartaee/validation/blob/3.1.1/src/main/java/jakarta/validation/constraints/Positive.java
[RequestMapping]: https://github.com/spring-projects/spring-framework/blob/v7.0.9/spring-web/src/main/java/org/springframework/web/bind/annotation/RequestMapping.java
[RestController]: https://github.com/spring-projects/spring-framework/blob/v7.0.9/spring-web/src/main/java/org/springframework/web/bind/annotation/RestController.java
[RestControllerAdvice]: https://github.com/spring-projects/spring-framework/blob/v7.0.9/spring-web/src/main/java/org/springframework/web/bind/annotation/RestControllerAdvice.java
[RouterFunction]: https://github.com/spring-projects/spring-framework/blob/v7.0.9/spring-webflux/src/main/java/org/springframework/web/reactive/function/server/RouterFunction.java
[RuntimeException]: https://github.com/openjdk/jdk/blob/jdk-27-ga/src/java.base/share/classes/java/lang/RuntimeException.java
[ServerRequest]: https://github.com/spring-projects/spring-framework/blob/v7.0.9/spring-webflux/src/main/java/org/springframework/web/reactive/function/server/ServerRequest.java
[ServerResponse]: https://github.com/spring-projects/spring-framework/blob/v7.0.9/spring-webflux/src/main/java/org/springframework/web/reactive/function/server/ServerResponse.java
[ServerWebExchange]: https://github.com/spring-projects/spring-framework/blob/v7.0.9/spring-web/src/main/java/org/springframework/web/server/ServerWebExchange.java
[ServiceConnection]: https://github.com/spring-projects/spring-boot/blob/v4.1.1/core/spring-boot-testcontainers/src/main/java/org/springframework/boot/testcontainers/service/connection/ServiceConnection.java
[Sinks]: https://github.com/reactor/reactor-core/blob/v3.8.7/reactor-core/src/main/java/reactor/core/publisher/Sinks.java
[SpringBootTest]: https://github.com/spring-projects/spring-boot/blob/v4.1.1/core/spring-boot-test/src/main/java/org/springframework/boot/test/context/SpringBootTest.java
[Valid]: https://github.com/jakartaee/validation/blob/3.1.1/src/main/java/jakarta/validation/Valid.java
[Validator]: https://github.com/jakartaee/validation/blob/3.1.1/src/main/java/jakarta/validation/Validator.java
[WebTestClient]: https://github.com/spring-projects/spring-framework/blob/v7.0.9/spring-test/src/main/java/org/springframework/test/web/reactive/server/WebTestClient.java
