# <span style="color:hsl(177,80%,58%)">spring-reactive-service-movies</span>

A client that shows a movie page needs the movie *and* its reviews, but they belong to two different services. This service makes both calls, joins the answers and returns one `Movie`. It is the module to read for **WebClient**: parallel calls, typed errors, retries and timeouts.

```
Port:              8082
MovieInfo service: http://localhost:8080  (spring-reactive-service-info)
Reviews service:   http://localhost:8081  (spring-reactive-service-review)
```

The basics ([`Mono`][Mono], [`Flux`][Flux], why nothing blocks) are in the root [`README.md`](../README.md).

---

<a id="table-of-contents"></a>
## <span style="color:hsl(315,80%,58%)"><a name="h-00-table-of-contents"><img src="images/icons/heading/README/00-table-of-contents.svg" height="36" align="middle" alt="Table of Contents"></a></span>

1. [Why This Module Has No Database](#1-why-this-module-has-no-database)
2. [Architecture](#2-architecture)
3. [The Aggregation Pipeline](#3-the-aggregation-pipeline)
4. [Sequential vs. Parallel Fan-Out](#4-sequential-vs-parallel-fan-out)
5. [WebClient Error Handling and Typed Exceptions](#5-webclient-error-handling-and-typed-exceptions)
6. [Retry with Exponential Backoff](#6-retry-with-exponential-backoff)
7. [The SSE Proxy Endpoint](#7-the-sse-proxy-endpoint)
8. [A Real Gotcha: `release_date` vs `releaseDate`](#8-a-real-gotcha-release_date-vs-releasedate)
9. [Endpoints](#9-endpoints)
10. [Testing with WireMock](#10-testing-with-wiremock)
11. [Observability](#11-observability)
12. [Running This Module](#12-running-this-module)

---

<a id="1-why-this-module-has-no-database"></a>
## <span style="color:hsl(92,80%,58%)">1. <a name="h-01-why-this-module-has-no-database"><img src="images/icons/heading/README/01-why-this-module-has-no-database.svg" height="36" align="middle" alt="Why This Module Has No Database"></a></span>

The other services own data. This one only combines it. Storing a copy of the movies here would mean keeping two copies in step, so it asks the owners each time instead. In a larger system this role is called an **aggregator**, or a *backend for frontend* if it serves one particular user interface.

<a id="2-architecture"></a>
## <span style="color:hsl(230,80%,58%)">2. <a name="h-02-architecture"><img src="images/icons/heading/README/02-architecture.svg" height="36" align="middle" alt="Architecture"></a></span>

<img src="images/diagrams/readme-01-architecture.jpg" width="487" alt="Architecture">

<img src="images/tables/README/architecture.webp" width="700" alt="Table: Architecture (HTTP contract, Controller, Clients, WebClient, Records, Errors)">

<details><summary>Table as text (to search, copy and use the links)</summary>

<!-- title: Architecture -->
| Piece | Class | Responsibility |
|---|---|---|
| HTTP contract | `api/MoviesApi` | interface with all mapping annotations |
| Controller | `controller/MoviesController` | starts both calls and joins the results |
| Clients | `client/MovieInfoRestClient`, `client/ReviewRestClient` | one per service, each with its own error mapping and retry |
| WebClient | `config/WebClientConfig` | shared by both clients: 1 s to connect, 5 s to wait for a response |
| Records | `entity/` | `MovieInfo` and `Review` as the services send them, `Movie` as this one answers |
| Errors | `exception/`, `handler/GlobalExceptionHandler` | typed exceptions and the HTTP status for each |

</details>

<a id="3-the-aggregation-pipeline"></a>
## <span style="color:hsl(7,80%,58%)">3. <a name="h-03-the-aggregation-pipeline"><img src="images/icons/heading/README/03-the-aggregation-pipeline.svg" height="36" align="middle" alt="The Aggregation Pipeline"></a></span>

`MoviesController.retrieveMovieById` is the heart of the service:

```java
Mono<MovieInfo> movieInfoMono = movieInfoRestClient.retrieveMovieInfo(movieId);
Mono<List<Review>> reviewsMono = reviewRestClient.retrieveReviews(movieId).collectList();

return Mono.zip(movieInfoMono, reviewsMono)
        .map(tuple -> ResponseEntity.ok(new Movie(tuple.getT1(), tuple.getT2())))
        .switchIfEmpty(Mono.just(ResponseEntity.<Movie>notFound()
                .header("X-Reason", "No movie info found for id: " + movieId)
                .build()));
```

Read it in this order:

1. The first two lines describe the two calls. Nothing is sent yet.
2. `collectList()` turns the stream of reviews into one list. For a movie without reviews that is an empty list, not an empty `Mono`.
3. [`Mono.zip`][Mono] subscribes to both, which sends both requests. When both answers are there, it hands them on as a pair, a [`Tuple2`][Tuple2].
4. `map` builds the response.
5. `switchIfEmpty` covers the case that the info service answers successfully but without a movie. The usual "not found" is an error and is handled in [§5](#5-webclient-error-handling-and-typed-exceptions).

<a id="4-sequential-vs-parallel-fan-out"></a>
## <span style="color:hsl(145,80%,58%)">4. <a name="h-04-sequential-vs-parallel-fan-out"><img src="images/icons/heading/README/04-sequential-vs-parallel-fan-out.svg" height="36" align="middle" alt="Sequential vs. Parallel Fan-Out"></a></span>

The same result could be written with `flatMap`: fetch the movie, and inside `flatMap` fetch the reviews. Then the second request starts only after the first has been answered, and the waiting times **add up**. With `zip` they **overlap**, and the slower call alone decides how long it takes.

<img src="images/diagrams/readme-02-sequential-vs-parallel-fan-out.jpg" width="789" alt="Sequential vs. Parallel Fan-Out">

<img src="images/tables/README/sequential-vs-parallel-fan-out.webp" width="700" alt="Table: Sequential vs. Parallel Fan-Out (Time, If the movie doesn't exist, Use it when)">

<details><summary>Table as text (to search, copy and use the links)</summary>

<!-- title: Sequential vs. Parallel Fan-Out -->
| | `flatMap`, one after the other | `Mono.zip`, both at once |
|---|---|---|
| Time | first call + second call | the slower of the two |
| If the movie doesn't exist | the reviews are never requested | the review call is already under way and gets cancelled |
| Use it when | the second call needs a result of the first | the calls are independent |

</details>

Here both calls need only the id from the request, so `zip` fits.

<a id="5-webclient-error-handling-and-typed-exceptions"></a>
## <span style="color:hsl(282,80%,58%)">5. <a name="h-05-webclient-error-handling-and-typed-exceptions"><img src="images/icons/heading/README/05-webclient-error-handling-and-typed-exceptions.svg" height="36" align="middle" alt="WebClient Error Handling and Typed Exceptions"></a></span>

Each client turns HTTP errors into its own exceptions before the body is read:

```java
.retrieve()
.onStatus(HttpStatusCode::is4xxClientError, response -> {
    if (response.statusCode().equals(HttpStatus.NOT_FOUND)) {
        return Mono.just(new MoviesInfoClientException(
                "No movie info found for id: " + movieId, HttpStatus.NOT_FOUND.value()));
    }
    return clientError(response);
})
.onStatus(HttpStatusCode::is5xxServerError, MovieInfoRestClient::serverError)
```

The type then decides what happens next:

<img src="images/tables/README/the-type-then-decides-what-happens-next.webp" width="700" alt="Table: The type then decides what happens next (MoviesInfoClientException, MoviesInfoServerException, ReviewsClientException, ReviewsServerException)">

<details><summary>Table as text (to search, copy and use the links)</summary>

<!-- title: The type then decides what happens next -->
| Exception | When | Retried? | Answer to the client |
|---|---|---|---|
| `MoviesInfoClientException` | info service answers 4xx | no | the same status, so a 404 stays a 404 |
| `MoviesInfoServerException` | info service answers 5xx | yes | `500` |
| `ReviewsClientException` | review service answers 4xx, except 404 | no | `400` |
| `ReviewsServerException` | review service answers 5xx | yes | `500` |

</details>

**The same 404 means two things.** From the info service it means that the movie doesn't exist, and the client must know. From the review service it means that nobody has written a review yet, which is normal. `ReviewRestClient` therefore replaces that error with an empty stream:

```java
.onErrorResume(WebClientResponseException.NotFound.class, ex -> Flux.empty())
```

**An error without a body needs care.** The `onStatus` handler returns a `Mono` with the exception, and WebClient reads an *empty* one as "no error after all". `response.bodyToMono(String.class)` is empty when the error response has no body, so a 500 would look like a success. `ErrorMessages.of` supplies a default text for that case.

<a id="6-retry-with-exponential-backoff"></a>
## <span style="color:hsl(60,80%,50%)">6. <a name="h-06-retry-with-exponential-backoff"><img src="images/icons/heading/README/06-retry-with-exponential-backoff.svg" height="36" align="middle" alt="Retry with Exponential Backoff"></a></span>

Both clients repeat a call that failed with a 5xx:

```java
.retryWhen(Retry.backoff(3, Duration.ofSeconds(1))
        .filter(ex -> ex instanceof MoviesInfoServerException)
        .onRetryExhaustedThrow((spec, signal) -> signal.failure()))
```

[`Retry.backoff`][Retry] waits about one, two and four seconds before the three repetitions. The root README explains why the pauses grow and what the last line does ([§12](../README.md#11-webclient--reactive-http)).

A client may therefore wait more than seven seconds for an error. The gateway allows this route ten seconds and adds no retry of its own.

Only 5xx answers are retried. A service that can't be reached, or that doesn't answer within five seconds, is not asked again.

<a id="7-the-sse-proxy-endpoint"></a>
## <span style="color:hsl(197,80%,58%)">7. <a name="h-07-the-sse-proxy-endpoint"><img src="images/icons/heading/README/07-the-sse-proxy-endpoint.svg" height="36" align="middle" alt="The SSE Proxy Endpoint"></a></span>

`GET /v1/movies/stream` passes on the live stream of the info service:

```java
public Flux<MovieInfo> retrieveMovieInfoStream() {
    return webClient.get()
            .uri(movieInfoUrl + "/stream")
            .httpRequest(request -> request.<HttpClientRequest>getNativeRequest()
                    .responseTimeout(Duration.ZERO))
            .retrieve()
            // … onStatus as above
            .bodyToFlux(MovieInfo.class)
            .repeatWhen(completions -> completions.delayElements(Duration.ofSeconds(1)));
}
```

- **The format changes on the way.** The info service sends Server-Sent Events. `bodyToFlux(MovieInfo.class)` takes the movie out of each event, and this service sends it on as one line of JSON ([root README §11](../README.md#10-server-sent-events-and-sinks)).
- **The five-second timeout is switched off** for this call. It limits the silence between two reads, and a live stream is silent until something happens.
- **`repeatWhen` connects again** a second after the info service has closed the stream normally. A plain `repeat()` would do so immediately, in a tight loop if each new stream ended at once. An error, such as a lost connection, still ends the stream, because `repeatWhen` reacts only to completion.

Every new connection to the info service starts with its whole history ([`ServerSentEvent`][ServerSentEvent] stream from a replaying sink), so after a reconnect a client sees older movies again.

<a id="8-a-real-gotcha-release_date-vs-releasedate"></a>
## <span style="color:hsl(335,80%,58%)">8. <a name="h-08-a-real-gotcha-release-date-vs-releasedate"><img src="images/icons/heading/README/08-a-real-gotcha-release-date-vs-releasedate.svg" height="36" align="middle" alt="A Real Gotcha: release_date vs releaseDate"></a></span>

In JSON the release date is called `release_date`, in Java `releaseDate`. [`@JsonProperty`][JsonProperty] connects the two names:

```java
@JsonProperty("release_date") LocalDate releaseDate
```

Two services exchange this field, so **both** records need the annotation: `MovieInfoDocument` in the info service and `MovieInfo` here. For a while only this one had it. The info service then sent `releaseDate`, this service looked for `release_date`, and Jackson left the field `null`. No exception, no log line; the date was simply missing.

If a field is always `null` after a call between services, compare the JSON on the wire with the names both sides expect.

<a id="9-endpoints"></a>
## <span style="color:hsl(112,80%,58%)">9. <a name="h-09-endpoints"><img src="images/icons/heading/README/09-endpoints.svg" height="36" align="middle" alt="Endpoints"></a></span>

<img src="images/tables/README/endpoints.webp" width="700" alt="Table: Endpoints (GET, GET, GET, GET)">

<details><summary>Table as text (to search, copy and use the links)</summary>

<!-- title: Endpoints -->
| Method | Path | Description | Response |
|---|---|---|---|
| GET | `/v1/movies/{id}` | A movie with its reviews | `200`; `404` if unknown; `400` if the id is not a number |
| GET | `/v1/movies/stream` | The live stream of the info service | `application/x-ndjson` |
| GET | `/actuator/health` | Health check | `200` |
| GET | `/actuator/prometheus` | Metrics | text |

</details>

The `400` comes from the review service, which stores the movie id as a number. A movie with an id generated by MongoDB can't have reviews, so this service can't show it.

```json
{
  "movieInfo": { "movieInfoId": "1", "name": "Batman Begins", "year": 2005, "cast": ["Christian Bale"], "release_date": "2005-06-15" },
  "reviewList": [ { "reviewId": "r1", "movieInfoId": 1, "comment": "Awesome Movie", "rating": 9.0 } ]
}
```

### <span style="color:hsl(250,80%,58%)">Example — calling the services directly (bypassing the gateway)</span>

MongoDB, the info service and the review service must be running ([root README §22](../README.md#21-running-the-project)).

```bash
curl -i -X POST http://localhost:8080/v1/movieInfo \
  -H "Content-Type: application/json" \
  -d '{"movieInfoId":"1","name":"Batman Begins","year":2005,"cast":["Christian Bale"],"release_date":"2005-06-15"}'

curl -i -X POST http://localhost:8081/v1/reviews \
  -H "Content-Type: application/json" \
  -d '{"movieInfoId":1,"comment":"Awesome Movie","rating":9.0}'

curl -i http://localhost:8082/v1/movies/1        # both together
curl -N http://localhost:8082/v1/movies/stream   # live
```

<a id="10-testing-with-wiremock"></a>
## <span style="color:hsl(27,80%,58%)">10. <a name="h-10-testing-with-wiremock"><img src="images/icons/heading/README/10-testing-with-wiremock.svg" height="36" align="middle" alt="Testing with WireMock"></a></span>

`MoviesControllerWireMockInt` tests the whole service without the other two. WireMock, a small HTTP server inside the test, plays both of them on a free port:

```java
static WireMockServer wireMockServer = new WireMockServer(WireMockConfiguration.wireMockConfig().dynamicPort());

@DynamicPropertySource
static void downstreamUrls(DynamicPropertyRegistry registry) {
    registry.add("movies.url.movieInfo", () -> wireMockServer.baseUrl() + "/v1/movieInfo");
    registry.add("movies.url.reviews", () -> wireMockServer.baseUrl() + "/v1/reviews");
}
```

Each test decides how the services answer and then looks at the result. Because WireMock records its requests, a test can also check how often a service was called:

```java
stubFor(get(urlEqualTo("/v1/movieInfo/abc")).willReturn(aResponse().withStatus(500)));

getMovie("abc").expectStatus().isEqualTo(500);

WireMock.verify(4, getRequestedFor(urlEqualTo("/v1/movieInfo/abc")));   // 1 call + 3 retries
```

<a id="11-observability"></a>
## <span style="color:hsl(165,80%,58%)">11. <a name="h-11-observability"><img src="images/icons/heading/README/11-observability.svg" height="36" align="middle" alt="Observability"></a></span>

Micrometer collects the metrics and `GET /actuator/prometheus` shows them. Two are set up in this module:

- `http.server.requests` as a histogram (`percentiles-histogram` in `application.yml`), so that Prometheus can calculate a 95th percentile;
- `movie.aggregate`, from `.name("movie.aggregate").metrics()` at the end of the pipeline in the controller. It counts and times each subscription, separated by success and error.

The resources folder contains a scrape configuration for Prometheus and a Grafana dashboard with both metrics (`grafana/dashboard.json`, to be imported by hand). To start Prometheus from this directory:

```bash
docker run --rm -p 9090:9090 --add-host host.docker.internal:host-gateway \
  -v "$(pwd)/src/main/resources/prometheus/prometheus.yml:/etc/prometheus/prometheus.yml" \
  prom/prometheus
```

<a id="12-running-this-module"></a>
## <span style="color:hsl(302,80%,58%)">12. <a name="h-12-running-this-module"><img src="images/icons/heading/README/12-running-this-module.svg" height="36" align="middle" alt="Running This Module"></a></span>

```bash
# From the root of the repository
mvn spring-boot:run -pl spring-reactive-service-movies
mvn verify -pl spring-reactive-service-movies        # tests; no Docker needed
```

<!-- Library classes mentioned above, linked to their source at the versions this project builds with. -->

[Flux]: https://github.com/reactor/reactor-core/blob/v3.8.8/reactor-core/src/main/java/reactor/core/publisher/Flux.java
[JsonProperty]: https://github.com/FasterXML/jackson-annotations/blob/jackson-annotations-2.21/src/main/java/com/fasterxml/jackson/annotation/JsonProperty.java
[Mono]: https://github.com/reactor/reactor-core/blob/v3.8.8/reactor-core/src/main/java/reactor/core/publisher/Mono.java
[Retry]: https://github.com/reactor/reactor-core/blob/v3.8.8/reactor-core/src/main/java/reactor/util/retry/Retry.java
[ServerSentEvent]: https://github.com/spring-projects/spring-framework/blob/v7.0.10/spring-web/src/main/java/org/springframework/http/codec/ServerSentEvent.java
[Tuple2]: https://github.com/reactor/reactor-core/blob/v3.8.8/reactor-core/src/main/java/reactor/util/function/Tuple2.java
