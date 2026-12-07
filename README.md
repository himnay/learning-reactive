# <span style="color:hsl(136,80%,58%)">Learning Reactive — Spring WebFlux & Project Reactor</span>

<img src="image/reactor-logo.png" alt="Project Reactor" title="Logo: Project Reactor (reactor/projectreactor.io), Apache-2.0" width="260"/>

A production-grade, multi-module learning platform that explores every dimension of reactive programming on the JVM — from raw Reactor operators, through reactive MongoDB and R2DBC/PostgreSQL persistence, Redis caching, a transactional outbox, WebSocket and SSE streaming, all the way to a Spring Cloud Gateway with JWT auth, Redis-backed rate limiting, canary routing, circuit breakers, and Testcontainers-backed integration tests.

---

<a id="table-of-contents"></a>
## <span style="color:hsl(274,80%,58%)"><a name="h-00-table-of-contents"><img src="images/icons/heading/README/00-table-of-contents.svg" height="36" align="middle" alt="Table of Contents"></a></span>

1. 🔹 [What This Project Is](#1-what-this-project-is)
2. 🧵 [Why Reactive Programming Exists](#2-why-reactive-programming-exists)
3. 📨 [The Reactive Streams Specification](#3-the-reactive-streams-specification)
4. 🧵 [Project Reactor — Mono and Flux](#4-project-reactor--mono-and-flux)
5. 🔬 [Internals: Reactor Core 3.8](#reactor-internals)
    - 5.1 [Package map](#reactor-internals-1)
    - 5.2 [Design](#reactor-internals-2)
    - 5.3 [Assembly, subscription, execution — sequence](#reactor-internals-3)
    - 5.4 [Backpressure, prefetch and bounded queues](#reactor-internals-4)
    - 5.5 [Threading: schedulers, `publishOn`, `subscribeOn`](#reactor-internals-5)
    - 5.6 [How operators stay lock-free](#reactor-internals-6)
    - 5.7 [Operator fusion](#reactor-internals-7)
    - 5.8 [Sinks (hot sources used for SSE)](#reactor-internals-8)
    - 5.9 [Debugging assembly](#reactor-internals-9)
    - 5.10 [Design patterns and principles in Reactor](#reactor-internals-10)
6. 🏗️ [System Architecture](#5-system-architecture)
7. 🏗️ [Module Breakdown](#6-module-breakdown)
8. 🧰 [Technology Stack](#7-technology-stack)
9. 🏗️ [Design Patterns in Use](#8-design-patterns-in-use)
10. 🧵 [Spring WebFlux Deep Dive](#9-spring-webflux-deep-dive)
11. 🔹 [Server-Sent Events and Sinks](#10-server-sent-events-and-sinks)
12. 🧵 [WebClient — Reactive HTTP](#11-webclient--reactive-http)
13. ☁️ [Spring Cloud Gateway](#12-spring-cloud-gateway)
14. 🛡️ [Resilience Patterns](#13-resilience-patterns)
15. 🗄️ [Reactive Persistence — MongoDB and R2DBC/PostgreSQL](#14-reactive-persistence--mongodb-and-r2dbcpostgresql)
16. ⚡ [Reactive Caching with Redis](#15-reactive-caching-with-redis)
17. 🧩 [Transactional Outbox Pattern](#16-transactional-outbox-pattern)
18. 🧵 [Reactive WebSocket](#17-reactive-websocket)
19. ⚠️ [Validation and Error Handling](#18-validation-and-error-handling)
20. 🧪 [Testing Strategy](#19-testing-strategy)
21. 📚 [API Reference](#20-api-reference)
22. 🚀 [Running the Project](#21-running-the-project)
23. 🧵 [Pros and Cons of Reactive Programming](#22-pros-and-cons-of-reactive-programming)
24. 🔹 [Key Learning Takeaways](#23-key-learning-takeaways)

---

<a id="1-what-this-project-is"></a>
## <span style="color:hsl(51,80%,50%)">1. 🔹 <a name="h-01-what-this-project-is"><img src="images/icons/heading/README/01-what-this-project-is.svg" height="36" align="middle" alt="What This Project Is"></a></span>

This repository is a deliberate, end-to-end study of reactive programming in the Spring ecosystem. It is not a toy demo — every piece is production-grade: validation, global exception handling, circuit breakers, retry with exponential backoff, SSE streaming, Testcontainers integration tests, WireMock contract tests, Prometheus metrics, and a reactive API gateway.

The project is structured as a Maven multi-module build:

```
learning-reactive/
├── non-spring-reactive-reactor-core/     # Pure Reactor — no Spring at all
├── spring-reactive-service-info/         # WebFlux @RestController, MongoDB, Redis cache, outbox, WebSocket, SSE
├── spring-reactive-service-review/       # WebFlux functional router/handler, MongoDB
├── spring-reactive-service-movies/       # WebClient fan-out aggregation service
├── spring-reactive-service-r2dbc/        # R2DBC + PostgreSQL, TransactionalOperator, bulk insert
└── spring-reactive-gateway/              # Spring Cloud Gateway — CB, JWT auth, Redis rate limiting, canary routing
```

Each module is a self-contained learning unit that builds on the previous one. Supporting infrastructure — MongoDB, Redis, and PostgreSQL — is provisioned by the root `docker-compose.yml` so the whole system can be brought up with a single command (see [§22 Running the Project](#21-running-the-project)).

```mermaid
flowchart TB
    subgraph core["non-spring-reactive-reactor-core"]
        direction TB
        R1["Pure Reactor operators — no Spring context"]
    end

    subgraph services["Spring WebFlux services"]
        direction LR
        Info["spring-reactive-service-info<br/>port 8080<br/>MongoDB + Redis + WebSocket"]
        Review["spring-reactive-service-review<br/>port 8081<br/>MongoDB"]
        Movies["spring-reactive-service-movies<br/>port 8082<br/>WebClient fan-out"]
        R2dbc["spring-reactive-service-r2dbc<br/>port 8083<br/>PostgreSQL"]
    end

    Gateway["spring-reactive-gateway<br/>port 8765"]

    Gateway --> Info
    Gateway --> Review
    Gateway --> Movies
    Gateway --> R2dbc
    Movies -. WebClient .-> Info
    Movies -. WebClient .-> Review

    style core fill:#2b2b2b,color:#fff,stroke:#888
    style services fill:none,stroke:#888
```

---

<a id="2-why-reactive-programming-exists"></a>
## <span style="color:hsl(189,80%,58%)">2. 🧵 <a name="h-02-why-reactive-programming-exists"><img src="images/icons/heading/README/02-why-reactive-programming-exists.svg" height="36" align="middle" alt="Why Reactive Programming Exists"></a></span>

### <span style="color:hsl(326,80%,58%)">The Problem with Blocking I/O</span>

A traditional Spring MVC application handles each HTTP request on a dedicated thread from a thread pool (typically Tomcat's, default 200 threads). While a request waits for a database query or a downstream HTTP call to return, that thread sits idle — it holds memory and a kernel scheduling slot but does no work.

```
Thread 1:   ──[request]──[WAITING FOR DB 80ms]──[response]──
Thread 2:   ──[request]──[WAITING FOR HTTP 120ms]──[response]──
Thread 3:   ──[request]──[WAITING FOR DB 60ms]──[response]──
...
Thread 200: ─── QUEUED — can't start until one of above finishes ───────
```

Under high concurrency, all 200 threads are in a waiting state simultaneously. New requests queue or are rejected. The CPU is mostly idle even though the application is "busy". This is the C10k problem scaled up.

### <span style="color:hsl(104,80%,58%)">The Non-Blocking I/O Answer</span>

Reactive / non-blocking I/O separates the thread that initiates I/O from the thread that handles the response. A small fixed thread pool (typically 1 thread per CPU core in Netty) handles all I/O. When a database or HTTP response arrives, it is dispatched on whichever thread is free.

```
Core 1: [req A start]→[callback A registered]→[req B start]→[handle response C]→[req D start]→...
Core 2: [req E start]→[handle response A]→[req F start]→[handle response B]→...
```

The same 8 cores handle thousands of concurrent connections. Threads are never idle-waiting. Memory usage is lower because fewer threads are alive.

### <span style="color:hsl(241,80%,58%)">When Reactive Wins</span>

| Scenario                                               | Benefit                                                                |
|--------------------------------------------------------|------------------------------------------------------------------------|
| Many concurrent users, mostly I/O bound                | Dramatic reduction in thread count and memory                          |
| Service aggregation (fan-out to N downstream services) | Parallel non-blocking fan-out with [`Mono.zip`][Mono]                  |
| Real-time streaming (SSE, WebSocket)                   | Long-lived connections with zero thread per connection                 |
| High-throughput event pipelines                        | Backpressure prevents fast producer from overloading slow consumer     |
| Microservice-to-microservice calls                     | WebClient is fully non-blocking; RestTemplate blocks a thread per call |

### <span style="color:hsl(19,80%,58%)">When Reactive Does NOT Win</span>

<ul>

- CPU-bound work (image processing, heavy computation) — threads are busy computing anyway; non-blocking offers no advantage
- Simple CRUD with low concurrency — the complexity cost exceeds the benefit
- Teams unfamiliar with functional programming — steep learning curve with debugging difficulties
- Legacy libraries that block internally — mixing blocking code into reactive pipelines causes deadlocks on the small event-loop thread pool

</ul>

---

<a id="3-the-reactive-streams-specification"></a>
## <span style="color:hsl(156,80%,58%)">3. 📨 <a name="h-03-the-reactive-streams-specification"><img src="images/icons/heading/README/03-the-reactive-streams-specification.svg" height="36" align="middle" alt="The Reactive Streams Specification"></a></span>

Reactive Streams (`org.reactivestreams`) is a JVM specification (not an implementation) that defines four interfaces:

```
Publisher<T>   — produces items: void subscribe(Subscriber<? super T> s)
Subscriber<T>  — consumes items: onSubscribe, onNext, onError, onComplete
Subscription   — link between Publisher and Subscriber: request(n), cancel()
Processor<T,R> — both Publisher and Subscriber (transformation stage)
```

The specification is included in Java 9+ as [`java.util.concurrent.Flow.*`][Flow]. The critical rule is **backpressure**: a Subscriber controls how many items it receives by calling `subscription.request(n)`. The Publisher must not emit more than `n` items until the next `request(n)` call. This prevents a fast producer from overwhelming a slow consumer.

### <span style="color:hsl(294,80%,58%)">Why the Spec Matters</span>

The spec defines interoperability. Project Reactor, RxJava, Akka Streams, and Vert.x all implement the same four interfaces, so their streams can interoperate. Spring WebFlux uses Reactor but can accept any [`Publisher<T>`][Publisher].

---

<a id="4-project-reactor--mono-and-flux"></a>
## <span style="color:hsl(71,80%,58%)">4. 🧵 <a name="h-04-project-reactor-mono-and-flux"><img src="images/icons/heading/README/04-project-reactor-mono-and-flux.svg" height="36" align="middle" alt="Project Reactor — Mono and Flux"></a></span>

Project Reactor is Pivotal's (now VMware/Broadcom's) implementation of Reactive Streams. It is the reactive library that Spring WebFlux is built on.

### <span style="color:hsl(209,80%,58%)">Mono\<T\></span>

[`Mono<T>`][Mono] is a Publisher that emits **0 or 1 items** then completes (or errors). Use it for:

<ul>

- A single database lookup by ID
- A single HTTP GET that returns one object
- Any async operation that has at most one result

</ul>

<p align="center">
  <img src="image/reactor-mono.png" alt="Mono marble diagram: at most one item on the timeline, then completion or an error" width="560"/>
</p>

<p align="center"><sub>A <code>Mono</code> emits at most one item, then completes or errors. Diagram: <a href="https://projectreactor.io/docs/core/release/reference/">Project Reactor</a> marble diagram, Apache-2.0.</sub></p>

```java
Mono<String> greeting = Mono.just("Hello World");
Mono<MovieInfo> info   = repository.findById("abc123"); // 0 or 1 result
Mono<Void>     deleted = repository.deleteById("abc123");
```

### <span style="color:hsl(346,80%,58%)">Flux\<T\></span>

[`Flux<T>`][Flux] is a Publisher that emits **0 to N items** then completes (or errors). Use it for:

<ul>

- Returning a list of database documents
- Streaming events (SSE)
- Processing a collection item by item in a pipeline

</ul>

<p align="center">
  <img src="image/reactor-flux.png" alt="Flux marble diagram: items on a left-to-right timeline, an operator box transforming them, completion bar or error cross" width="600"/>
</p>

<p align="center"><sub>How to read the marble diagrams in the Reactor javadoc: items flow left to right, the box is the operator, | is completion and X an error. Diagram: <a href="https://projectreactor.io/docs/core/release/reference/">Project Reactor</a> marble diagram, Apache-2.0.</sub></p>

```java
Flux<String> names    = Flux.just("Alice", "Bob", "Carol");
Flux<Movie>  allMovies = repository.findAll();            // N results
Flux<Long>   ticker    = Flux.interval(Duration.ofSeconds(1)); // infinite
```

### <span style="color:hsl(124,80%,58%)">Cold vs Hot Publishers</span>

**Cold** — each subscriber gets its own independent data stream starting from the beginning. A database query is cold: every subscriber triggers a fresh query.

**Hot** — all subscribers share one live stream. Items emitted before subscription are missed (or replayed, depending on the hot source type). [`Sinks`][Sinks] in this project produce hot publishers.

```java
// Cold — each subscriber re-runs the DB query
Flux<MovieInfo> cold = repository.findAll();

// Hot — all subscribers share one live event stream
Sinks.Many<MovieInfo> sink = Sinks.many().replay().all();
Flux<MovieInfo> hot  = sink.asFlux(); // new subscriber gets all past + future events
```

### <span style="color:hsl(261,80%,58%)">Operator Catalogue — What This Project Uses</span>

#### <span style="color:hsl(39,80%,58%)">Transformation</span>

<p align="center">
  <img src="image/reactor-flatMapForFlux.png" alt="flatMap marble diagram: each source item becomes an inner publisher whose items are merged, possibly interleaved, into the output" width="520"/>
</p>

<p align="center"><sub><code>flatMap</code> subscribes to the inner publishers eagerly and merges their items, so output order can interleave — use <code>concatMap</code> when order matters. Diagram: <a href="https://projectreactor.io/docs/core/release/reference/">Project Reactor</a> marble diagram, Apache-2.0.</sub></p>

| Operator    | What it does                                                                | Used where                                            |
|-------------|-----------------------------------------------------------------------------|-------------------------------------------------------|
| `map`       | 1-to-1 synchronous transform of each item                                   | `FluxFlow` — uppercase, length prefix                 |
| `flatMap`   | 1-to-many async transform, subscribes to inner publishers concurrently      | `MoviesController` — for each movieInfo fetch reviews |
| `concatMap` | Like `flatMap` but preserves order (subscribes serially)                    | `FluxFlow` — demonstrates ordering                    |
| `transform` | Applies a reusable [`Function<Flux<T>, Flux<R>>`][Function] to the pipeline | `FluxFlow` — extract shared map+filter logic          |

#### <span style="color:hsl(176,80%,58%)">Filtering</span>

| Operator         | What it does                                                  |
|------------------|---------------------------------------------------------------|
| `filter`         | Drop items not matching predicate                             |
| `defaultIfEmpty` | Emit a static value if upstream completes empty               |
| `switchIfEmpty`  | Subscribe to a fallback Publisher if upstream completes empty |

#### <span style="color:hsl(314,80%,58%)">Combination (demonstrated in `CombineMonoFlux`)</span>

| Operator                             | Behaviour                                                 | Order preserved? |
|--------------------------------------|-----------------------------------------------------------|------------------|
| [`Flux.concat`][Flux] / `concatWith` | Subscribe to second only after first completes            | Yes              |
| `Flux.merge` / `mergeWith`           | Subscribe to both immediately, interleave by arrival time | No               |
| `Flux.mergeSequential`               | Subscribe to both immediately, emit in subscription order | Yes              |
| `Flux.zip` / `zipWith`               | Pair items from N publishers by index                     | Yes              |

#### <span style="color:hsl(91,80%,58%)">Error Handling</span>

| Operator        | Behaviour                                                   |
|-----------------|-------------------------------------------------------------|
| `onErrorReturn` | Emit a static fallback value on error, then complete        |
| `onErrorResume` | Switch to a fallback Publisher on error                     |
| `onErrorMap`    | Transform one error type to another                         |
| `retryWhen`     | Resubscribe to upstream on error, with configurable backoff |
| `doOnError`     | Side-effect on error (logging) — does not change the error  |

#### <span style="color:hsl(229,80%,58%)">Lifecycle Hooks</span>

```java
// Used throughout the codebase for logging and side-effects
.doOnSubscribe(sub -> log.info("Subscribed"))
.doOnNext(item   -> log.debug("Item: {}", item))
.doOnError(ex    -> log.error("Error", ex))
.doOnComplete(   () -> log.info("Stream complete"))
.doOnSuccess(v   -> log.info("Mono emitted: {}", v))
```

### <span style="color:hsl(6,80%,58%)">The Subscription Contract</span>

Nothing happens until someone subscribes. This is the single most important mental model shift from imperative programming.

```java
Flux<MovieInfo> pipeline = repository.findAll()
    .filter(m -> m.year() > 2000)
    .map(m -> m.name().toUpperCase());

// pipeline is a DESCRIPTION of work. No DB query has run yet.

pipeline.subscribe(); // NOW the query runs
```

In Spring WebFlux, the framework subscribes on your behalf when you return a [`Mono<T>`][Mono] or [`Flux<T>`][Flux] from a controller method. You almost never call `.subscribe()` directly in application code.

---

<a id="reactor-internals"></a>

<a id="5--internals-reactor-core-38"></a>
## <span style="color:hsl(270,70%,62%)">5. 🔬 <a name="h-05-internals-reactor-core-3-8"><img src="images/icons/heading/README/05-internals-reactor-core-3-8.svg" height="36" align="middle" alt="Internals: Reactor Core 3.8"></a></span>

Read from `reactor-core` 3.8.8 (the version Spring Boot 4.1.2 manages through `reactor-bom` 2025.0.8). The previous
section shows *what* `Mono`/`Flux` do; this one shows *how*: three phases (assembly, subscription, execution), a
request-driven protocol, and a few concurrency tricks that keep operators lock-free.

<a id="reactor-internals-1"></a>

### <span style="color:hsl(20,80%,58%)">5.1 Package map</span>

| Package | Key types | Job |
|---|---|---|
| `org.reactivestreams` (JDK `Flow` equivalent) | `Publisher`, `Subscriber`, `Subscription`, `Processor` | the 4-interface Reactive Streams contract |
| `reactor.core` | `CorePublisher`, `CoreSubscriber`, `Fuseable` (+ `QueueSubscription`, `ConditionalSubscriber`, `ScalarCallable`), `Disposable`, `Scannable` | Reactor's extensions of the contract |
| `reactor.core.publisher` | `Flux` (148 `Flux*` classes), `Mono` (118 `Mono*`), `InternalFluxOperator`, `Operators`, `Sinks`, `Hooks`, `ConnectableFlux` | the operators — one class per operator, e.g. `FluxMap` + `MapSubscriber` |
| `reactor.core.scheduler` | `Schedulers`, `Scheduler`, `Worker`, `ParallelScheduler`, `BoundedElasticScheduler`, `SingleScheduler` | where work runs |
| `reactor.util.concurrent` | `Queues` (`SMALL_BUFFER_SIZE` 256, `XS_BUFFER_SIZE` 32; SPSC/MPSC queues) | the bounded queues behind prefetch |
| `reactor.util.context` | `Context`, `ContextView` | immutable per-subscription key/value map |

<a id="reactor-internals-2"></a>

### <span style="color:hsl(80,80%,50%)">5.2 Design</span>

```mermaid
classDiagram
    direction LR
    class Publisher~T~ {
        <<interface>>
        subscribe(Subscriber)
    }
    class CorePublisher~T~ {
        <<interface>>
        subscribe(CoreSubscriber)
    }
    class Flux~T~ {
        <<abstract>>
        map() filter() flatMap() publishOn() ...
    }
    class InternalFluxOperator~I,O~ {
        #Flux source
        subscribeOrReturn(actual) CoreSubscriber
    }
    class FluxMap~T,R~ {
        Function mapper
    }
    class MapSubscriber~T,R~ {
        CoreSubscriber actual
        Subscription s
        onNext(t) → actual.onNext(mapper.apply(t))
        request(n) → s.request(n)
    }
    class Subscription {
        <<interface>>
        request(long n)
        cancel()
    }
    class CoreSubscriber~T~ {
        <<interface>>
        currentContext() Context
    }
    Publisher <|-- CorePublisher
    CorePublisher <|.. Flux
    Flux <|-- InternalFluxOperator
    InternalFluxOperator <|-- FluxMap
    FluxMap ..> MapSubscriber : creates per subscription
    CoreSubscriber <|.. MapSubscriber
    Subscription <|.. MapSubscriber
    InternalFluxOperator --> Flux : source (upstream)
```

- ***An operator is two objects*** — a `Publisher` that remembers its `source` (built at ***assembly***), and a
  `Subscriber`+`Subscription` pair created per ***subscription*** that sits between upstream and downstream.
  `MapSubscriber` is both: downstream sees it as its `Subscription`, upstream as its `Subscriber`.
- ***A pipeline is a linked list*** — `Flux.range(1,10).filter(…).map(…)` is
  `FluxMap(source = FluxFilter(source = FluxRange))`. Nothing runs until `subscribe()`.

<a id="reactor-internals-3"></a>

### <span style="color:hsl(300,70%,60%)">5.3 Assembly, subscription, execution — sequence</span>

```mermaid
sequenceDiagram
    autonumber
    participant APP as your code
    participant MAP as FluxMap
    participant FIL as FluxFilter
    participant RNG as FluxRange
    participant S as final subscriber

    Note over APP,RNG: 1. assembly — builds objects only
    APP->>MAP: Flux.range(1,10).filter(odd).map(x10)
    Note over APP,S: 2. subscription — travels upstream, wrapping subscribers
    APP->>MAP: subscribe(S)
    MAP->>FIL: subscribe(MapSubscriber(S))
    FIL->>RNG: subscribe(FilterSubscriber(MapSubscriber))
    RNG-->>S: onSubscribe(RangeSubscription) — passed down through each wrapper
    Note over APP,S: 3. execution — demand up, data down
    S->>RNG: request(n) (through MapSubscriber → FilterSubscriber)
    RNG-->>S: onNext(1) → filter → map → onNext(10)
    RNG-->>S: onNext(2) → filtered out → FilterSubscriber requests 1 more upstream
    RNG-->>S: … onComplete()
```

- ***Demand flows up, data flows down*** — a publisher may emit at most what was `request`ed; that is the whole
  backpressure mechanism. `subscribe(lambda)` requests `Long.MAX_VALUE` (unbounded).
- ***Cold by default*** — each `subscribe()` builds a new subscriber chain and re-runs the source (a second HTTP call
  with `WebClient`). `share()`, `publish().autoConnect()`, `cache()` and `Sinks` make it hot.
- ***Context flows up too*** — `contextWrite(ctx)` decorates the subscriber, and operators above it read it via
  `CoreSubscriber.currentContext()` — the reason `contextWrite` must come *below* the code that reads it.

<a id="reactor-internals-4"></a>

### <span style="color:hsl(165,80%,45%)">5.4 Backpressure, prefetch and bounded queues</span>

- ***Prefetch*** — async boundaries (`publishOn`, `flatMap` inner sources, `concatMap`) request a batch up front and
  buffer it in a bounded queue from `Queues`: `flatMap` uses concurrency 256 and inner prefetch 32 by default
  (`Queues.SMALL_BUFFER_SIZE` / `XS_BUFFER_SIZE`, tunable with `reactor.bufferSize.small` / `.x`).
- ***Replenishing*** — after 75 % of a prefetch batch is consumed, the operator requests the next 75 %
  (`Operators.unboundedOrLimit`: `prefetch - (prefetch >> 2)`); `limitRate(n)` exposes the same trick.
- ***When the producer can't slow down*** (hot sources, `Flux.interval`, sinks): pick a strategy explicitly —
  `onBackpressureBuffer(max, overflow)`, `onBackpressureDrop`, `onBackpressureLatest`, or fail with
  `OverflowException`.

<a id="reactor-internals-5"></a>

### <span style="color:hsl(45,80%,50%)">5.5 Threading: schedulers, `publishOn`, `subscribeOn`</span>

| Scheduler | Threads | Use |
|---|---|---|
| `Schedulers.parallel()` | `reactor.schedulers.defaultPoolSize` = CPU count | CPU-bound work |
| `Schedulers.boundedElastic()` | cap `10 × CPU` threads, `100 000` queued tasks per thread, idle TTL 60 s; on Java 21+ virtual threads if `reactor.schedulers.defaultBoundedElasticOnVirtualThreads=true` | wrapping ***blocking*** calls (JDBC, files, legacy clients) |
| `Schedulers.single()` | 1 | serial, low-latency work |
| `Schedulers.immediate()` | caller | no switch |
| Reactor Netty event loop | ~CPU count, owned by the server/client | all WebFlux/WebClient I/O — never block here |

- ***`publishOn(s)`*** changes the thread for everything ***below*** it (signals are re-emitted from a queue on a
  `Worker` of `s`). ***`subscribeOn(s)`*** changes where the ***subscription*** (and therefore the source) starts;
  position in the chain doesn't matter, and only the one closest to the source wins.
- ***No threads of its own*** — without a scheduler operator, signals run on whatever thread called `onNext`
  (Netty's event loop in WebFlux).

<a id="reactor-internals-6"></a>

### <span style="color:hsl(260,60%,65%)">5.6 How operators stay lock-free</span>

- ***Serial signals rule*** (Reactive Streams §1.3) — `onNext` calls must never overlap. Operators that merge
  sources (`flatMap`, `publishOn`, `merge`) serialize with the ***queue-drain*** pattern: each producer enqueues,
  then `if (WIP.getAndIncrement(this) == 0) drain()`; the one thread that won the increment drains for everyone
  (`FluxPublishOn.PublishOnSubscriber`, `AtomicIntegerFieldUpdater WIP`). No locks, no thread is blocked.
- ***Field updaters instead of `AtomicLong` objects*** — `requested`, `wip`, `s` are plain `volatile` fields
  updated through static `Atomic*FieldUpdater`s: one object per operator instead of four.

<a id="reactor-internals-7"></a>

### <span style="color:hsl(120,60%,45%)">5.7 Operator fusion</span>

- ***Macro fusion (assembly time)*** — operators recognize their source and collapse: `Mono.just(x).map(f)` doesn't
  build a full subscriber chain for a scalar (`ScalarCallable`), consecutive `map`s/`filter`s fold where possible.
- ***Micro fusion (subscription time)*** — adjacent operators negotiate a mode through `Fuseable.QueueSubscription`:
  `SYNC` (downstream pulls with `poll()` from the upstream's own queue, no `onNext`), `ASYNC` (upstream signals
  "data available", downstream `poll()`s), `NONE`; `THREAD_BARRIER` vetoes fusion across a thread switch. Fusion
  removes a queue and the per-item `onNext`/`request` overhead between, e.g., `range → map → publishOn`.

<a id="reactor-internals-8"></a>

### <span style="color:hsl(30,80%,55%)">5.8 Sinks (hot sources used for SSE)</span>

| Spec | Subscribers | Buffering |
|---|---|---|
| `Sinks.many().unicast()` | exactly one | buffers until it subscribes |
| `Sinks.many().multicast().onBackpressureBuffer()` | many | buffers for the slowest, up to a limit |
| `Sinks.many().multicast().directBestEffort()` | many | drops for slow subscribers |
| `Sinks.many().replay().latest()` / `.all()` / `.limit(n)` | many | replays history to late subscribers |
| `Sinks.one()`, `Sinks.empty()` | many | a single value / completion |

- ***`tryEmitNext`*** returns an `EmitResult`: `OK`, `FAIL_TERMINATED`, `FAIL_OVERFLOW`, `FAIL_CANCELLED`,
  `FAIL_NON_SERIALIZED` (two threads emitting at once — the sink detects it rather than corrupting state),
  `FAIL_ZERO_SUBSCRIBER`. ***`emitNext(v, handler)`*** retries according to an `EmitFailureHandler`.

<a id="reactor-internals-9"></a>

### <span style="color:hsl(340,70%,60%)">5.9 Debugging assembly</span>

- ***`Hooks.onOperatorDebug()`*** — records a stack trace at every operator ***assembly*** so errors show where the
  failing pipeline was built; expensive, dev only. ***`checkpoint("name")`*** does it for one spot.
- ***`ReactorDebugAgent`*** (`reactor-tools`, used in this repo) — instruments bytecode at load time to get the same
  assembly info cheaply.
- ***`Hooks.enableAutomaticContextPropagation()`*** — bridges Reactor `Context` and `ThreadLocal`s (MDC, tracing)
  through Micrometer `context-propagation`.

<a id="reactor-internals-10"></a>

### <span style="color:hsl(0,70%,60%)">5.10 Design patterns and principles in Reactor</span>

| Pattern / principle | Where | What it buys |
|---|---|---|
| ***Observer / Publish–Subscribe*** (with demand) | `Publisher`/`Subscriber`/`Subscription` | push-based data with pull-based flow control |
| ***Decorator (operator chain)*** | every `InternalFluxOperator` wraps its source; every `*Subscriber` wraps `actual` | composable behaviour, one small class per operator |
| ***Builder / fluent API*** | `Flux`/`Mono` instance methods returning new publishers; `Sinks.many().multicast()…` specs | readable pipelines; immutable intermediate objects |
| ***Lazy evaluation*** | assembly vs subscription | build once, run per subscriber; nothing happens without demand |
| ***Iterator, inverted*** | `poll()` in SYNC fusion vs `onNext` push | the fastest path chosen per pair of operators |
| ***Queue-drain (work-in-progress counter)*** | `WIP` field updaters + `drain()` | serialized, lock-free signal delivery |
| ***Strategy*** | `Scheduler` implementations, `EmitFailureHandler`, overflow strategies, `Queues` suppliers | swap threading and overflow behaviour |
| ***Template Method*** | `InternalFluxOperator.subscribeOrReturn`, `BaseSubscriber.hookOnNext/hookOnError` | subclasses only fill in the per-signal logic |
| ***Null object / singletons*** | `Operators.emptySubscription()`, `Flux.empty()`, `Context.empty()` | no null checks in hot paths |
| ***Immutable context*** | `Context` `put` returns a new instance (`Context0`…`Context5`, `ContextN`) | safe sharing across threads without copying on read |
| ***Hooks (interceptor / AOP-like)*** | `Hooks.onEachOperator`, `onLastOperator`, `onErrorDropped` | cross-cutting instrumentation (debug, metrics, tracing) |
| ***Principles*** | Reactive Streams rules, ***non-blocking*** by contract, ***bounded*** everything (queues, demand), ***no thread ownership*** (schedulers are explicit) | predictable memory and threads under load |

<a id="5-system-architecture"></a>
## <span style="color:hsl(144,80%,58%)">6. 🏗️ <a name="h-06-system-architecture"><img src="images/icons/heading/README/06-system-architecture.svg" height="36" align="middle" alt="System Architecture"></a></span>

### <span style="color:hsl(281,80%,58%)">Runtime Topology</span>

Every external request enters through `spring-reactive-gateway` on port 8765. The gateway is the only component that should be addressed directly by a client; it fans requests out to whichever backend service owns that URL space, and it owns cross-cutting concerns — correlation IDs, JWT validation, rate limiting, circuit breaking — so individual services can stay focused on their own domain logic.

```mermaid
flowchart TB
    Client(["Client"])

    subgraph GW["spring-reactive-gateway — port 8765"]
        direction TB
        RIF["RequestIdWebFilter<br/>(HIGHEST_PRECEDENCE + 1)"]
        JWT["JwtAuthenticationWebFilter<br/>(HIGHEST_PRECEDENCE + 10)"]
        GLF["GlobalLoggingFilter<br/>(HIGHEST_PRECEDENCE)<br/>X-Correlation-Id in/out"]
        RL["RequestRateLimiter<br/>(Redis token bucket,<br/>per-user via X-User-Id)"]
        RT["Route matching<br/>(programmatic + YAML,<br/>+ canary weighted routes)"]
        CB["CircuitBreakerFilter<br/>(Resilience4j, per-route)"]
        FB["FallbackController<br/>/fallback/* → 503"]
    end

    Client -->|HTTP| RIF --> JWT --> GLF --> RL --> RT --> CB
    CB -.->|circuit OPEN| FB

    CB --> Info["spring-reactive-service-info<br/>:8080 — @RestController<br/>MongoDB · Redis cache · Outbox · WebSocket"]
    CB --> Review["spring-reactive-service-review<br/>:8081 — RouterFunction/Handler<br/>MongoDB"]
    CB --> Movies["spring-reactive-service-movies<br/>:8082 — WebClient fan-out<br/>no database"]
    Client -->|"direct, no gateway route"| R2dbc["spring-reactive-service-r2dbc<br/>:8083 — R2DBC<br/>PostgreSQL"]

    Movies -.->|WebClient GET| Info
    Movies -.->|WebClient GET| Review

    Info --> Mongo[("MongoDB :27017")]
    Review --> Mongo
    Info --> Redis[("Redis :6379")]
    R2dbc --> Postgres[("PostgreSQL :5432")]
```

**Filter ordering on the gateway matters.** `RequestIdWebFilter` runs first so every downstream filter and log line can reference a stable request id. `JwtAuthenticationWebFilter` runs next: it drops any `X-User-Id` the client sent, then (skipping `/actuator/**`, `/fallback/**`, `/v1/public/**`) validates the token and, on success, injects `X-User-Id` — which `RateLimiterConfig`'s `userKeyResolver` then uses to bucket rate limits per authenticated user rather than per IP. `GlobalLoggingFilter` wraps the remaining chain to log the full request/response cycle with timing.

### <span style="color:hsl(59,80%,50%)">Request Flow Through the Gateway</span>

The sequence diagram below traces one representative reactive request end to end — `GET /v1/movies/{id}` — from the client, through the gateway's filter chain, into the movies aggregation service, out to two downstream WebClient calls, and back. Every arrow is non-blocking: no participant thread ever sits idle waiting on another.

```mermaid
sequenceDiagram
    autonumber
    participant C as Client
    participant GW as Gateway<br/>(Netty event loop)
    participant MV as service-movies<br/>(MoviesController)
    participant INFO as service-info<br/>(MongoDB reactive)
    participant REV as service-review<br/>(MongoDB reactive)

    C->>GW: GET /v1/movies/abc123
    Note over GW: RequestIdWebFilter stamps X-Request-Id
    Note over GW: JwtAuthenticationWebFilter validates Bearer token
    Note over GW: GlobalLoggingFilter stamps X-Correlation-Id, logs →
    GW->>GW: Route match "movies-service" (/v1/movies/**)<br/>CircuitBreaker state = CLOSED
    GW->>MV: forward GET /v1/movies/42
    par non-blocking fan-out
        MV->>INFO: WebClient GET /v1/movieInfo/42
        INFO->>INFO: reactive Mongo find (non-blocking driver)
        INFO-->>MV: 200 MovieInfo JSON
    and
        MV->>REV: WebClient GET /v1/reviews?movieInfoId=42
        REV->>REV: reactive Mongo find (non-blocking driver)
        REV-->>MV: 200 Review[] JSON
    end
    MV->>MV: flatMap: combine MovieInfo + List#lt;Review#gt; → Movie
    MV-->>GW: 200 Movie JSON
    Note over GW: GlobalLoggingFilter logs ← 200, adds X-Correlation-Id
    GW-->>C: 200 Movie JSON
```

Note that the two downstream calls in `MoviesController` are shown here as concurrent (`par`) — this is what a [`Mono.zip`][Mono]-based rewrite would achieve. The actual shipped implementation issues the review call inside a `flatMap` after the movie-info call resolves (sequential fan-out); see [Module 4](#module-4-spring-reactive-service-movies) for the exact code and the parallel alternative.

---

<a id="6-module-breakdown"></a>
## <span style="color:hsl(196,80%,58%)">7. 🏗️ <a name="h-07-module-breakdown"><img src="images/icons/heading/README/07-module-breakdown.svg" height="36" align="middle" alt="Module Breakdown"></a></span>

### <span style="color:hsl(334,80%,58%)">Module 1: `non-spring-reactive-reactor-core`</span>

**Purpose:** Learn raw Reactor operators with zero Spring context. All tests run synchronously using [`StepVerifier`][StepVerifier] — no application server, no DI, no database.

**Key classes:**

<ul>

- `FluxFlow` — 9 operators: `map`, `filter`, `flatMap`, `concatMap`, `transform`, `defaultIfEmpty`, `switchIfEmpty`, with and without `delayElements`
- `MonoFlow` — `map`, `flatMap`, `flatMapMany`, `defaultIfEmpty`, `switchIfEmpty`
- `CombineMonoFlux` — stream combination: `concat`, `concatWith`, `merge`, `mergeWith`, `mergeSequential`, `zip`, `zipWith` on both Mono and Flux

</ul>

**Critical lesson:** `flatMap` with `delayElements` produces interleaved (non-ordered) output because it subscribes to all inner publishers concurrently. `concatMap` preserves order because it subscribes to inner publishers one at a time.

```
flatMap(name → split chars + random delay):
  "Himansu" + "Nayak" → H N A I Y M A A N K S U  (order depends on timing)

concatMap(name → split chars + random delay):
  "Himansu" + "Nayak" → H I M A N S U N A Y A K  (Himansu always first)
```

---

### <span style="color:hsl(111,80%,58%)">Module 2: `spring-reactive-service-info`</span>

**Purpose:** A full CRUD reactive REST service with MongoDB persistence, field-level validation, global exception handling, and SSE streaming.

**Architecture style:** Annotation-based [`@RestController`][RestController] implementing a [`@RequestMapping`][RequestMapping] interface (`MovieInfoApi`). The interface owns all annotations; the controller is a pure implementation class.

**Domain:** `MovieInfoDocument` — a Java record annotated with [`@Document`][Document] (MongoDB) and Bean Validation constraints:
```java
@Document
public record MovieInfoDocument(
    @Id String movieInfoId,
    @NotBlank String name,
    @NotNull @Positive Integer year,
    @NotNull List<@NotBlank String> cast,
    LocalDate releaseDate
) {}
```

**Port:** 8080

**Filtering:** `GET /v1/movieInfos?year=2023` and `GET /v1/movieInfos?name=Batman` are implemented by reading `@RequestParam Map<String, String> filterCriteria`. The key type must be [`String`][String] — Spring cannot auto-convert string query-param keys to enum types, so [`Map<EnumType, String>`][Map] always arrives empty.

**SSE Stream:** `GET /v1/movieInfo/stream` returns real `text/event-stream` frames ([`ServerSentEvent<MovieInfoDocument>`][ServerSentEvent] with `id`/`event`/`data`), not raw JSON. A [`Sinks.Many<MovieInfoDocument>`][Sinks] configured as `replay().all()` means new SSE subscribers receive ALL past events (full replay) then live events. See [§11](#10-server-sent-events-and-sinks) for the wire-format detail and how it differs from the review service's NDJSON stream.

**Additional endpoints not shown above:** `POST /v1/movieInfo/batch` accepts a streaming [`Flux<MovieInfoDocument>`][Flux] request body for memory-efficient bulk inserts; `GET /v1/movieInfo/tailable` streams newly-inserted documents in real time via a MongoDB **tailable cursor** against a capped collection ([`@Tailable`][Tailable] on `MovieInfoRepository.findWithTailableCursorBy()`) — a different real-time mechanism from the `Sinks`-based SSE stream, driven by the database itself rather than an in-process sink; `GET /v1/movieInfo/summary` and `GET /v1/movieInfo/{id}/summary` return the `MovieSummary` projection described above; and `GET /v1/flux`, `/v1/mono`, `/v1/stream` are minimal `Flux`/[`Mono`][Mono]/infinite-`Flux.interval` demo endpoints kept from the original "hello reactive world" exercise.

**Caveat:** `MovieInfoCacheService` (the Redis cache-aside component described in [§16](#15-reactive-caching-with-redis)) is a standalone [`@Service`][Service] — nothing in `MovieInfoController` or `MovieInfoServiceImpl` currently calls it, so reads always go straight to MongoDB. It demonstrates the cache-aside pattern in isolation, ready to be wired into `getMovieById`/`getAllMovies` as a follow-up exercise, but as shipped it is not yet on the live read path.

The info service is the most feature-dense module in the repo — beyond basic CRUD it also demonstrates four additional reactive patterns, each covered in depth in its own section later in this document:

<ul>

- **Reactive caching (cache-aside) with Redis** — `cache/MovieInfoCacheService` wraps a [`ReactiveRedisTemplate<String, MovieInfoDocument>`][ReactiveRedisTemplate] and implements a non-blocking cache-aside pattern (`get` → on miss, `loader` → `set` with a 10-minute TTL). See [§16](#15-reactive-caching-with-redis).
- **Transactional Outbox pattern** — `outbox/OutboxService`, `OutboxEvent`, and `OutboxRepository` persist domain events as `PENDING` and relay them on a [`@Scheduled`][Scheduled] fixed-delay loop, avoiding the dual-write problem between the database and a message broker. See [§17](#16-transactional-outbox-pattern).
- **Reactive WebSocket** — `websocket/MovieInfoWebSocketHandler` implements [`WebSocketHandler`][WebSocketHandler] directly (not SSE) using a multicast `Sinks.Many<String>` to broadcast every inbound client message to all connected sessions. See [§18](#17-reactive-websocket).
- **MongoDB field projections** — `projection/MovieInfoProjectionRepository` uses [`@Query(fields = ...)`][Query] to return a slim `MovieSummary` record instead of the full `MovieInfoDocument`, a lightweight CQRS-style read model for list views.
- **Reactor Context → MDC bridging** — `util/ReactiveLogger` shows the correct (and only safe) way to get correlation data into SLF4J's `MDC` from a reactive pipeline: read it out of `Mono.deferContextual`, `MDC.put` synchronously, log, then `MDC.remove` in the same synchronous block — never leaving it set across a thread hop.

</ul>

---

### <span style="color:hsl(249,80%,58%)">Module 3: `spring-reactive-service-review`</span>

**Purpose:** A reactive review service demonstrating the **functional router/handler** style of WebFlux routing, as an explicit contrast to the annotation-based style in the info service.

**Architecture style:** Functional — [`RouterFunction<ServerResponse>`][RouterFunction] (defines routes) + `ReviewHandler` (handles requests). There are no [`@Controller`][Controller] or [`@RequestMapping`][RequestMapping] annotations anywhere on handler methods.

```java
// Router — only defines the URL structure and HTTP verbs
@Bean
public RouterFunction<ServerResponse> reviewRouterFunction() {
    return route()
        .nest(path("/v1/reviews"), builder -> builder
            .POST("",         reviewHandler::addReview)
            .GET("",          reviewHandler::getReviews)
            .PUT("/{reviewId}", reviewHandler::upsertReview)
            .DELETE("/{reviewId}", reviewHandler::deleteReview)
            .GET("/stream",   reviewHandler::getReviewsStream))
        .build();
}

// Handler — reads request, writes response — pure application logic
public Mono<ServerResponse> addReview(ServerRequest request) {
    return request.bodyToMono(ReviewDocument.class)
        .doOnNext(reviewValidator::validate)
        .flatMap(reviewRepository::save)
        .doOnNext(reviewInfoSinks::tryEmitNext)
        .flatMap(ServerResponse.status(HttpStatus.CREATED)::bodyValue);
}
```

**Port:** 8081

**SSE:** [`Sinks.many().replay().latest()`][Sinks] — new subscribers only get the most recent event, not the full history.

**Validation:** Manual `ReviewValidator` instead of [`@Valid`][Valid], because [`ServerRequest.bodyToMono`][ServerRequest] does not trigger Bean Validation automatically in functional routing. The validator throws `ReviewDataException` which the `GlobalExceptionHandler` converts to 400.

---

### <span style="color:hsl(26,80%,58%)">Module 4: `spring-reactive-service-movies`</span>

**Purpose:** A pure aggregation service with NO database. Its only job is to make two non-blocking HTTP calls to the info and review services and combine their results into a single `Movie` response.

**Pattern:** Reactive fan-out using `flatMap`:
```java
movieInfoClient.retrieveMovieInfo(movieId)   // Mono<MovieInfo>
    .flatMap(movieInfo ->
        reviewClient.retrieveReviews(movieId)   // Flux<Review>
            .collectList()                       // Mono<List<Review>>
            .map(reviews -> new Movie(movieInfo, reviews))
    )
```

Note: This is sequential fan-out (reviews fetched after movie info arrives). A true parallel fan-out where both calls start simultaneously uses [`Mono.zip`][Mono]:
```java
// Parallel alternative — both HTTP calls fire at the same time
Mono.zip(
    movieInfoClient.retrieveMovieInfo(movieId),
    reviewClient.retrieveReviews(movieId).collectList()
).map(tuple -> new Movie(tuple.getT1(), tuple.getT2()))
```

**Port:** 8082

**Error handling in WebClient:**

<ul>

- `onStatus(4xx)` → typed `MoviesInfoClientException` / `ReviewsClientException`
- `onStatus(5xx)` → `MoviesInfoServerException` / `ReviewsServerException`
- `retryWhen(Retry.backoff(3, 1s).filter(MoviesInfoServerException))` — retry only server errors with exponential backoff (1s, 2s, 4s); give up after 3 attempts

</ul>

---

### <span style="color:hsl(164,80%,58%)">Module 5: `spring-reactive-service-r2dbc`</span>

**Purpose:** A CRUD service for a `Genre` entity backed by **PostgreSQL via R2DBC** — the reactive counterpart to the MongoDB modules. It exists specifically to contrast a reactive *relational* database driver against the reactive *document* drivers used elsewhere in the project, including how reactive transactions work when there is no shared-connection-per-thread assumption to lean on.

**Domain:** `Genre` — a Java record mapped with [`@Table`][Table]/[`@Id`][Id] (Spring Data R2DBC, not JPA):
```java
@Table("genres")
public record Genre(
    @Id Long id,
    @NotBlank(message = "Genre.name cannot be blank") String name,
    String description,
    @CreatedDate LocalDateTime createdAt
) {
    public static Genre of(String name, String description) {
        return new Genre(null, name, description, null);
    }
}
```

**Port:** 8083

**Repository:** `GenreRepository extends ReactiveCrudRepository<Genre, Long>` adds a derived query (`findByNameContainingIgnoreCase`) and a custom [`@Query`][Query (org.springframework.data.r2dbc.repository)]-annotated SQL method:
```java
@Query("SELECT * FROM genres WHERE created_at > NOW() - INTERVAL '1 day' ORDER BY created_at DESC")
Flux<Genre> findRecentGenres();
```
Unlike JPA/JDBC, R2DBC's `@Query` executes over the reactive PostgreSQL wire protocol (`r2dbc-postgresql`) — the query never blocks a thread waiting for the result set.

**Reactive transactions:** `GenreService` is constructed with a [`TransactionalOperator`][TransactionalOperator] and wraps writes explicitly, e.g. `txOperator.transactional(repository.save(genre))`. This is the reactive equivalent of [`@Transactional`][Transactional] — imperative `@Transactional` relies on a [`ThreadLocal`][ThreadLocal]-bound connection, which does not exist in a reactive pipeline where execution hops schedulers. `TransactionalOperator.transactional(...)` instead threads the transaction context through the Reactor [`Context`][Context], and rolls back automatically if the wrapped [`Mono`][Mono]/[`Flux`][Flux] emits an error.

**Bulk insert:** `createBatch(List<Genre>)` calls `repository.saveAll(Flux.fromIterable(genres))` inside the same `TransactionalOperator` — the whole batch commits or rolls back as one unit, and because the input is a `Flux` rather than a materialized list internally, it composes naturally with a streaming request body if the controller were changed to accept NDJSON.

**Auditing:** [`@EnableR2dbcAuditing`][EnableR2dbcAuditing] (in `R2dbcConfig`) automatically populates the [`@CreatedDate`][CreatedDate] field on insert — no manual timestamping in service code.

**Endpoints:** `GET /v1/genres`, `GET /v1/genres/{id}`, `GET /v1/genres/search?name=`, `POST /v1/genres`, `POST /v1/genres/batch`, `PUT /v1/genres/{id}`, `DELETE /v1/genres/{id}`.

---

### <span style="color:hsl(301,80%,58%)">Module 6: `spring-reactive-gateway`</span>

**Purpose:** The single entry point for all external traffic. Routes all calls to the correct backend service, enforces circuit breakers, validates JWTs, rate-limits per user via Redis, adds correlation and request IDs, applies request/response enrichment filters, supports canary/weighted routing, and exposes a Gateway-aware Actuator endpoint.

**Port:** 8765

All client applications should target `http://localhost:8765` instead of individual service ports.

**Filter chain (in execution order):**

| Order                     | Filter                                                                            | Responsibility                                                                                                                                                                                                                                               |
|---------------------------|-----------------------------------------------------------------------------------|--------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------|
| `HIGHEST_PRECEDENCE + 1`  | `RequestIdWebFilter`                                                              | Honours an inbound `X-Request-Id` or mints a UUID; writes it into Reactor [`Context`][Context] for downstream operators, not just the header                                                                                                                 |
| `HIGHEST_PRECEDENCE`      | `GlobalLoggingFilter`                                                             | Generates/propagates `X-Correlation-Id`; logs `→`/`←` request and response lines with timing                                                                                                                                                                 |
| `HIGHEST_PRECEDENCE + 10` | `JwtAuthenticationWebFilter`                                                      | Validates the `Bearer` JWT (via `jjwt`) on every path except `/actuator/**`, `/fallback/**`, `/v1/public/**`; injects `X-User-Id` from the token's subject claim so downstream services trust the caller identity without re-validating the token themselves |
| route-level               | `RequestRateLimiter` (default-filter, all routes)                                 | Redis-backed token bucket (`replenishRate: 10`, `burstCapacity: 20`) keyed by `userKeyResolver` — prefers `X-User-Id` (set by the JWT filter) and falls back to the caller's remote IP for public/unauthenticated routes                                     |
| route-level               | `PreFilter` / `PostFilter` (named [`GatewayFilterFactory`][GatewayFilterFactory]) | Stamp `X-Gateway-Version` and compute `X-Response-Time-Ms` on selected YAML routes                                                                                                                                                                           |
| route-level               | `circuitBreaker` (Resilience4j)                                                   | Per-route circuit breaking with a `forward:/fallback/{service}` fallback URI                                                                                                                                                                                 |

**JWT validation (`JwtAuthenticationWebFilter` + `TokenUtil`):** rejects requests with a missing/malformed `Authorization` header or an invalid/expired token with `401 Unauthorized` *before* the request reaches route matching — auth failures never count against a circuit breaker or reach a backend service.

**Rate limiting (`RateLimiterConfig`):** the `userKeyResolver` bean resolves the rate-limit bucket key reactively:
```java
@Bean
public KeyResolver userKeyResolver() {
    return exchange -> Mono.justOrEmpty(
            exchange.getRequest().getHeaders().getFirst("X-User-Id"))
            .switchIfEmpty(Mono.just(
                    exchange.getRequest().getRemoteAddress().getAddress().getHostAddress()));
}
```
Because JWT validation runs before rate limiting in the filter chain, authenticated callers get a stable per-user bucket instead of sharing a bucket by IP (which would unfairly throttle everyone behind the same NAT/proxy).

**Canary / weighted routing:** the opt-in `canary` profile of `application.yml` defines two routes sharing a `Weight` group — 80% of `/v1/movieInfo/**` traffic stays on the stable route (port 8080) and 20% is routed to a canary v2 instance (`services.info-url-v2`, port 8090 by default) with an `X-Canary: true` header added, letting a new version absorb a fraction of production traffic without a separate gateway deployment.

---

<a id="7-technology-stack"></a>
## <span style="color:hsl(79,80%,58%)">8. 🧰 <a name="h-08-technology-stack"><img src="images/icons/heading/README/08-technology-stack.svg" height="36" align="middle" alt="Technology Stack"></a></span>

| Technology                   | Version                      | Role                                                                                                                 |
|------------------------------|------------------------------|----------------------------------------------------------------------------------------------------------------------|
| Java                         | 27                           | Runtime — records, sealed types, pattern matching                                                                    |
| Spring Boot                  | 4.1.2                        | Auto-configuration, embedded Netty, Actuator (from the `super-pom` 1.2.0 parent, as of 2026)                         |
| Spring Framework / WebFlux   | 7.0.10 (via Boot 4.1.2)      | Reactive web framework on Project Reactor                                                                            |
| Project Reactor              | 3.8.8 (via Boot)             | Mono, Flux, Sinks, Schedulers                                                                                        |
| Spring Cloud                 | 2025.1.4 (via learning-bom)  | BOM for `spring-cloud-starter-gateway-server-webflux` (5.0.4) and `spring-cloud-starter-circuitbreaker-reactor-resilience4j` |
| Spring Data Reactive MongoDB | via Boot                     | Non-blocking MongoDB driver (info + review services)                                                                 |
| Spring Data R2DBC            | via Boot                     | Non-blocking relational driver (r2dbc service)                                                                       |
| `r2dbc-postgresql`           | via Boot                     | Reactive PostgreSQL wire-protocol driver                                                                             |
| MongoDB                      | 8.0 (Docker / Testcontainers); driver 5.8 | Document database for info and review services                                                          |
| PostgreSQL                   | 19beta3 (Docker) / 18 (Testcontainers) | Relational database for the r2dbc service                                                                  |
| Redis                        | 8 (Docker)                   | Reactive cache-aside store (info service) + Gateway `RequestRateLimiter` token bucket                                |
| `jjwt` (api/impl/jackson)    | 0.13.0                       | JWT issuing/validation for the gateway's `JwtAuthenticationWebFilter`                                                |
| Resilience4j                 | 2.3.0 (via Spring Cloud)     | Circuit breaker, time limiter, bulkhead (gateway)                                                                    |
| Micrometer + Prometheus      | via Boot                     | Metrics collection and scraping                                                                                      |
| WireMock                     | 3.x `org.wiremock:wiremock-standalone` (via Spring Cloud) | HTTP stub server for movies service integration tests                                  |
| Testcontainers               | 2.0.5 (via learning-bom)     | Real MongoDB / PostgreSQL in integration tests via Docker                                                            |
| AssertJ                      | via Boot                     | Fluent assertions in tests                                                                                           |
| StepVerifier                 | via reactor-test             | Reactive stream assertion DSL                                                                                        |
| Maven                        | 3.9.x                        | Multi-module build                                                                                                   |

---

<a id="8-design-patterns-in-use"></a>
## <span style="color:hsl(216,80%,58%)">9. 🏗️ <a name="h-09-design-patterns-in-use"><img src="images/icons/heading/README/09-design-patterns-in-use.svg" height="36" align="middle" alt="Design Patterns in Use"></a></span>

### <span style="color:hsl(354,80%,58%)">Publisher–Subscriber</span>

The foundational pattern. Every Reactor pipeline is a publisher chain. The framework (Spring WebFlux) is the subscriber. Application code only assembles the pipeline — it never explicitly subscribes.

### <span style="color:hsl(131,80%,58%)">Interface Segregation for Controllers</span>

The info service defines a `MovieInfoApi` interface with all [`@RequestMapping`][RequestMapping] annotations. The `MovieInfoController` implements it with zero Spring annotations of its own. This separates the HTTP contract (interface) from the implementation, making it possible to unit-test the controller logic with a mock `MovieInfoService` without any web context.

```java
// Contract
public interface MovieInfoApi {
    @GetMapping("/v1/movieInfos")
    Flux<MovieInfoDocument> getAllMovieInfos(@RequestParam Map<String, String> filterCriteria);
}

// Implementation — no Spring web annotations needed here
@RestController
public class MovieInfoController implements MovieInfoApi {
    public Flux<MovieInfoDocument> getAllMovieInfos(Map<String, String> filterCriteria) {
        // ... service delegation ...
    }
}
```

### <span style="color:hsl(269,80%,58%)">Functional Router/Handler (Command Pattern Variant)</span>

The review service uses WebFlux's functional routing DSL. The [`RouterFunction`][RouterFunction] is a pure function `(ServerRequest) → Optional<HandlerFunction>`. The `ReviewHandler` contains all business logic. This style is more composable and testable than annotation scanning — you can unit-test the handler by passing a [`MockServerRequest`][MockServerRequest] directly.

### <span style="color:hsl(46,80%,50%)">Sinks — Reactive Event Bus</span>

[`Sinks.Many<T>`][Sinks] acts as a programmatic event bus. Application code calls `sink.tryEmitNext(item)` from anywhere (typically in a `.doOnNext` side-effect); the sink's `asFlux()` provides the hot publisher that SSE connections subscribe to.

```
POST /v1/movieInfo
  → controller saves to MongoDB
  → doOnNext: movieInfoSinks.tryEmitNext(saved)       ← event published
                    │
                    ▼
  All active GET /v1/movieInfo/stream subscribers receive the new document
```

### <span style="color:hsl(184,80%,58%)">Circuit Breaker (Stability Pattern)</span>

Wraps outbound calls from the gateway to backend services. When a backend fails repeatedly, the circuit opens and requests fail fast with a 503 fallback instead of waiting for timeout. The circuit transitions: `CLOSED → OPEN → HALF_OPEN → CLOSED` automatically.

```
CLOSED    — all requests forwarded; failures counted toward threshold
OPEN      — all requests short-circuit to fallback; no downstream calls made
HALF_OPEN — limited test calls forwarded to check if backend recovered
```

### <span style="color:hsl(321,80%,58%)">Retry with Exponential Backoff</span>

The movies service retries failed calls to the info service up to 3 times with exponential backoff (1s, 2s, 4s). Retries only trigger on server errors — not client errors, because retrying a 400 Bad Request will always return 400.

```java
.retryWhen(Retry.backoff(3, Duration.ofSeconds(1))
    .filter(ex -> ex instanceof MoviesInfoServerException)
    .onRetryExhaustedThrow((spec, signal) -> signal.failure()))
```

### <span style="color:hsl(99,80%,58%)">Filter Chain (Chain of Responsibility)</span>

The gateway applies filters in strict order. Each filter calls `chain.filter(exchange)` to pass control to the next. Filters can act before (pre) or after (post) the downstream call using `.then()` or `doOnSuccess`.

```
Request:  GlobalLoggingFilter → CircuitBreakerFilter → PreFilter → DOWNSTREAM
Response:                  GlobalLoggingFilter.doOnSuccess ← PostFilter ← DOWNSTREAM
```

### <span style="color:hsl(236,80%,58%)">Hybrid Route Definition</span>

Routes are split across two mechanisms:

<ul>

- **Programmatic** (`GatewayRoutesConfig.java`) for routes requiring type-safe filter config (circuit breakers, typed retry)
- **Declarative YAML** (`application.yml`) for simpler SSE stream routes where named [`GatewayFilterFactory`][GatewayFilterFactory] beans are sufficient

</ul>

Both sets of routes are merged by Spring Cloud Gateway at startup.

---

<a id="9-spring-webflux-deep-dive"></a>
## <span style="color:hsl(14,80%,58%)">10. 🧵 <a name="h-10-spring-webflux-deep-dive"><img src="images/icons/heading/README/10-spring-webflux-deep-dive.svg" height="36" align="middle" alt="Spring WebFlux Deep Dive"></a></span>

### <span style="color:hsl(151,80%,58%)">The Two Programming Models</span>

WebFlux offers two distinct ways to write HTTP endpoints:

#### <span style="color:hsl(289,80%,58%)">Annotation-based (info service)</span>

Identical surface-level API to Spring MVC: [`@RestController`][RestController], [`@GetMapping`][GetMapping], [`@RequestBody`][RequestBody], [`@PathVariable`][PathVariable]. The difference is that return types are [`Mono<T>`][Mono] or [`Flux<T>`][Flux] instead of `T` or [`List<T>`][List].

```java
@GetMapping("/v1/movieInfo/{id}")
public Mono<ResponseEntity<MovieInfoDocument>> getMovieInfo(@PathVariable String id) {
    return movieInfoService.getMovieById(id)
        .map(doc -> ResponseEntity.ok().body(doc))
        .switchIfEmpty(Mono.just(ResponseEntity.notFound().build()));
}
```

Spring WebFlux subscribes to the returned `Mono` and sends the response when it completes. The thread that received the HTTP request is released immediately — it does not wait for the DB response.

#### <span style="color:hsl(66,80%,50%)">Functional (review service)</span>

Routes and handlers are Spring beans, not scanned classes. Routes are composed programmatically. This style is preferred when you need complex route composition, conditional routing, or want to test the routing logic in isolation.

```java
// Router — pure routing logic, no business code
route()
    .nest(path("/v1/reviews"), b -> b
        .POST("",      handler::addReview)
        .GET("/{id}",  handler::getReviews)
        .DELETE("/{id}", handler::deleteReview))
    .build();

// Handler — reads request, returns Mono<ServerResponse>
public Mono<ServerResponse> addReview(ServerRequest req) {
    return req.bodyToMono(ReviewDocument.class)
        .flatMap(repository::save)
        .flatMap(ServerResponse.status(CREATED)::bodyValue);
}
```

### <span style="color:hsl(204,80%,58%)">The Event Loop — How Netty Handles Concurrency</span>

WebFlux runs on Netty, an NIO event-loop server. Netty creates one thread per CPU core (the "event loop group"). All I/O happens on these threads asynchronously.

When an HTTP request arrives:
1. A Netty event-loop thread reads the bytes and builds the [`ServerHttpRequest`][ServerHttpRequest]
2. WebFlux assembles your Reactor pipeline (no I/O yet — this is just pipeline construction)
3. The pipeline's I/O operations (DB reads, WebClient calls) register callbacks with the OS (epoll/kqueue)
4. The event-loop thread is freed immediately to handle the next request
5. When the OS signals data is ready, a callback fires on whichever event-loop thread is free
6. The response bytes are written and the connection completes

**Critical rule:** Never block on an event-loop thread. Calling [`Thread.sleep()`][Thread], a blocking JDBC query, or [`Mono.block()`][Mono] inside a reactive pipeline starves all other requests sharing that thread.

### <span style="color:hsl(341,80%,58%)">Schedulers — Switching Thread Contexts</span>

When you must do blocking work inside a reactive pipeline (e.g., calling a legacy blocking library), you explicitly switch to a separate thread pool:

```java
Mono.fromCallable(() -> legacyBlockingService.call())
    .subscribeOn(Schedulers.boundedElastic()) // runs on dedicated blocking thread pool
    .flatMap(result -> reactiveRepository.save(result)); // back on event loop
```

[`Schedulers.boundedElastic()`][Schedulers] is a thread pool designed for blocking I/O — it grows to handle demand and shrinks when idle, but its threads are separate from the Netty event loops.

---

<a id="10-server-sent-events-and-sinks"></a>
## <span style="color:hsl(119,80%,58%)">11. 🔹 <a name="h-11-server-sent-events-and-sinks"><img src="images/icons/heading/README/11-server-sent-events-and-sinks.svg" height="36" align="middle" alt="Server-Sent Events and Sinks"></a></span>

### <span style="color:hsl(256,80%,58%)">What is SSE?</span>

Server-Sent Events (SSE) is an HTTP/1.1 protocol where the server sends a stream of `text/event-stream` or `application/x-ndjson` messages over a single persistent HTTP connection. The client receives each event as it arrives. Unlike WebSocket, SSE is unidirectional (server → client only) and uses plain HTTP — no upgrade handshake needed.

### <span style="color:hsl(34,80%,58%)">How This Project Implements SSE</span>

Both the info and review services use [`Sinks.Many<T>`][Sinks] as the SSE event source. Each service has one in-memory sink; SSE subscribers receive events from that sink.

**Info service** — `replay().all()`, real SSE framing via [`ServerSentEvent<T>`][ServerSentEvent]:
```java
private final Sinks.Many<MovieInfoDocument> movieInfoSinks = Sinks.many().replay().all();

// On every successful create:
movieInfoSinks.tryEmitNext(saved);

// SSE endpoint — new subscriber gets ALL past events then live events,
// wrapped as proper text/event-stream frames (id / event / data), not raw JSON:
@GetMapping(value = "/movieInfo/stream", produces = MediaType.TEXT_EVENT_STREAM_VALUE)
public Flux<ServerSentEvent<MovieInfoDocument>> getMovieInfoStream() {
    return movieInfoSinks.asFlux()
        .map(doc -> ServerSentEvent.<MovieInfoDocument>builder()
            .id(doc.movieInfoId())
            .event("movie-info")
            .data(doc)
            .build());
}
```
Unlike the review service below, the info service emits genuine `text/event-stream` output — each frame carries an `id:`, `event:`, and `data:` line per the SSE wire format — rather than newline-delimited JSON. A browser `EventSource` can consume `getMovieInfoStream()` directly and dispatch on the `movie-info` event name; `curl -N` still works too, since SSE is just chunked plain-text HTTP under the hood.

**Review service** — `replay().latest()`:
```java
private final Sinks.Many<ReviewDocument> reviewInfoSinks = Sinks.many().replay().latest();

// SSE endpoint returns application/x-ndjson:
public Mono<ServerResponse> getReviewsStream(ServerRequest request) {
    return ServerResponse.ok()
        .contentType(MediaType.APPLICATION_NDJSON)
        .body(reviewInfoSinks.asFlux(), ReviewDocument.class);
}
```

### <span style="color:hsl(171,80%,58%)">Sink Strategies Compared</span>

| Strategy                             | New subscriber receives      | Use case                                       |
|--------------------------------------|------------------------------|------------------------------------------------|
| `replay().all()`                     | All past events + live       | Audit log, event sourcing, full history needed |
| `replay().latest()`                  | Most recent event + live     | Live dashboard, current state                  |
| `replay().limit(n)`                  | Last N events + live         | Sliding window display                         |
| `multicast().onBackpressureBuffer()` | Only live events             | Real-time notifications                        |
| `unicast()`                          | Only live, single subscriber | Internal pipeline handoff                      |

### <span style="color:hsl(309,80%,58%)">Why SSE Routes Have No Circuit Breaker</span>

SSE routes (`/v1/movieInfo/stream`, `/v1/reviews/stream`) are in YAML without circuit breakers deliberately. A circuit breaker on a streaming connection would be wrong: once a long-lived SSE connection is established, interrupting it mid-stream would break the client's event processing state. Circuit breakers are designed for short request-response cycles, not persistent streams.

Both routes carry `order: -2`. The programmatic `/v1/movieInfo/**` and `/v1/reviews/**` routes (order 0) match the stream paths too, and between overlapping routes the lower order wins; without it the streams would fall through to the CB-guarded routes. `GatewayConfigurationTest` checks which route each path resolves to.

---

<a id="11-webclient--reactive-http"></a>
## <span style="color:hsl(86,80%,58%)">12. 🧵 <a name="h-12-webclient-reactive-http"><img src="images/icons/heading/README/12-webclient-reactive-http.svg" height="36" align="middle" alt="WebClient — Reactive HTTP"></a></span>

[`WebClient`][WebClient] is the reactive replacement for [`RestTemplate`][RestTemplate]. Every method in the fluent API returns a [`Mono`][Mono] or [`Flux`][Flux] — the HTTP call does not start until subscription.

### <span style="color:hsl(224,80%,58%)">Building a Request</span>

```java
webClient
    .get()
    .uri(movieInfoUrl + "/{id}", movieId)         // URI template
    .retrieve()                                    // switch to response handling
    .onStatus(HttpStatusCode::is4xxClientError, response -> {
        if (response.statusCode().equals(HttpStatus.NOT_FOUND)) {
            return Mono.error(new MoviesInfoClientException("Not found: " + movieId, 404));
        }
        return response.bodyToMono(String.class)
            .flatMap(body -> Mono.error(new MoviesInfoClientException(body, response.statusCode().value())));
    })
    .onStatus(HttpStatusCode::is5xxServerError, response ->
        response.bodyToMono(String.class)
            .flatMap(body -> Mono.error(new MoviesInfoServerException("Server error: " + body)))
    )
    .bodyToMono(MovieInfo.class)
    .retryWhen(Retry.backoff(3, Duration.ofSeconds(1))
        .filter(ex -> ex instanceof MoviesInfoServerException))
    .log();
```

### <span style="color:hsl(1,80%,58%)">Why `onStatus` Instead of Catching Exceptions Downstream</span>

`retrieve()` throws [`WebClientResponseException`][WebClientResponseException] for 4xx/5xx by default. `onStatus` intercepts specific status ranges before the body is deserialized and maps them to domain-specific typed exceptions. Downstream code can then `filter` retries by exception type and provide specific error messages to callers.

### <span style="color:hsl(139,80%,58%)">Retry Logic</span>

```
Call 1 fails (5xx) → wait 1s → Call 2 fails → wait 2s → Call 3 fails → wait 4s → Call 4 fails → throw
```

Only `MoviesInfoServerException` (5xx) triggers retry. `MoviesInfoClientException` (4xx) does not retry because the client sent a bad request — retrying won't help.

### <span style="color:hsl(276,80%,58%)">Gateway-Level HTTP Client Configuration</span>

The gateway's Netty HTTP client is configured in `application.yml`:

```yaml
spring:
  cloud:
    gateway:
      server:
        webflux:
          httpclient:
            wiretap: true          # logs every byte at Netty wire level
            connect-timeout: 1000  # ms — TCP handshake timeout to downstream
            response-timeout: 5s   # time until the downstream response starts; SSE bodies may idle longer
```

Spring Cloud Gateway 5 (Spring Cloud 2025.1) reads its WebFlux server settings only under `spring.cloud.gateway.server.webflux`. The pre-4.3 keys directly under `spring.cloud.gateway` are silently ignored, which switches off every YAML route, default filter (including the rate limiter), CORS rule and timeout above.

To see wiretap logs: set `logging.level.reactor.netty: DEBUG` in `application.yml`. This produces extremely verbose output — disable in production.

---

<a id="12-spring-cloud-gateway"></a>
## <span style="color:hsl(54,80%,50%)">13. ☁️ <a name="h-13-spring-cloud-gateway"><img src="images/icons/heading/README/13-spring-cloud-gateway.svg" height="36" align="middle" alt="Spring Cloud Gateway"></a></span>

### <span style="color:hsl(191,80%,58%)">What the Gateway Does</span>

Spring Cloud Gateway is a reactive API gateway built on WebFlux + Netty. Its responsibilities:

1. **Route** — match incoming requests to a downstream service based on predicates
2. **Filter** — modify requests before forwarding and responses before returning
3. **Protect** — circuit breakers, rate limiting, authentication at the edge
4. **Observe** — correlation IDs, access logging, metrics

### <span style="color:hsl(329,80%,58%)">Route Matching</span>

A route is a triple: `(predicate, filters, target URI)`.

```
Incoming request → does predicate match? → YES → apply filters → forward to URI
                                         → NO  → try next route (in priority order)
```

Predicates compose:
```yaml
predicates:
  - Path=/v1/movieInfo/**     # path matches
  - Method=GET,POST           # AND method is GET or POST
  - Header=X-Version, \d+     # AND header X-Version is numeric
```

### <span style="color:hsl(106,80%,58%)">Two Route Definition Styles</span>

#### <span style="color:hsl(244,80%,58%)">Programmatic (`RouteLocatorBuilder`) — for REST API routes with circuit breakers</span>

```java
builder.routes()
    .route("movie-info-service", r -> r
        .path("/v1/movieInfo/**")
        .filters(f -> f
            .addRequestHeader("X-Gateway-Source", "spring-reactive-gateway")
            .circuitBreaker(c -> c
                .setName("movieInfoCB")
                .setFallbackUri("forward:/fallback/movieInfo"))
            .retry(config -> config
                .setRetries(3)
                .setStatuses(INTERNAL_SERVER_ERROR, SERVICE_UNAVAILABLE)))
        .uri(infoServiceUrl))
    .build();
```

Use when: circuit breakers needed; typed retry config; route URIs come from [`@Value`][Value] beans; IDE refactoring support needed.

#### <span style="color:hsl(21,80%,58%)">Declarative YAML — for SSE stream routes with named filters</span>

```yaml
spring:
  cloud:
    gateway:
      server:
        webflux:
          routes:
            - id: movie-info-sse
              uri: ${services.info-url:http://localhost:8080}
              order: -2              # ahead of the programmatic /v1/movieInfo/** route
              predicates:
                - Path=/v1/movieInfo/stream
              filters:
                - AddRequestHeader=X-Gateway-Source, spring-reactive-gateway
```

The two custom factories are listed the same way by name (`- name: PreFilter` maps to `PreFilterGatewayFilterFactory`, `- name: PostFilter` to `PostFilterGatewayFilterFactory`); no route in `application.yml` uses them at the moment.

Use when: simple header manipulation; routes may change per environment without recompile; named Java filter factories provide the logic.

**The hybrid principle:** YAML declares WHAT (route topology, which filters to apply, in which order). Java [`GatewayFilterFactory`][GatewayFilterFactory] beans define HOW (what each filter does). This gives ops the ability to rewire routes without touching code, while developers own the filter implementation.

Both sets of routes are merged at startup — Spring Cloud Gateway treats them as a single route list.

### <span style="color:hsl(159,80%,58%)">Filter Types</span>

#### <span style="color:hsl(297,80%,58%)">GlobalFilter — `GlobalLoggingFilter`</span>

Applied to **every** request. Runs at `HIGHEST_PRECEDENCE`. Responsibilities:

<ul>

- Read `X-Correlation-Id` from request; if absent, generate a UUID
- Stamp it onto the outgoing request header (propagated to downstream services)
- Log `→ METHOD PATH correlationId=...` before forwarding
- After downstream returns: stamp `X-Correlation-Id` onto the response, log `← STATUS PATH ms correlationId=...`

</ul>

```java
@Component
public class GlobalLoggingFilter implements GlobalFilter, Ordered {
    public Mono<Void> filter(ServerWebExchange exchange, GatewayFilterChain chain) {
        // PRE: stamp correlation ID, log request
        return chain.filter(mutatedExchange)
            .doOnSuccess(v -> { /* POST: log response */ });
    }
    public int getOrder() { return Ordered.HIGHEST_PRECEDENCE; }
}
```

#### <span style="color:hsl(74,80%,58%)">Named GatewayFilterFactory — `PreFilterGatewayFilterFactory` / `PostFilterGatewayFilterFactory`</span>

Applied only to routes that list the filter by name. The naming convention is: class name minus [`GatewayFilterFactory`][GatewayFilterFactory] suffix = the name used in YAML.

```
PreFilterGatewayFilterFactory  →  name: PreFilter  in YAML
PostFilterGatewayFilterFactory →  name: PostFilter in YAML
```

**PreFilter** (before downstream call):

<ul>

- Stamps `X-Gateway-Version: 1.0` on the outgoing request
- Records `X-Request-Start: <epoch-ms>` for timing (read by PostFilter)

</ul>

**PostFilter** (after downstream response):

<ul>

- Reads `X-Request-Start` from request headers
- Computes elapsed milliseconds
- Adds `X-Response-Time-Ms: <ms>` to the response headers

</ul>

#### <span style="color:hsl(212,80%,58%)">Built-in Shortcut Filters</span>

| Shortcut syntax                         | What it does                                                 |
|-----------------------------------------|--------------------------------------------------------------|
| `AddRequestHeader=Name, Value`          | Adds a header to the forwarded request                       |
| `AddResponseHeader=Name, Value`         | Adds a header to the client response                         |
| `SecureHeaders`                         | Adds standard security headers (X-Frame-Options, HSTS, etc.) |
| `StripPrefix=1`                         | Removes the first path segment before forwarding             |
| `RewritePath=/old/(?<seg>.*), /$\{seg}` | Regex path rewrite                                           |

#### <span style="color:hsl(349,80%,58%)">`WebFilter` — `RequestIdWebFilter` and `JwtAuthenticationWebFilter`</span>

Not every cross-cutting concern is expressed as a [`GatewayFilterFactory`][GatewayFilterFactory]. `RequestIdWebFilter` and `JwtAuthenticationWebFilter` are plain Spring WebFlux [`WebFilter`][WebFilter] beans — they run in the standard WebFlux filter chain, *before* Spring Cloud Gateway's own [`GatewayFilterChain`][GatewayFilterChain] even starts, which is exactly why they are the right place to put identity and correlation concerns that every route (proxied or not) must share.

```java
@Component
@Order(Ordered.HIGHEST_PRECEDENCE + 1)   // before JwtAuthenticationWebFilter (+ 10)
public class RequestIdWebFilter implements WebFilter {
    public Mono<Void> filter(ServerWebExchange exchange, WebFilterChain chain) {
        String requestId = Optional.ofNullable(
                exchange.getRequest().getHeaders().getFirst("X-Request-Id"))
                .orElse(UUID.randomUUID().toString());
        return chain.filter(exchange.mutate()
                        .request(exchange.getRequest().mutate()
                                .header("X-Request-Id", requestId).build())
                        .build())
                .contextWrite(ctx -> ctx.put("requestId", requestId));
    }
}
```

Two details worth calling out:

<ul>

- **[`@Order`][Order] arithmetic as documentation.** `RequestIdWebFilter` is `HIGHEST_PRECEDENCE + 1` and `JwtAuthenticationWebFilter` is `HIGHEST_PRECEDENCE + 10`; the gap leaves room to insert filters without renumbering. It has to be `+ 1`, not `- 1`: `HIGHEST_PRECEDENCE` is `Integer.MIN_VALUE`, so `- 1` overflows to `Integer.MAX_VALUE` and runs the filter last. `GlobalLoggingFilter`'s `HIGHEST_PRECEDENCE` orders it among the gateway's `GlobalFilter`s, a separate chain that starts after all `WebFilter`s.
- **`.contextWrite(ctx -> ctx.put("requestId", requestId))`** puts the id into the *Reactor* [`Context`][Context], not just the HTTP header. Any operator further down the same reactive chain can retrieve it via [`Mono.deferContextual(ctx -> ...)`][Mono] even though it never touches the [`ServerWebExchange`][ServerWebExchange] directly — this is the same pattern `util/ReactiveLogger` in the info service uses to bridge Reactor `Context` into SLF4J `MDC` (see the [Module 2 breakdown](#module-2-spring-reactive-service-info) in §7).

</ul>

`JwtAuthenticationWebFilter` validates the `Authorization: Bearer <token>` header for every path except `/actuator/**`, `/fallback/**`, and `/v1/public/**`. Before anything else it removes any `X-User-Id` the client sent, public paths included, because the backends and the rate limiter trust that header. A missing/malformed header, an invalid/expired token or a token without a subject short-circuits the chain with `401 Unauthorized` by calling `exchange.getResponse().setComplete()` directly — the request never reaches route matching, so it never counts toward a circuit breaker's failure rate. On success, the filter mutates the request to add `X-User-Id` (the JWT's subject claim) before calling `chain.filter(mutatedExchange)`, so every downstream filter and backend service can trust the caller's identity without re-parsing or re-validating the token.

#### <span style="color:hsl(127,80%,58%)">Redis-Backed Rate Limiting</span>

`RequestRateLimiter` is applied as a `default-filter` in `application.yml` (under `spring.cloud.gateway.server.webflux`), so it runs for every route without being repeated per-route:

```yaml
default-filters:
  - AddResponseHeader=X-Powered-By, Spring-Cloud-Gateway
  - SecureHeaders
  - name: RequestRateLimiter
    args:
      redis-rate-limiter.replenishRate: 10
      redis-rate-limiter.burstCapacity: 20
      redis-rate-limiter.requestedTokens: 1
      key-resolver: "#{@userKeyResolver}"
```

This is the classic **token bucket** algorithm implemented with a Redis Lua script under the hood (`spring-boot-starter-data-redis-reactive` on the classpath, connecting to the `redis` service in `docker-compose.yml`): each key (resolved by `userKeyResolver`) gets a bucket that refills at `replenishRate` tokens/second up to a `burstCapacity` ceiling; each request costs `requestedTokens`. Because the bucket lives in Redis rather than in gateway memory, the rate limit is correct even if the gateway is horizontally scaled to multiple instances — they all check the same shared counter.

`userKeyResolver` (in `RateLimiterConfig`) prefers `X-User-Id` — set moments earlier by `JwtAuthenticationWebFilter`, which also removed any value the client sent — and only falls back to the caller's remote IP address for routes that bypass JWT validation:

```java
@Bean
public KeyResolver userKeyResolver() {
    return exchange -> Mono.justOrEmpty(
            exchange.getRequest().getHeaders().getFirst("X-User-Id"))
            .switchIfEmpty(Mono.just(
                    exchange.getRequest().getRemoteAddress().getAddress().getHostAddress()));
}
```

#### <span style="color:hsl(264,80%,58%)">Canary / Weighted Routing</span>

The `canary` profile of `application.yml` (`--spring.profiles.active=local,canary`) defines two routes over the same `Weight` group name (`movie-info-group`), splitting traffic to `/v1/movieInfo/**` between a stable and a canary backend. It is opt-in because it needs a v2 instance at `services.info-url-v2` (port 8090 by default); without one, a fifth of the requests would fail. Both routes have `order: -1`, ahead of the programmatic `movie-info-service` route, and carry its `CircuitBreaker` and `Retry` filters themselves:

```yaml
- id: movie-info-canary-v2
  uri: ${services.info-url-v2:http://localhost:8090}
  order: -1
  predicates:
    - Path=/v1/movieInfo/**
    - Weight=movie-info-group, 20
  filters:
    - AddRequestHeader=X-Canary, true

- id: movie-info-stable
  uri: ${services.info-url:http://localhost:8080}
  order: -1
  predicates:
    - Path=/v1/movieInfo/**
    - Weight=movie-info-group, 80
```

The `Weight` predicate assigns each request a pseudo-random bucket at request time; 20% land on the canary route (tagged with `X-Canary: true` so downstream logging/metrics can distinguish them), 80% stay on the stable route. This is a gateway-native way to run a canary release without a separate load balancer or service-mesh layer — and because it is expressed as a predicate rather than application code, it can be adjusted (or removed) purely by editing `application.yml`.

---

<a id="13-resilience-patterns"></a>
## <span style="color:hsl(42,80%,58%)">14. 🛡️ <a name="h-14-resilience-patterns"><img src="images/icons/heading/README/14-resilience-patterns.svg" height="36" align="middle" alt="Resilience Patterns"></a></span>

### <span style="color:hsl(179,80%,58%)">Circuit Breaker States</span>

```mermaid
stateDiagram-v2
    [*] --> CLOSED
    CLOSED --> OPEN: failure rate ≥ failureRateThreshold<br/>(measured over slidingWindowSize calls)
    OPEN --> HALF_OPEN: waitDurationInOpenState elapses<br/>(10s)
    HALF_OPEN --> CLOSED: permittedNumberOfCallsInHalfOpenState<br/>test calls succeed
    HALF_OPEN --> OPEN: a test call fails
    OPEN --> OPEN: calls fail fast → /fallback/{service} (503)<br/>no network call attempted
```

Configuration:
```yaml
resilience4j:
  circuitbreaker:
    instances:
      movieInfoCB:
        slidingWindowSize: 10            # measure over last 10 calls
        failureRateThreshold: 50         # open if ≥50% fail
        waitDurationInOpenState: 10s     # stay open before retrying
        permittedNumberOfCallsInHalfOpenState: 3
        automaticTransitionFromOpenToHalfOpenEnabled: true
```

### <span style="color:hsl(317,80%,58%)">Time Limiter</span>

Cancels the downstream call if it takes too long, counted as a failure by the circuit breaker:

```yaml
resilience4j:
  timelimiter:
    instances:
      movieInfoCB:  { timeoutDuration: 5s  }
      reviewsCB:    { timeoutDuration: 5s  }
      moviesCB:     { timeoutDuration: 10s }  # higher: aggregates 2 calls
```

### <span style="color:hsl(94,80%,58%)">Fallback Controller</span>

When the circuit is open, the gateway forwards internally to `/fallback/{service}`. `FallbackController` handles these:

```java
@RequestMapping("/fallback/movieInfo")   // every method: the forward keeps POST/PUT/DELETE
public Mono<ResponseEntity<String>> movieInfoFallback() {
    log.warn("Circuit breaker open — Movie Info Service unavailable");
    return Mono.just(ResponseEntity
        .status(HttpStatus.SERVICE_UNAVAILABLE)
        .body("Movie Info Service is temporarily unavailable. Please try again later."));
}
```

Callers receive a structured 503 instead of a connection error or timeout.

### <span style="color:hsl(232,80%,58%)">Bulkhead</span>

`application.yml` also configures Resilience4j bulkheads, isolating each downstream dependency's concurrency so a spike in calls to one service cannot starve the others:

```yaml
resilience4j:
  bulkhead:
    instances:
      movieInfoBH: { maxConcurrentCalls: 10, maxWaitDuration: 0ms }
      reviewsBH:   { maxConcurrentCalls: 10, maxWaitDuration: 0ms }
  thread-pool-bulkhead:
    instances:
      moviesBH: { maxThreadPoolSize: 4, coreThreadPoolSize: 2, queueCapacity: 2 }
```

`bulkhead` (semaphore-based) caps the number of concurrent in-flight calls without allocating extra threads — appropriate here since the underlying calls are already non-blocking. `thread-pool-bulkhead` additionally isolates the *aggregation* work for the movies route onto its own small thread pool, capping how much CPU the fan-out logic can consume regardless of how many requests arrive concurrently.

---

<a id="14-reactive-persistence--mongodb-and-r2dbcpostgresql"></a>
## <span style="color:hsl(9,80%,58%)">15. 🗄️ <a name="h-15-reactive-persistence-mongodb-and-r2dbc-postgresql"><img src="images/icons/heading/README/15-reactive-persistence-mongodb-and-r2dbc-postgresql.svg" height="36" align="middle" alt="Reactive Persistence — MongoDB and R2DBC/PostgreSQL"></a></span>

### <span style="color:hsl(147,80%,58%)">Why Reactive MongoDB</span>

Spring Data MongoDB's standard [`MongoRepository`][MongoRepository] uses the blocking MongoDB Java driver. Every `findAll()` call blocks a thread until documents return. Spring Data Reactive MongoDB uses the MongoDB Reactive Streams driver, returning [`Mono<T>`][Mono] and [`Flux<T>`][Flux] — fully non-blocking all the way to the MongoDB wire protocol.

```java
// Blocking — holds a thread for the entire DB round-trip
List<MovieInfo> findByYear(Integer year);

// Reactive — non-blocking; the thread is freed immediately
Flux<MovieInfo> findByYear(Integer year);
```

Spring Data generates the query implementation from the method name in both cases. The only change is the return type.

### <span style="color:hsl(284,80%,58%)">Java Records as `@Document`</span>

Spring Data MongoDB (5.x on Boot 4; 4.x already on Boot 3) supports Java records as document types natively:

```java
@Document
public record MovieInfoDocument(
    @Id String movieInfoId,
    @NotBlank String name,
    @NotNull @Positive Integer year,
    @NotNull List<@NotBlank String> cast,
    LocalDate releaseDate
) {}
```

Records are ideal for domain documents because they are immutable by design (no accidental mutation after load) and have compact syntax.

**Important:** Records use accessor methods, not JavaBean getters. In tests and business logic:
```java
doc.movieInfoId()   // CORRECT — record accessor
doc.name()          // CORRECT
doc.getMovieInfoId() // WRONG — records do not generate JavaBean getters
```

### <span style="color:hsl(62,80%,50%)">MongoDB Field Projections — a CQRS-Lite Read Model</span>

The info service's `MovieInfoProjectionRepository` demonstrates returning a slim projection instead of the full document, using [`@Query`][Query]'s `fields` attribute:

```java
@Query(value = "{}", fields = "{ 'movieInfoId': 1, 'name': 1, 'year': 1 }")
Flux<MovieSummary> findAllSummaries();
```

Spring Data MongoDB restricts the fields fetched from the wire *and* automatically maps the reduced document shape onto `MovieSummary`, a separate three-field record. This is a lightweight version of the CQRS "separate read model" idea: list views that only need `movieInfoId`/`name`/`year` never pay the cost of deserializing `cast` and `releaseDate` off the wire.

### <span style="color:hsl(199,80%,58%)">Why R2DBC Instead of Blocking JDBC</span>

`spring-reactive-service-r2dbc` swaps MongoDB for PostgreSQL to show the same non-blocking principle applied to a relational database. R2DBC (**R**eactive **R**elational **D**ata**b**ase **C**onnectivity) is a separate driver-level SPI from JDBC — JDBC's [`Connection`][Connection]/[`Statement`][Statement]/[`ResultSet`][ResultSet] API is fundamentally blocking (`executeQuery()` blocks the calling thread until the database responds), so it cannot be wrapped to become non-blocking without defeating the purpose. R2DBC instead models a query result as a [`Publisher<Row>`][Publisher], so `r2dbc-postgresql` can deliver rows to a [`Flux<Genre>`][Flux] as they stream off the socket, without ever parking a thread.

```java
public interface GenreRepository extends ReactiveCrudRepository<Genre, Long> {
    Flux<Genre> findByNameContainingIgnoreCase(String name);

    @Query("SELECT * FROM genres WHERE created_at > NOW() - INTERVAL '1 day' ORDER BY created_at DESC")
    Flux<Genre> findRecentGenres();
}
```

### <span style="color:hsl(337,80%,58%)">Reactive Transactions Without a ThreadLocal Connection</span>

Traditional Spring [`@Transactional`][Transactional] works by binding the JDBC [`Connection`][Connection] to the current thread via [`TransactionSynchronizationManager`][TransactionSynchronizationManager] (a [`ThreadLocal`][ThreadLocal]). That model breaks the instant a reactive pipeline hops schedulers — there is no guarantee the code that commits the transaction runs on the same thread that opened it. Spring's reactive transaction management solves this by threading the transaction state through the **Reactor [`Context`][Context]** instead of a `ThreadLocal`, exposed to application code as [`TransactionalOperator`][TransactionalOperator]:

```java
public Mono<Genre> create(Genre genre) {
    // Wraps repository.save(genre) in a transaction. Any error signal
    // emitted by the wrapped Mono triggers an automatic rollback.
    return txOperator.transactional(repository.save(genre));
}

public Flux<Genre> createBatch(List<Genre> genres) {
    // saveAll accepts a Flux, so a large batch streams into a single
    // transaction rather than materializing the whole list in memory first.
    return txOperator.transactional(repository.saveAll(Flux.fromIterable(genres)));
}
```

Because the transaction context rides along in `Context` rather than a thread, `txOperator.transactional(...)` composes correctly even if the wrapped pipeline is later changed to `subscribeOn` a different scheduler — which would silently break a `ThreadLocal`-based transaction.

---

<a id="15-reactive-caching-with-redis"></a>
## <span style="color:hsl(114,80%,58%)">16. ⚡ <a name="h-16-reactive-caching-with-redis"><img src="images/icons/heading/README/16-reactive-caching-with-redis.svg" height="36" align="middle" alt="Reactive Caching with Redis"></a></span>

### <span style="color:hsl(252,80%,58%)">Cache-Aside, Non-Blocking End to End</span>

`spring-reactive-service-info` includes a `MovieInfoCacheService` that implements the classic **cache-aside** (lazy-loading) pattern, entirely with non-blocking operators via [`ReactiveRedisTemplate`][ReactiveRedisTemplate]. It is a self-contained, independently testable component — as shipped, `MovieInfoController`/`MovieInfoServiceImpl` do not call it, so reads currently always go straight to MongoDB. Read the implementation as a template for *how* to front a reactive repository with Redis, not as evidence that the info service's live GET path is currently cached.

```java
public Mono<MovieInfoDocument> getOrLoad(String id, Mono<MovieInfoDocument> loader) {
    String key = KEY_PREFIX + id;
    return redisTemplate.opsForValue().get(key)
            .switchIfEmpty(loader
                    .flatMap(doc -> redisTemplate.opsForValue()
                            .set(key, doc, TTL)
                            .thenReturn(doc)));
}
```

```mermaid
sequenceDiagram
    participant Svc as MovieInfoCacheService
    participant Redis as Redis
    participant Mongo as MongoDB (loader)

    Svc->>Redis: GET movie:info:{id}
    alt cache hit
        Redis-->>Svc: cached MovieInfoDocument
    else cache miss (empty)
        Redis-->>Svc: (empty)
        Svc->>Mongo: loader Mono (reactive find)
        Mongo-->>Svc: MovieInfoDocument
        Svc->>Redis: SET movie:info:{id} value EX 600s
        Redis-->>Svc: OK
    end
```

The whole path — cache read, DB fallback, cache write — is one composed [`Mono`][Mono] chain. `switchIfEmpty` is doing the cache-miss branching: `redisTemplate.opsForValue().get(key)` emits an empty `Mono` (not `null`) on a miss, and `switchIfEmpty` only subscribes to the `loader` publisher in that case, exactly mirroring [`Optional`][Optional]-style fallback logic but fully asynchronously.

### <span style="color:hsl(29,80%,58%)">Serialization Detail: Records and `LocalDate`</span>

`ReactiveRedisConfig` configures a [`Jackson2JsonRedisSerializer`][Jackson2JsonRedisSerializer] with an explicit [`JavaTimeModule`][JavaTimeModule] registered on the [`ObjectMapper`][ObjectMapper]:

```java
ObjectMapper mapper = new ObjectMapper()
        .registerModule(new JavaTimeModule())
        .disable(SerializationFeature.WRITE_DATES_AS_TIMESTAMPS);
```

Without `JavaTimeModule`, Jackson cannot serialize `MovieInfoDocument.releaseDate` (a [`LocalDate`][LocalDate]) and either throws or silently writes a numeric epoch array — disabling `WRITE_DATES_AS_TIMESTAMPS` keeps the cached JSON human-readable (`"2008-07-18"` instead of `[2008,7,18]`), which matters if the cache is ever inspected directly with `redis-cli`.

### <span style="color:hsl(167,80%,58%)">TTL and Eviction</span>

Cached entries expire automatically after a 10-minute TTL ([`Duration.ofMinutes(10)`][Duration] passed to `set(key, doc, TTL)`), and `MovieInfoCacheService.evict(id)` allows explicit invalidation (e.g., after an update or delete) so stale data is never served past a write. `getAll()` is explicitly documented in the code as **demo-only** — it uses the Redis `KEYS` command to pattern-scan the keyspace, which is O(N) and blocks the single-threaded Redis server while it runs; production code should use `SCAN` (cursor-based, non-blocking on the server) instead.

---

<a id="16-transactional-outbox-pattern"></a>
## <span style="color:hsl(304,80%,58%)">17. 🧩 <a name="h-17-transactional-outbox-pattern"><img src="images/icons/heading/README/17-transactional-outbox-pattern.svg" height="36" align="middle" alt="Transactional Outbox Pattern"></a></span>

### <span style="color:hsl(82,80%,58%)">The Dual-Write Problem</span>

A service that needs to both persist a domain change *and* publish an event describing that change (to Kafka, RabbitMQ, or another consumer) faces the dual-write problem: if the database commit succeeds but the broker publish fails (or vice versa), the two systems disagree about what happened, and there is no distributed transaction spanning "MongoDB" and "message broker" to make both succeed or fail atomically.

### <span style="color:hsl(219,80%,58%)">How This Project's Outbox Works</span>

`spring-reactive-service-info` includes an `outbox` package that implements the transactional outbox pattern: instead of publishing directly to a broker, the service writes an `OutboxEvent` document to MongoDB — the *same* database, and ideally the same logical write, as the domain aggregate:

```java
@Document(collection = "outbox_events")
public record OutboxEvent(
        @Id String eventId,
        String aggregateId,
        String eventType,
        String payload,
        String status,   // PENDING | SENT
        Instant createdAt
) {
    public static final String PENDING = "PENDING";
    public static final String SENT = "SENT";
}
```

A separate relay, `OutboxService.relayPendingEvents()`, runs on a fixed schedule ([`@Scheduled(fixedDelay = 5000)`][Scheduled]), queries for `PENDING` events, "publishes" them (a log line stands in for a real broker call in this learning project), and flips their status to `SENT`:

```mermaid
sequenceDiagram
    participant App as Application code
    participant DB as MongoDB (outbox_events)
    participant Relay as OutboxService (scheduled)
    participant Broker as Message broker (simulated: log line)

    App->>DB: save(domain aggregate) + save(OutboxEvent status=PENDING)
    Note over App,DB: both writes target the same database —<br/>no distributed transaction needed
    loop every 5s
        Relay->>DB: findByStatus(PENDING)
        DB-->>Relay: Flux#lt;OutboxEvent#gt;
        Relay->>Broker: publish (log.info in this demo)
        Relay->>DB: save(event with status=SENT)
    end
```

### <span style="color:hsl(357,80%,58%)">Why This Avoids the Dual-Write Problem</span>

Because the outbox row is written to the *same* database as the domain data (not a separate broker), a single database commit covers both — there is no window where the aggregate is saved but the event describing it is lost, or vice versa. The relay then has an **at-least-once** delivery guarantee to the broker: if the process crashes after publishing but before marking `SENT`, the event is simply republished on the next scheduled run. Consumers of the eventual real broker integration would need to be idempotent to tolerate that at-least-once semantic — a normal and expected trade-off of the outbox pattern, and cheaper to reason about than a lost event.

---

<a id="17-reactive-websocket"></a>
## <span style="color:hsl(134,80%,58%)">18. 🧵 <a name="h-18-reactive-websocket"><img src="images/icons/heading/README/18-reactive-websocket.svg" height="36" align="middle" alt="Reactive WebSocket"></a></span>

### <span style="color:hsl(272,80%,58%)">WebSocket vs. SSE</span>

Both SSE and WebSocket keep a connection open without occupying a thread per connection, but they solve different problems. SSE (used by the info and review services' `/stream` endpoints, [§11](#10-server-sent-events-and-sinks)) is server-to-client only, built on plain HTTP, and reconnects automatically in the browser's `EventSource` API. WebSocket is bidirectional and requires an explicit protocol upgrade — the right choice when clients need to *send* messages over the same long-lived connection, not just receive them.

### <span style="color:hsl(49,80%,50%)">`MovieInfoWebSocketHandler` — Broadcast Chat-Style Fan-Out</span>

The info service implements [`WebSocketHandler`][WebSocketHandler] directly (not through STOMP or [`@MessageMapping`][MessageMapping]) to keep the reactive plumbing visible:

```java
@Component
public class MovieInfoWebSocketHandler implements WebSocketHandler {

    private final Sinks.Many<String> messageSink = Sinks.many().multicast().onBackpressureBuffer();

    @Override
    public Mono<Void> handle(WebSocketSession session) {
        Mono<Void> receive = session.receive()
                .map(WebSocketMessage::getPayloadAsText)
                .doOnNext(messageSink::tryEmitNext)
                .then();

        Mono<Void> send = session.send(
                messageSink.asFlux().map(session::textMessage));

        return Mono.zip(receive, send).then();
    }
}
```

```mermaid
flowchart LR
    ClientA["Client A"] -- ws message --> Handler["MovieInfoWebSocketHandler<br/>per-session handle()"]
    ClientB["Client B"] -- ws message --> Handler
    Handler -- tryEmitNext --> Sink[["Sinks.many().multicast()<br/>.onBackpressureBuffer()"]]
    Sink -- asFlux() --> Handler
    Handler -- broadcast --> ClientA
    Handler -- broadcast --> ClientB
```

Every connected session shares one `messageSink`. When any client sends a message, `handle()`'s `receive` pipeline calls `messageSink.tryEmitNext(...)`, and *every* session's `send` pipeline (each subscribed to `messageSink.asFlux()`) re-emits it — including back to the sender. This is the same "shared hot publisher" idea used for SSE ([§11](#10-server-sent-events-and-sinks)), applied to a bidirectional protocol.

**Why [`Mono.zip(receive, send).then()`][Mono]:** `handle()` must return a single `Mono<Void>` that stays subscribed for the lifetime of the session. `receive` and `send` are two independent, concurrently-running pipelines — reading incoming frames and writing outgoing frames respectively — and neither should complete before the other. `Mono.zip` runs both and completes only once both complete (or cancels both the moment either errors or the session closes), which is exactly the lifecycle a WebSocket session needs.

`WebSocketConfig` wires the handler to a URL with a [`SimpleUrlHandlerMapping`][SimpleUrlHandlerMapping] at [`Ordered.HIGHEST_PRECEDENCE`][Ordered], ensuring the WebSocket upgrade handshake on `/ws/movieInfo` is matched before the standard [`DispatcherHandler`][DispatcherHandler] request mapping would otherwise try (and fail) to route it as a normal HTTP request.

---

<a id="18-validation-and-error-handling"></a>
## <span style="color:hsl(187,80%,58%)">19. ⚠️ <a name="h-19-validation-and-error-handling"><img src="images/icons/heading/README/19-validation-and-error-handling.svg" height="36" align="middle" alt="Validation and Error Handling"></a></span>

### <span style="color:hsl(324,80%,58%)">Bean Validation (`@RestController` style)</span>

The info service uses standard JSR-380 annotations on record fields and [`@Valid`][Valid] on the controller parameter:

```java
@PostMapping("/v1/movieInfo")
Mono<MovieInfoDocument> createMovieInfo(@RequestBody @Valid MovieInfoDocument doc);
```

When validation fails, Spring WebFlux throws [`WebExchangeBindException`][WebExchangeBindException]. The `GlobalExceptionHandler` catches it:

```java
@ExceptionHandler(WebExchangeBindException.class)
public ResponseEntity<String> handleRequestBodyError(WebExchangeBindException ex) {
    String errorMessage = ex.getBindingResult().getAllErrors().stream()
        .map(DefaultMessageSourceResolvable::getDefaultMessage)
        .sorted()
        .collect(Collectors.joining(","));
    return ResponseEntity.status(HttpStatus.BAD_REQUEST).body(errorMessage);
}
```

### <span style="color:hsl(102,80%,58%)">Manual Validation (Functional Router style)</span>

The review service cannot use [`@Valid`][Valid] on `bodyToMono()` — it is not triggered automatically in functional routing. A `ReviewValidator` component is called via `.doOnNext()`:

```java
.doOnNext(reviewValidator::validate)  // throws ReviewDataException if invalid
```

### <span style="color:hsl(239,80%,58%)">Error Propagation in Reactive Pipelines</span>

Errors in reactive pipelines propagate as signals, not exceptions. When any operator throws or calls [`Mono.error(...)`][Mono], the error signal travels downstream through the pipeline, skipping all `onNext` handlers, until it reaches an `onError` handler or the subscriber's error terminal.

```java
repository.findById(id)
    .switchIfEmpty(Mono.error(new ReviewNotFoundException("not found: " + id)))
    // if ReviewNotFoundException is thrown, all operators below are SKIPPED:
    .flatMap(ServerResponse.ok()::bodyValue)
    // GlobalExceptionHandler catches ReviewNotFoundException → 404
```

---

<a id="19-testing-strategy"></a>
## <span style="color:hsl(17,80%,58%)">20. 🧪 <a name="h-20-testing-strategy"><img src="images/icons/heading/README/20-testing-strategy.svg" height="36" align="middle" alt="Testing Strategy"></a></span>

### <span style="color:hsl(154,80%,58%)">Layer 1: Unit Tests — Pure Reactor (`StepVerifier`)</span>

```java
@Test
void testFluxConcatMap() {
    StepVerifier.create(fluxFlow.fluxConcatMapDelayPublisher())
        .expectNextCount(7)   // "Himansu" = 7 chars
        .expectNextCount(5)   // "Nayak" = 5 chars — always after Himansu
        .verifyComplete();
}
```

[`StepVerifier`][StepVerifier] is the reactive assertion DSL. It subscribes to the publisher and verifies: items in order, error type, completion signal. `withVirtualTime` simulates time for `delayElements` without actual sleeping.

### <span style="color:hsl(292,80%,58%)">Layer 2: Controller Unit Tests (`@WebFluxTest`)</span>

```java
@WebFluxTest(MovieInfoController.class)
class MovieInfoControllerTest {
    @MockBean MovieInfoService movieInfoService;
    @Autowired WebTestClient webTestClient;

    @Test
    void createMovieInfo() {
        when(movieInfoService.createMovieInfo(any())).thenReturn(Mono.just(saved));
        webTestClient.post().uri("/v1/movieInfo")
            .bodyValue(doc)
            .exchange()
            .expectStatus().isCreated()
            .expectBody(MovieInfoDocument.class)
            .value(r -> assertThat(r.name()).isEqualTo("The Dark Knight"));
    }
}
```

[`@WebFluxTest`][WebFluxTest] loads only the WebFlux slice — no database, no full Spring context. `MovieInfoService` is mocked. Tests verify HTTP contract: status codes, response bodies, content types, headers.

### <span style="color:hsl(69,80%,50%)">Layer 3: Integration Tests (`@SpringBootTest` + Testcontainers)</span>

```java
@SpringBootTest(webEnvironment = RANDOM_PORT)
@Testcontainers
class MovieInfoControllerInt {

    @Container
    @ServiceConnection  // auto-configures spring.data.mongodb.uri
    static MongoDBContainer mongo = new MongoDBContainer("mongo:8.0");

    @Autowired WebTestClient webTestClient;

    @BeforeEach
    void setUp() {
        repository.saveAll(List.of(doc1, doc2, doc3)).blockLast();
    }
}
```

[`@ServiceConnection`][ServiceConnection] automatically configures `spring.data.mongodb.uri` to point at the Testcontainers-managed MongoDB. No hardcoded ports in config files needed. The test uses a named database (`movieinfotest`) configured in `src/test/resources/application.yml` to avoid touching the production `local` database.

**macOS Docker Desktop notes** (not set in any `pom.xml`; export or pass them yourself if Testcontainers can't reach Docker):

<ul>

- `DOCKER_HOST=unix:///~/.docker/run/docker.sock` — Docker Desktop 4.x uses a non-standard socket path
- `-Dapi.version=1.41` — docker-java shaded inside Testcontainers reads this JVM property to set the Docker API version (Docker Desktop 4.x requires ≥1.40)

</ul>

### <span style="color:hsl(207,80%,58%)">Layer 4: WireMock Contract Tests (movies service)</span>

The movies service depends on two downstream services. WireMock stubs those HTTP endpoints:

```java
@SpringBootTest(webEnvironment = RANDOM_PORT)
@AutoConfigureWireMock(port = 0)
class MoviesControllerWireMockInt {
    // WireMock stubs info service at localhost:<random-port>
    // WireMock stubs review service at localhost:<random-port>
    // Tests verify that MoviesController correctly assembles Movie from both
}
```

This tests the WebClient error handling, retry logic, and aggregation without needing real downstream services.

---

<a id="20-api-reference"></a>
## <span style="color:hsl(344,80%,58%)">21. 📚 <a name="h-21-api-reference"><img src="images/icons/heading/README/21-api-reference.svg" height="36" align="middle" alt="API Reference"></a></span>

### <span style="color:hsl(122,80%,58%)">Gateway Entry Point: `http://localhost:8765`</span>

All requests go through the gateway. The gateway adds `X-Correlation-Id` to every request and response.

---

### <span style="color:hsl(259,80%,58%)">Movie Info Service (via Gateway)</span>

| Method | Path                         | Description                                                                     | Body                       | Response                                                                      |
|--------|------------------------------|---------------------------------------------------------------------------------|----------------------------|-------------------------------------------------------------------------------|
| POST   | `/v1/movieInfo`              | Create a movie info record                                                      | `MovieInfoDocument` JSON   | `201 Created`                                                                 |
| GET    | `/v1/movieInfos`             | List all movies                                                                 | —                          | `200 OK` array                                                                |
| GET    | `/v1/movieInfos?year=2023`   | Filter by release year                                                          | —                          | `200 OK` filtered                                                             |
| GET    | `/v1/movieInfos?name=Batman` | Filter by name                                                                  | —                          | `200 OK` filtered                                                             |
| GET    | `/v1/movieInfo/{id}`         | Get one movie by ID                                                             | —                          | `200 OK` or `404`                                                             |
| PUT    | `/v1/movieInfo/{id}`         | Upsert movie by ID                                                              | `MovieInfoDocument` JSON   | `200 OK`                                                                      |
| DELETE | `/v1/movieInfo/{id}`         | Delete movie by ID                                                              | —                          | `204 No Content`                                                              |
| GET    | `/v1/movieInfo/stream`       | SSE — all movie info events, replayed from the start                            | —                          | `text/event-stream` ([`ServerSentEvent<MovieInfoDocument>`][ServerSentEvent]) |
| GET    | `/v1/movieInfo/tailable`     | Real-time stream of new inserts via MongoDB tailable cursor (capped collection) | —                          | `text/event-stream`                                                           |
| POST   | `/v1/movieInfo/batch`        | Streaming bulk insert — request body is consumed as a [`Flux`][Flux]            | `MovieInfoDocument[]` JSON | `201 Created` array                                                           |
| GET    | `/v1/movieInfo/summary`      | List — `MovieSummary` projection (id/name/year only)                            | —                          | `200 OK` array                                                                |
| GET    | `/v1/movieInfo/{id}/summary` | Single — `MovieSummary` projection                                              | —                          | `200 OK` or empty                                                             |

**Gateway routing note:** `/v1/movieInfo/stream` and `/v1/reviews/stream` go through the dedicated YAML routes (`order: -2`), which skip the circuit breaker and retry ([§11](#10-server-sent-events-and-sinks)); everything else under `/v1/movieInfo/**` and `/v1/reviews/**` takes the programmatic CB-guarded routes.

`MovieInfoDocument` schema:
```json
{
  "movieInfoId": "abc123",
  "name": "The Dark Knight",
  "year": 2008,
  "cast": ["Christian Bale", "Heath Ledger"],
  "releaseDate": "2008-07-18"
}
```

---

### <span style="color:hsl(37,80%,58%)">Review Service (via Gateway)</span>

| Method | Path                          | Description               | Body                  | Response                                                                                |
|--------|-------------------------------|---------------------------|-----------------------|-----------------------------------------------------------------------------------------|
| POST   | `/v1/reviews`                 | Create a review           | `ReviewDocument` JSON | `201 Created`                                                                           |
| GET    | `/v1/reviews`                 | List all reviews          | —                     | `200 OK` array                                                                          |
| GET    | `/v1/reviews?movieInfoId=123` | Reviews for a movie       | —                     | `200 OK` filtered; `400` if `movieInfoId` isn't a number (reviews store it as a `Long`) |
| GET    | `/v1/reviews/{id}`            | Get review by ID          | —                     | `200 OK` or `404`                                                                       |
| PUT    | `/v1/reviews/{id}`            | Update comment and rating | `ReviewDocument` JSON | `200 OK`                                                                                |
| DELETE | `/v1/reviews/{id}`            | Delete review             | —                     | `204 No Content`                                                                        |
| GET    | `/v1/reviews/stream`          | SSE — latest review       | —                     | `application/x-ndjson`                                                                  |

`ReviewDocument` schema:
```json
{
  "reviewId": "r1",
  "movieInfoId": 123,
  "comment": "Excellent film",
  "rating": 9.5
}
```

---

### <span style="color:hsl(174,80%,58%)">Movies Aggregation Service (via Gateway)</span>

| Method | Path                   | Description                                                                       | Response                  |
|--------|------------------------|-----------------------------------------------------------------------------------|---------------------------|
| GET    | `/v1/movies/{movieId}` | Movie with reviews                                                                | `200 OK` `Movie` or `404` |
| GET    | `/v1/movies/stream`    | SSE proxy of movie info stream (no 5s read timeout: the upstream stream may idle) | `application/x-ndjson`    |

`Movie` schema:
```json
{
  "movieInfo": { "...MovieInfoDocument..." },
  "reviewList": [ { "...ReviewDocument..." } ]
}
```

---

### <span style="color:hsl(312,80%,58%)">Genre Service (R2DBC / PostgreSQL) — direct, port 8083</span>

`GatewayRoutesConfig` does not currently define a route for the r2dbc service, so it is called directly rather than through the gateway at `http://localhost:8765`:

| Method | Path                         | Description                           | Body           | Response                                                                                  |
|--------|------------------------------|---------------------------------------|----------------|-------------------------------------------------------------------------------------------|
| GET    | `/v1/genres`                 | List all genres                       | —              | `200 OK` array                                                                            |
| GET    | `/v1/genres/{id}`            | Get genre by ID                       | —              | `200 OK` or `404`                                                                         |
| GET    | `/v1/genres/search?name=Sci` | Case-insensitive substring search     | —              | `200 OK` filtered                                                                         |
| POST   | `/v1/genres`                 | Create a genre                        | `Genre` JSON   | `201 Created`                                                                             |
| POST   | `/v1/genres/batch`           | Bulk-insert genres in one transaction | `Genre[]` JSON | `201 Created` array; `409 Conflict` on a duplicate name, with the whole batch rolled back |
| PUT    | `/v1/genres/{id}`            | Update a genre                        | `Genre` JSON   | `200 OK` or `404`                                                                         |
| DELETE | `/v1/genres/{id}`            | Delete a genre                        | —              | `204 No Content` or `404`                                                                 |

`Genre` schema:
```json
{
  "id": 1,
  "name": "Science Fiction",
  "description": "Speculative, technology-driven fiction",
  "createdAt": "2026-01-01T12:00:00"
}
```
`id` and `createdAt` are server-generated — omit them (or send `null`) in `POST` bodies; `createdAt` is populated automatically by [`@EnableR2dbcAuditing`][EnableR2dbcAuditing].

---

### <span style="color:hsl(89,80%,58%)">Gateway Actuator Endpoints</span>

| Path                           | Description                                                                                                                                                        |
|--------------------------------|--------------------------------------------------------------------------------------------------------------------------------------------------------------------|
| `GET /actuator/health`         | Health of gateway and downstream services                                                                                                                          |
| `GET /actuator/gateway/routes` | All registered routes (YAML + programmatic merged); read-only (`management.endpoint.gateway.access: read-only`), so routes can't be created or refreshed over HTTP |
| `GET /actuator/metrics`        | Micrometer metrics                                                                                                                                                 |
| `GET /actuator/prometheus`     | Prometheus scrape endpoint                                                                                                                                         |

---

<a id="21-running-the-project"></a>
## <span style="color:hsl(227,80%,58%)">22. 🚀 <a name="h-22-running-the-project"><img src="images/icons/heading/README/22-running-the-project.svg" height="36" align="middle" alt="Running the Project"></a></span>

### <span style="color:hsl(4,80%,58%)">Prerequisites</span>

<ul>

- Java 27 (`JAVA_HOME` must point to JDK 27)
- Maven 3.9+
- Docker (for MongoDB, Redis, and PostgreSQL via `docker-compose.yml`, and for Testcontainers-backed integration tests)

</ul>

### <span style="color:hsl(142,80%,58%)">Start Infrastructure with Docker Compose</span>

The root `docker-compose.yml` provisions all three datastores the services depend on — MongoDB (info + review), Redis (info service cache + gateway rate limiter), and PostgreSQL (r2dbc service) — each with a healthcheck:

```bash
docker compose up -d
docker compose ps   # wait until mongodb, redis, and postgres all report "healthy"
```

If you are on macOS with Docker Desktop, Testcontainers-based integration tests additionally need:
```bash
export DOCKER_HOST="unix://${HOME}/.docker/run/docker.sock"
```
(Nothing in the poms sets it, so export it in the shell or IDE run configuration that runs the tests.)

### <span style="color:hsl(279,80%,58%)">Build Everything</span>

```bash
mvn clean install
```

### <span style="color:hsl(57,80%,50%)">Start Services (in order)</span>

```bash
# Terminal 1 — Info Service (port 8080) — MongoDB + Redis + WebSocket
cd spring-reactive-service-info && mvn spring-boot:run

# Terminal 2 — Review Service (port 8081) — MongoDB
cd spring-reactive-service-review && mvn spring-boot:run

# Terminal 3 — Movies Service (port 8082) — WebClient fan-out, no DB
cd spring-reactive-service-movies && mvn spring-boot:run

# Terminal 4 — R2DBC Genre Service (port 8083) — PostgreSQL
cd spring-reactive-service-r2dbc && mvn spring-boot:run

# Terminal 5 — Gateway (port 8765) — start last
cd spring-reactive-gateway && mvn spring-boot:run
```

### <span style="color:hsl(194,80%,58%)">Run All Tests</span>

```bash
mvn clean test
```

### <span style="color:hsl(332,80%,58%)">Authenticating Through the Gateway</span>

`JwtAuthenticationWebFilter` ([§13](#12-spring-cloud-gateway)) protects every gateway path except `/actuator/**`, `/fallback/**`, and `/v1/public/**` — any other request needs a valid `Authorization: Bearer <jwt>` header, or the gateway returns `401 Unauthorized` before the request ever reaches route matching. This codebase does not ship a `/login` endpoint that issues tokens (the gateway is a learning project focused on validation, not a full auth server), so for manual testing mint a token yourself with `TokenUtil`, using the same dev secret configured in `spring-reactive-gateway/src/main/resources/application.yml` (`security.jwt.secret`):

```bash
jshell --class-path "spring-reactive-gateway/target/classes:$(find ~/.m2 -name 'jjwt-*-0.13.0.jar' -o -name 'jackson-databind-*.jar' | tr '\n' ':')"
```
```java
jshell> import com.reactivespring.gateway.filter.TokenUtil;
jshell> String token = TokenUtil.generateToken("demo-user", "default-learning-secret-key-min-256-bits-padding1", 3_600_000);
jshell> System.out.println(token);
```

Export it and pass it on every gateway request below:
```bash
export TOKEN="<paste the token printed above>"
```

Alternatively, skip the gateway entirely and call a service on its own port directly (e.g. `curl http://localhost:8080/v1/movieInfo/stream`) — none of the backend services validate JWTs themselves; only the gateway does.

### <span style="color:hsl(109,80%,58%)">Try the SSE Stream End-to-End</span>

```bash
# Terminal A — subscribe to SSE stream through the gateway (requires the Bearer token above)
curl -N -H "Authorization: Bearer $TOKEN" http://localhost:8765/v1/movieInfo/stream

# Terminal B — create a movie; it appears in Terminal A immediately
curl -s -X POST http://localhost:8765/v1/movieInfo \
  -H "Authorization: Bearer $TOKEN" \
  -H "Content-Type: application/json" \
  -d '{"name":"Inception","year":2010,"cast":["DiCaprio"],"releaseDate":"2010-07-16"}'
```

### <span style="color:hsl(247,80%,58%)">Try the Circuit Breaker</span>

```bash
# Start ONLY the gateway — do NOT start info/review/movies services
cd spring-reactive-gateway && mvn spring-boot:run

# First call — connection refused; gateway retries then falls back
curl -i -H "Authorization: Bearer $TOKEN" http://localhost:8765/v1/movieInfo/abc123
# HTTP/1.1 503 Service Unavailable
# Movie Info Service is temporarily unavailable. Please try again later.

# After enough failed calls to trip slidingWindowSize/failureRateThreshold —
# circuit opens; subsequent calls fail fast (no retry, no wait)
curl -i -H "Authorization: Bearer $TOKEN" http://localhost:8765/v1/movieInfo/abc123
# HTTP/1.1 503 (immediate — no retry delay)
```

### <span style="color:hsl(24,80%,58%)">Try the R2DBC Genre Service</span>

```bash
# Called directly — no gateway route is defined for this service yet
curl -s -X POST http://localhost:8083/v1/genres \
  -H "Content-Type: application/json" \
  -d '{"name":"Neo-noir","description":"Modern films styled after classic noir"}'

curl -s http://localhost:8083/v1/genres

curl -s -X POST http://localhost:8083/v1/genres/batch \
  -H "Content-Type: application/json" \
  -d '[{"name":"Cyberpunk"},{"name":"Space Opera"}]'
```

---

<a id="22-pros-and-cons-of-reactive-programming"></a>
## <span style="color:hsl(162,80%,58%)">23. 🧵 <a name="h-23-pros-and-cons-of-reactive-programming"><img src="images/icons/heading/README/23-pros-and-cons-of-reactive-programming.svg" height="36" align="middle" alt="Pros and Cons of Reactive Programming"></a></span>

### <span style="color:hsl(299,80%,58%)">Advantages</span>

**1. High concurrency with minimal resources**

A reactive application handles 10,000 concurrent connections on 8 event-loop threads. A blocking thread-per-request application needs 10,000 threads — each consuming ~1MB of stack memory plus OS scheduling overhead. The reactive model reduces infrastructure cost dramatically under high concurrency.

**2. End-to-end non-blocking**

WebFlux + Reactive MongoDB + WebClient form a fully non-blocking stack. No thread ever sits idle waiting for I/O. CPU utilisation is dominated by actual computation, not waiting.

**3. Backpressure propagation**

Slow consumers automatically slow producers. In a traditional [`List<T>`][List] pipeline, a huge result set is fully materialised in memory before processing. In a reactive pipeline, a slow subscriber signals `request(n)` upstream; the database cursor slows to match. Memory usage is bounded regardless of result set size.

**4. Stream composition**

Operators like `merge`, `zip`, `flatMap`, `retry`, `timeout`, `cache`, `buffer`, `window` enable sophisticated data pipelines that would require significant manual threading code to write imperatively.

**5. Built-in resilience operators**

`retryWhen`, `onErrorResume`, `onErrorReturn`, `timeout` are first-class pipeline operators. Retry with exponential backoff is a one-liner. Error recovery is declarative and composable.

**6. SSE and WebSocket without dedicated threads**

Long-lived connections (SSE, WebSocket) hold no thread on the server. Thousands of open SSE connections share the same handful of event-loop threads. Each connection uses only a small amount of memory for its pipeline state.

**7. Natural fit for microservice fan-out**

Calling three services in parallel and combining results is idiomatic with [`Mono.zip`][Mono]. In imperative code, this requires explicit [`CompletableFuture`][CompletableFuture] management, which is error-prone.

### <span style="color:hsl(77,80%,58%)">Disadvantages</span>

**1. Steep learning curve**

The mental model shift from imperative to declarative is significant. Developers who think in terms of loops and sequential method calls must re-learn debugging, exception handling, and data flow from scratch.

**2. Stack traces are nearly unreadable**

An error in a reactive pipeline produces a stack trace full of Reactor internals ([`FluxFlatMap`][FluxFlatMap], [`MonoSubscribeOn`][MonoSubscribeOn], `OperatorSubscriber`) with little indication of which line of application code caused the problem. [`Hooks.onOperatorDebug()`][Hooks] or [`ReactorDebugAgent`][ReactorDebugAgent] help but add runtime overhead.

**3. Debugging is hard**

You cannot step through a reactive pipeline with a traditional debugger the way you step through imperative code. A pipeline assembles at one point and executes at another — the call stack when an item is processed does not contain the call stack where the pipeline was assembled.

**4. Blocking code is toxic**

One blocking call ([`Thread.sleep`][Thread], blocking JDBC query, reading a [`BlockingQueue`][BlockingQueue]) on a Netty event-loop thread starves every other request sharing that thread. Mixing blocking and non-blocking code is a common and hard-to-diagnose mistake. The symptom is intermittent slow responses under load — not a clear error.

**5. Not appropriate for all workloads**

<ul>

- CPU-bound tasks (image compression, ML inference) get no benefit from reactive I/O
- Simple internal tools with low concurrency add complexity with no payoff
- Services where most latency is in computation (not I/O) will not improve throughput

</ul>

**6. Reactive-all-the-way requirement**

Every I/O layer (database driver, HTTP client, messaging client) must have reactive support. If any layer is blocking, you must use [`Schedulers.boundedElastic()`][Schedulers] to offload it to a separate thread pool — partially defeating the purpose of going reactive in the first place.

**7. Testing is more complex**

[`StepVerifier`][StepVerifier], [`WebTestClient`][WebTestClient], `Testcontainers`, `withVirtualTime` — testing reactive code is possible but requires learning a different set of tools. Testing time-dependent pipelines without `withVirtualTime` would require actual sleeping, making tests slow and flaky.

**8. Context propagation**

Thread-local values (MDC logging context, Spring Security [`SecurityContextHolder`][SecurityContextHolder], distributed tracing spans) do not propagate across reactive scheduler switches automatically. Reactor's [`Context`][Context] / `contextWrite` must be used explicitly, which adds unfamiliar boilerplate.

### <span style="color:hsl(214,80%,58%)">Summary Verdict</span>

| Use reactive? | Scenario                                                                                                                                                     |
|---------------|--------------------------------------------------------------------------------------------------------------------------------------------------------------|
| YES           | API gateway, high-traffic REST APIs, SSE/WebSocket streaming, microservice fan-out, event-driven pipelines, I/O-bound workloads with high concurrency        |
| MAYBE         | Moderate-traffic CRUD services with MongoDB or Cassandra (both have reactive drivers); teams willing to invest in the learning curve                         |
| NO            | CPU-bound batch processing, simple internal admin tools, legacy codebases with blocking dependencies, teams with no reactive experience and a tight deadline |

---

<a id="23-key-learning-takeaways"></a>
## <span style="color:hsl(352,80%,58%)">24. 🔹 <a name="h-24-key-learning-takeaways"><img src="images/icons/heading/README/24-key-learning-takeaways.svg" height="36" align="middle" alt="Key Learning Takeaways"></a></span>

This project was built to cement specific reactive concepts through working code. The table below maps each concept to exactly where it lives in the codebase:

| Concept                                                                       | File / Location                                                                                  |
|-------------------------------------------------------------------------------|--------------------------------------------------------------------------------------------------|
| Raw Reactor operators (map, flatMap, concatMap, zip, merge)                   | `non-spring-reactive-reactor-core/src/main/java/`                                                |
| `flatMap` vs `concatMap` ordering difference                                  | `FluxFlow.fluxFlatMapDelayPublisher()` vs `fluxConcatMapDelayPublisher()`                        |
| Stream combination patterns                                                   | `CombineMonoFlux.*` — all 10 operators                                                           |
| Annotation-based WebFlux ([`@RestController`][RestController])                | `spring-reactive-service-info/router/MovieInfoController.java`                                   |
| Interface-based HTTP contract                                                 | `spring-reactive-service-info/api/MovieInfoApi.java`                                             |
| Functional router/handler WebFlux                                             | `spring-reactive-service-review/router/ReviewRouter.java` + `handler/ReviewHandler.java`         |
| Hot publisher — [`Sinks.replay().all()`][Sinks]                               | `MovieInfoController.movieInfoSinks`                                                             |
| Hot publisher — `Sinks.replay().latest()`                                     | `ReviewHandler.reviewInfoSinks`                                                                  |
| SSE streaming endpoint                                                        | `MovieInfoApi.getMovieInfoStream()`, `ReviewHandler.getReviewsStream()`                          |
| Non-blocking WebClient with typed error handling                              | `MovieInfoRestClient.java`, `ReviewRestClient.java`                                              |
| Reactive fan-out aggregation (`flatMap` chain)                                | `MoviesController.retrieveMovieById()`                                                           |
| Retry with exponential backoff                                                | `MovieInfoRestClient.retrieveMovieInfo()` `.retryWhen(...)`                                      |
| Reactive MongoDB with Java records                                            | `MovieInfoDocument.java`, `MovieInfoRepository.java`                                             |
| `@RequestParam Map<String, String>` (not enum key)                            | `MovieInfoApi.getAllMovieInfos()`                                                                |
| Global exception handling                                                     | `GlobalExceptionHandler.java` in each service                                                    |
| Bean Validation in WebFlux                                                    | `MovieInfoApi.createMovieInfo(@Valid ...)`                                                       |
| Manual validation in functional router                                        | `ReviewValidator.java`, `ReviewHandler.addReview()`                                              |
| API Gateway programmatic routes + circuit breaker                             | `spring-reactive-gateway/config/GatewayRoutesConfig.java`                                        |
| API Gateway YAML routes + named filters                                       | `spring-reactive-gateway/src/main/resources/application.yml`                                     |
| GlobalFilter with correlation ID                                              | `spring-reactive-gateway/filter/GlobalLoggingFilter.java`                                        |
| Named [`GatewayFilterFactory`][GatewayFilterFactory] (pre-request enrichment) | `spring-reactive-gateway/filter/PreFilterGatewayFilterFactory.java`                              |
| Named `GatewayFilterFactory` (post-response timing)                           | `spring-reactive-gateway/filter/PostFilterGatewayFilterFactory.java`                             |
| Circuit breaker fallback controller                                           | `spring-reactive-gateway/controller/FallbackController.java`                                     |
| Resilience4j CB + time limiter configuration                                  | `spring-reactive-gateway/src/main/resources/application.yml`                                     |
| `httpclient` wiretap + connect/response timeout                               | `spring-reactive-gateway/src/main/resources/application.yml`                                     |
| [`StepVerifier`][StepVerifier] unit tests                                     | `FluxFlowTest.java`, `MonoFlowTest.java`, `CombineMonoFluxTest.java`                             |
| [`@WebFluxTest`][WebFluxTest] controller slice tests                          | `MovieInfoControllerTest.java`, `ServerSentEventTest.java`                                       |
| [`@SpringBootTest`][SpringBootTest] + Testcontainers                          | `MovieInfoControllerInt.java`, `ReviewInt.java`, `ReviewRepositoryInt.java`                      |
| WireMock contract test                                                        | `MoviesControllerWireMockInt.java`                                                               |
| Actuator + Prometheus metrics                                                 | `application.yml` in each service + root `pom.xml`                                               |
| Testcontainers macOS Docker Desktop fix                                       | Root `pom.xml` Surefire `<argLine>` and `<environmentVariables>`                                 |
| R2DBC reactive relational access                                              | `spring-reactive-service-r2dbc/repository/GenreRepository.java`                                  |
| Reactive transactions ([`TransactionalOperator`][TransactionalOperator])      | `spring-reactive-service-r2dbc/service/GenreService.java`                                        |
| Reactive bulk insert (`saveAll(Flux<T>)`)                                     | `GenreService.createBatch()`                                                                     |
| MongoDB field projection (CQRS-lite read model)                               | `spring-reactive-service-info/projection/MovieInfoProjectionRepository.java`                     |
| Reactive cache-aside with Redis                                               | `spring-reactive-service-info/cache/MovieInfoCacheService.java`                                  |
| Transactional outbox pattern                                                  | `spring-reactive-service-info/outbox/OutboxService.java`, `OutboxEvent.java`                     |
| Reactive WebSocket (bidirectional, shared sink)                               | `spring-reactive-service-info/websocket/MovieInfoWebSocketHandler.java`                          |
| Reactor [`Context`][Context] → SLF4J `MDC` bridging                           | `spring-reactive-service-info/util/ReactiveLogger.java`                                          |
| [`WebFilter`][WebFilter] request-id propagation via Reactor `Context`         | `spring-reactive-gateway/filter/RequestIdWebFilter.java`                                         |
| JWT authentication at the gateway edge                                        | `spring-reactive-gateway/filter/JwtAuthenticationWebFilter.java`, `TokenUtil.java`               |
| Redis-backed distributed rate limiting                                        | `spring-reactive-gateway/config/RateLimiterConfig.java` + `application.yml` `RequestRateLimiter` |
| Canary / weighted routing                                                     | `spring-reactive-gateway/src/main/resources/application.yml` — `Weight=movie-info-group` routes  |
| Resilience4j bulkhead (semaphore + thread-pool)                               | `spring-reactive-gateway/src/main/resources/application.yml`                                     |

<!-- Library classes mentioned above, linked to their source at the versions this project builds with. -->

[BlockingQueue]: https://github.com/openjdk/jdk/blob/jdk-27-ga/src/java.base/share/classes/java/util/concurrent/BlockingQueue.java
[CompletableFuture]: https://github.com/openjdk/jdk/blob/jdk-27-ga/src/java.base/share/classes/java/util/concurrent/CompletableFuture.java
[Connection]: https://github.com/openjdk/jdk/blob/jdk-27-ga/src/java.sql/share/classes/java/sql/Connection.java
[Context]: https://github.com/reactor/reactor-core/blob/v3.8.7/reactor-core/src/main/java/reactor/util/context/Context.java
[Controller]: https://github.com/spring-projects/spring-framework/blob/v7.0.9/spring-context/src/main/java/org/springframework/stereotype/Controller.java
[CreatedDate]: https://github.com/spring-projects/spring-data-commons/blob/4.1.1/src/main/java/org/springframework/data/annotation/CreatedDate.java
[DispatcherHandler]: https://github.com/spring-projects/spring-framework/blob/v7.0.9/spring-webflux/src/main/java/org/springframework/web/reactive/DispatcherHandler.java
[Document]: https://github.com/spring-projects/spring-data-mongodb/blob/5.1.1/spring-data-mongodb/src/main/java/org/springframework/data/mongodb/core/mapping/Document.java
[Duration]: https://github.com/openjdk/jdk/blob/jdk-27-ga/src/java.base/share/classes/java/time/Duration.java
[EnableR2dbcAuditing]: https://github.com/spring-projects/spring-data-relational/blob/4.1.1/spring-data-r2dbc/src/main/java/org/springframework/data/r2dbc/config/EnableR2dbcAuditing.java
[Flow]: https://github.com/openjdk/jdk/blob/jdk-27-ga/src/java.base/share/classes/java/util/concurrent/Flow.java
[Flux]: https://github.com/reactor/reactor-core/blob/v3.8.7/reactor-core/src/main/java/reactor/core/publisher/Flux.java
[FluxFlatMap]: https://github.com/reactor/reactor-core/blob/v3.8.7/reactor-core/src/main/java/reactor/core/publisher/FluxFlatMap.java
[Function]: https://github.com/openjdk/jdk/blob/jdk-27-ga/src/java.base/share/classes/java/util/function/Function.java
[GatewayFilterChain]: https://github.com/spring-cloud/spring-cloud-gateway/blob/v5.0.3/spring-cloud-gateway-server-webflux/src/main/java/org/springframework/cloud/gateway/filter/GatewayFilterChain.java
[GatewayFilterFactory]: https://github.com/spring-cloud/spring-cloud-gateway/blob/v5.0.3/spring-cloud-gateway-server-webflux/src/main/java/org/springframework/cloud/gateway/filter/factory/GatewayFilterFactory.java
[GetMapping]: https://github.com/spring-projects/spring-framework/blob/v7.0.9/spring-web/src/main/java/org/springframework/web/bind/annotation/GetMapping.java
[Hooks]: https://github.com/reactor/reactor-core/blob/v3.8.7/reactor-core/src/main/java/reactor/core/publisher/Hooks.java
[Id]: https://github.com/spring-projects/spring-data-commons/blob/4.1.1/src/main/java/org/springframework/data/annotation/Id.java
[Jackson2JsonRedisSerializer]: https://github.com/spring-projects/spring-data-redis/blob/4.1.1/src/main/java/org/springframework/data/redis/serializer/Jackson2JsonRedisSerializer.java
[JavaTimeModule]: https://github.com/FasterXML/jackson-modules-java8/blob/jackson-modules-java8-2.21.5/datetime/src/main/java/com/fasterxml/jackson/datatype/jsr310/JavaTimeModule.java
[List]: https://github.com/openjdk/jdk/blob/jdk-27-ga/src/java.base/share/classes/java/util/List.java
[LocalDate]: https://github.com/openjdk/jdk/blob/jdk-27-ga/src/java.base/share/classes/java/time/LocalDate.java
[Map]: https://github.com/openjdk/jdk/blob/jdk-27-ga/src/java.base/share/classes/java/util/Map.java
[MessageMapping]: https://github.com/spring-projects/spring-framework/blob/v7.0.9/spring-messaging/src/main/java/org/springframework/messaging/handler/annotation/MessageMapping.java
[MockServerRequest]: https://github.com/spring-projects/spring-framework/blob/v7.0.9/spring-test/src/main/java/org/springframework/mock/web/reactive/function/server/MockServerRequest.java
[MongoRepository]: https://github.com/spring-projects/spring-data-mongodb/blob/5.1.1/spring-data-mongodb/src/main/java/org/springframework/data/mongodb/repository/MongoRepository.java
[Mono]: https://github.com/reactor/reactor-core/blob/v3.8.7/reactor-core/src/main/java/reactor/core/publisher/Mono.java
[MonoSubscribeOn]: https://github.com/reactor/reactor-core/blob/v3.8.7/reactor-core/src/main/java/reactor/core/publisher/MonoSubscribeOn.java
[ObjectMapper]: https://github.com/FasterXML/jackson-databind/blob/jackson-databind-2.21.5/src/main/java/com/fasterxml/jackson/databind/ObjectMapper.java
[Optional]: https://github.com/openjdk/jdk/blob/jdk-27-ga/src/java.base/share/classes/java/util/Optional.java
[Order]: https://github.com/spring-projects/spring-framework/blob/v7.0.9/spring-core/src/main/java/org/springframework/core/annotation/Order.java
[Ordered]: https://github.com/spring-projects/spring-framework/blob/v7.0.9/spring-core/src/main/java/org/springframework/core/Ordered.java
[PathVariable]: https://github.com/spring-projects/spring-framework/blob/v7.0.9/spring-web/src/main/java/org/springframework/web/bind/annotation/PathVariable.java
[Publisher]: https://github.com/reactive-streams/reactive-streams-jvm/blob/v1.0.4/api/src/main/java/org/reactivestreams/Publisher.java
[Query]: https://github.com/spring-projects/spring-data-mongodb/blob/5.1.1/spring-data-mongodb/src/main/java/org/springframework/data/mongodb/repository/Query.java
[Query (org.springframework.data.r2dbc.repository)]: https://github.com/spring-projects/spring-data-relational/blob/4.1.1/spring-data-r2dbc/src/main/java/org/springframework/data/r2dbc/repository/Query.java
[ReactiveRedisTemplate]: https://github.com/spring-projects/spring-data-redis/blob/4.1.1/src/main/java/org/springframework/data/redis/core/ReactiveRedisTemplate.java
[ReactorDebugAgent]: https://github.com/reactor/reactor-core/blob/v3.8.7/reactor-tools/src/main/java/reactor/tools/agent/ReactorDebugAgent.java
[RequestBody]: https://github.com/spring-projects/spring-framework/blob/v7.0.9/spring-web/src/main/java/org/springframework/web/bind/annotation/RequestBody.java
[RequestMapping]: https://github.com/spring-projects/spring-framework/blob/v7.0.9/spring-web/src/main/java/org/springframework/web/bind/annotation/RequestMapping.java
[RestController]: https://github.com/spring-projects/spring-framework/blob/v7.0.9/spring-web/src/main/java/org/springframework/web/bind/annotation/RestController.java
[RestTemplate]: https://github.com/spring-projects/spring-framework/blob/v7.0.9/spring-web/src/main/java/org/springframework/web/client/RestTemplate.java
[ResultSet]: https://github.com/openjdk/jdk/blob/jdk-27-ga/src/java.sql/share/classes/java/sql/ResultSet.java
[RouterFunction]: https://github.com/spring-projects/spring-framework/blob/v7.0.9/spring-webflux/src/main/java/org/springframework/web/reactive/function/server/RouterFunction.java
[Scheduled]: https://github.com/spring-projects/spring-framework/blob/v7.0.9/spring-context/src/main/java/org/springframework/scheduling/annotation/Scheduled.java
[Schedulers]: https://github.com/reactor/reactor-core/blob/v3.8.7/reactor-core/src/main/java/reactor/core/scheduler/Schedulers.java
[SecurityContextHolder]: https://github.com/spring-projects/spring-security/blob/7.1.1/core/src/main/java/org/springframework/security/core/context/SecurityContextHolder.java
[ServerHttpRequest]: https://github.com/spring-projects/spring-framework/blob/v7.0.9/spring-web/src/main/java/org/springframework/http/server/reactive/ServerHttpRequest.java
[ServerRequest]: https://github.com/spring-projects/spring-framework/blob/v7.0.9/spring-webflux/src/main/java/org/springframework/web/reactive/function/server/ServerRequest.java
[ServerSentEvent]: https://github.com/spring-projects/spring-framework/blob/v7.0.9/spring-web/src/main/java/org/springframework/http/codec/ServerSentEvent.java
[ServerWebExchange]: https://github.com/spring-projects/spring-framework/blob/v7.0.9/spring-web/src/main/java/org/springframework/web/server/ServerWebExchange.java
[Service]: https://github.com/spring-projects/spring-framework/blob/v7.0.9/spring-context/src/main/java/org/springframework/stereotype/Service.java
[ServiceConnection]: https://github.com/spring-projects/spring-boot/blob/v4.1.1/core/spring-boot-testcontainers/src/main/java/org/springframework/boot/testcontainers/service/connection/ServiceConnection.java
[SimpleUrlHandlerMapping]: https://github.com/spring-projects/spring-framework/blob/v7.0.9/spring-webflux/src/main/java/org/springframework/web/reactive/handler/SimpleUrlHandlerMapping.java
[Sinks]: https://github.com/reactor/reactor-core/blob/v3.8.7/reactor-core/src/main/java/reactor/core/publisher/Sinks.java
[SpringBootTest]: https://github.com/spring-projects/spring-boot/blob/v4.1.1/core/spring-boot-test/src/main/java/org/springframework/boot/test/context/SpringBootTest.java
[Statement]: https://github.com/openjdk/jdk/blob/jdk-27-ga/src/java.sql/share/classes/java/sql/Statement.java
[StepVerifier]: https://github.com/reactor/reactor-core/blob/v3.8.7/reactor-test/src/main/java/reactor/test/StepVerifier.java
[String]: https://github.com/openjdk/jdk/blob/jdk-27-ga/src/java.base/share/classes/java/lang/String.java
[Table]: https://github.com/spring-projects/spring-data-relational/blob/4.1.1/spring-data-relational/src/main/java/org/springframework/data/relational/core/mapping/Table.java
[Tailable]: https://github.com/spring-projects/spring-data-mongodb/blob/5.1.1/spring-data-mongodb/src/main/java/org/springframework/data/mongodb/repository/Tailable.java
[Thread]: https://github.com/openjdk/jdk/blob/jdk-27-ga/src/java.base/share/classes/java/lang/Thread.java
[ThreadLocal]: https://github.com/openjdk/jdk/blob/jdk-27-ga/src/java.base/share/classes/java/lang/ThreadLocal.java
[Transactional]: https://github.com/spring-projects/spring-framework/blob/v7.0.9/spring-tx/src/main/java/org/springframework/transaction/annotation/Transactional.java
[TransactionalOperator]: https://github.com/spring-projects/spring-framework/blob/v7.0.9/spring-tx/src/main/java/org/springframework/transaction/reactive/TransactionalOperator.java
[TransactionSynchronizationManager]: https://github.com/spring-projects/spring-framework/blob/v7.0.9/spring-tx/src/main/java/org/springframework/transaction/reactive/TransactionSynchronizationManager.java
[Valid]: https://github.com/jakartaee/validation/blob/3.1.1/src/main/java/jakarta/validation/Valid.java
[Value]: https://github.com/spring-projects/spring-framework/blob/v7.0.9/spring-beans/src/main/java/org/springframework/beans/factory/annotation/Value.java
[WebClient]: https://github.com/spring-projects/spring-framework/blob/v7.0.9/spring-webflux/src/main/java/org/springframework/web/reactive/function/client/WebClient.java
[WebClientResponseException]: https://github.com/spring-projects/spring-framework/blob/v7.0.9/spring-webflux/src/main/java/org/springframework/web/reactive/function/client/WebClientResponseException.java
[WebExchangeBindException]: https://github.com/spring-projects/spring-framework/blob/v7.0.9/spring-web/src/main/java/org/springframework/web/bind/support/WebExchangeBindException.java
[WebFilter]: https://github.com/spring-projects/spring-framework/blob/v7.0.9/spring-web/src/main/java/org/springframework/web/server/WebFilter.java
[WebFluxTest]: https://github.com/spring-projects/spring-boot/blob/v4.1.1/module/spring-boot-webflux-test/src/main/java/org/springframework/boot/webflux/test/autoconfigure/WebFluxTest.java
[WebSocketHandler]: https://github.com/spring-projects/spring-framework/blob/v7.0.9/spring-webflux/src/main/java/org/springframework/web/reactive/socket/WebSocketHandler.java
[WebTestClient]: https://github.com/spring-projects/spring-framework/blob/v7.0.9/spring-test/src/main/java/org/springframework/test/web/reactive/server/WebTestClient.java
