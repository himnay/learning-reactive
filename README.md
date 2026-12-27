# <span style="color:hsl(136,80%,58%)">Learning Reactive — Spring WebFlux & Project Reactor</span>

<img src="image/reactor-logo.png" alt="Project Reactor" title="Logo: Project Reactor (reactor/projectreactor.io), Apache-2.0" width="260"/>

This repository teaches reactive programming on the JVM in three steps. It starts with small Project Reactor examples that need no server. It then uses the same operators in four Spring WebFlux services that talk to MongoDB, PostgreSQL, Redis and each other. Finally it puts a gateway in front of them that handles login tokens, rate limits and failing backends.

The document follows the same path: why reactive code exists (§2–3), how Reactor works (§4–5), how the services are built (§6–19), and how to test and run them (§20–22).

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

The project is a Maven build with six modules. Each one can be read on its own:

```
learning-reactive/
├── non-spring-reactive-reactor-core/     # Reactor operators, no Spring
├── spring-reactive-service-info/         # Movies: annotated controllers, MongoDB, SSE, WebSocket, outbox, Redis cache
├── spring-reactive-service-review/       # Reviews: functional routes, MongoDB
├── spring-reactive-service-movies/       # Joins a movie with its reviews over WebClient, no database
├── spring-reactive-service-r2dbc/        # Genres: PostgreSQL over R2DBC, reactive transactions
└── spring-reactive-gateway/              # Spring Cloud Gateway: JWT, rate limiting, circuit breakers, canary routes
```

If reactive code is new to you, read §2–4 next to `non-spring-reactive-reactor-core` and its tests, and come back to §5 later. If you know Reactor already, start at [§6](#5-system-architecture).

---

<a id="2-why-reactive-programming-exists"></a>
## <span style="color:hsl(189,80%,58%)">2. 🧵 <a name="h-02-why-reactive-programming-exists"><img src="images/icons/heading/README/02-why-reactive-programming-exists.svg" height="36" align="middle" alt="Why Reactive Programming Exists"></a></span>

### <span style="color:hsl(326,80%,58%)">The Problem with Blocking I/O</span>

A traditional Spring MVC application gives each HTTP request its own thread from a pool (Tomcat's default is 200). While the request waits for a database or another service, its thread waits too. It keeps its memory but does no work.

```
Thread 1:   ──[request]──[WAITING FOR DB 80ms]──[response]──
Thread 2:   ──[request]──[WAITING FOR HTTP 120ms]──[response]──
Thread 3:   ──[request]──[WAITING FOR DB 60ms]──[response]──
...
Request 201: ─── QUEUED — can't start until one of the above finishes ───
```

With enough slow calls, all 200 threads are waiting at the same moment. New requests queue up although the CPU has almost nothing to do.

### <span style="color:hsl(104,80%,58%)">The Non-Blocking I/O Answer</span>

Non-blocking I/O doesn't keep a thread waiting. A thread sends the query, registers what should happen with the answer, and moves on to another request. When the answer arrives, the thread that looks after that connection picks it up and continues.

```
Thread 1: [start A]→[start B]→[answer for A: finish A]→[start D]→...
Thread 2: [start C]→[start E]→[answer for C: finish C]→[answer for E: finish E]→...
```

A handful of threads, about one per CPU core, can serve thousands of open connections.

The price is the programming style. Code can no longer say "call, wait, continue"; it has to describe what happens *when* a value arrives. Project Reactor gives that description a readable form, and the rest of this document is about it.

### <span style="color:hsl(241,80%,58%)">When Reactive Wins</span>

<img src="images/tables/README/when-reactive-wins.webp" width="700" alt="Table: When Reactive Wins (Many concurrent users, mostly waiting for I/O, One request that calls several services, Long-lived streams (SSE, WebSocket), A fast producer and a slow consumer)">

<details><summary>Table as text (to search, copy and use the links)</summary>

<!-- title: When Reactive Wins -->
| Scenario | Benefit |
|---|---|
| Many concurrent users, mostly waiting for I/O | Few threads and little memory |
| One request that calls several services | The calls run at the same time, without a thread for each ([`Mono.zip`][Mono]) |
| Long-lived streams (SSE, WebSocket) | An open connection doesn't occupy a thread |
| A fast producer and a slow consumer | Backpressure: the consumer decides how much it receives |

</details>

### <span style="color:hsl(19,80%,58%)">When Reactive Does NOT Win</span>

- CPU-bound work such as image processing: the threads are busy computing, not waiting.
- Simple CRUD with few users: the extra complexity buys nothing.
- Libraries that block inside: one blocking call on an event-loop thread stalls every connection of that thread ([§10](#9-spring-webflux-deep-dive)).

[§23](#22-pros-and-cons-of-reactive-programming) weighs this up again, once you have seen what the code looks like.

---

<a id="3-the-reactive-streams-specification"></a>
## <span style="color:hsl(156,80%,58%)">3. 📨 <a name="h-03-the-reactive-streams-specification"><img src="images/icons/heading/README/03-the-reactive-streams-specification.svg" height="36" align="middle" alt="The Reactive Streams Specification"></a></span>

If a producer pushes data to a consumer, one question comes up at once: what if the consumer is slower? **Reactive Streams** is a small JVM specification that answers it. The consumer asks for a number of items, and the producer may never send more than that. This is called **backpressure**.

The specification has four interfaces:

<img src="images/tables/README/the-specification-has-four-interfaces.webp" width="700" alt="Table: The specification has four interfaces (Publisher, Subscriber, Subscription, Processor)">

<details><summary>Table as text (to search, copy and use the links)</summary>

<!-- title: The specification has four interfaces -->
| Interface | Job | Methods |
|---|---|---|
| `Publisher<T>` | produces items | `subscribe(subscriber)` |
| `Subscriber<T>` | consumes items | `onSubscribe`, `onNext`, `onError`, `onComplete` |
| `Subscription` | connects one subscriber to one publisher | `request(n)`, `cancel()` |
| `Processor<T,R>` | is both, a stage in the middle | all of the above |

</details>

A conversation between the two always has the same order:

<img src="images/diagrams/readme-01-the-reactive-streams-specification.jpg" width="682" alt="The Reactive Streams Specification">

`onError` can take the place of `onComplete`. Either one ends the stream, and nothing follows it.

Java has the same four interfaces inside [`java.util.concurrent.Flow`][Flow] since version 9. Because Project Reactor, RxJava and Akka Streams all follow the specification, a stream from one library can be consumed by another. Spring WebFlux is built on Reactor but accepts any [`Publisher<T>`][Publisher].

---

<a id="4-project-reactor--mono-and-flux"></a>
## <span style="color:hsl(71,80%,58%)">4. 🧵 <a name="h-04-project-reactor-mono-and-flux"><img src="images/icons/heading/README/04-project-reactor-mono-and-flux.svg" height="36" align="middle" alt="Project Reactor — Mono and Flux"></a></span>

Project Reactor is the implementation of Reactive Streams that Spring WebFlux is built on. It has two publisher types, and both come with a large set of operators.

### <span style="color:hsl(209,80%,58%)">Mono\<T\></span>

[`Mono<T>`][Mono] emits **at most one item**, then completes, or it fails with an error. It fits a lookup by id, a single HTTP response, or any asynchronous call with one result.

<p align="center">
  <img src="image/reactor-mono.png" alt="Mono marble diagram: at most one item on the timeline, then completion or an error" width="560"/>
</p>

<p align="center"><sub>A <code>Mono</code> emits at most one item, then completes or errors. Diagram: <a href="https://projectreactor.io/docs/core/release/reference/">Project Reactor</a> marble diagram, Apache-2.0.</sub></p>

```java
Mono<String>    greeting = Mono.just("Hello World");
Mono<MovieInfo> info     = repository.findById("abc123"); // 0 or 1 result
Mono<Void>      deleted  = repository.deleteById("abc123"); // no item, only "done" or an error
```

### <span style="color:hsl(346,80%,58%)">Flux\<T\></span>

[`Flux<T>`][Flux] emits **any number of items**, then completes or fails. It fits a list of documents, a stream of events, or a collection that is processed item by item.

<p align="center">
  <img src="image/reactor-flux.png" alt="Flux marble diagram: items on a left-to-right timeline, an operator box transforming them, completion bar or error cross" width="600"/>
</p>

<p align="center"><sub>How to read the marble diagrams in the Reactor javadoc: items flow left to right, the box is the operator, | is completion and X an error. Diagram: <a href="https://projectreactor.io/docs/core/release/reference/">Project Reactor</a> marble diagram, Apache-2.0.</sub></p>

```java
Flux<String>    names     = Flux.just("Alice", "Bob", "Carol");
Flux<MovieInfo> allMovies = repository.findAll();                 // N results
Flux<Long>      ticker    = Flux.interval(Duration.ofSeconds(1)); // never ends
```

### <span style="color:hsl(6,80%,58%)">The Subscription Contract</span>

**Nothing happens until someone subscribes.** A chain of operators is only a description of work:

```java
Flux<String> pipeline = repository.findAll()
    .filter(m -> m.year() > 2000)
    .map(m -> m.name().toUpperCase());
// No query has run yet.

pipeline.subscribe(); // now it runs
```

In WebFlux you return the `Mono` or `Flux` from the controller and the framework subscribes to it. Forgetting this is the most common mistake in reactive code. A `repository.save(x);` on a line of its own, neither returned nor chained, saves nothing and reports no error.

### <span style="color:hsl(124,80%,58%)">Cold vs Hot Publishers</span>

A **cold** publisher starts from the beginning for each subscriber. `repository.findAll()` is cold: two subscribers cause two queries.

A **hot** publisher is one live source that all subscribers share. Whoever arrives late misses what was sent before, unless the source replays it. The [`Sinks`][Sinks] behind this project's live streams are hot ([§11](#10-server-sent-events-and-sinks)).

```java
// Cold: each subscriber runs the query again
Flux<MovieInfo> cold = repository.findAll();

// Hot: all subscribers share one stream; this kind replays the past to a late one
Sinks.Many<MovieInfo> sink = Sinks.many().replay().all();
Flux<MovieInfo> hot = sink.asFlux();
```

### <span style="color:hsl(261,80%,58%)">Operator Catalogue — What This Project Uses</span>

The core module has a class for each group of operators. Every method is a small, separate example, and the test class of the same name shows what it emits.

#### <span style="color:hsl(39,80%,58%)">Transformation</span>

<p align="center">
  <img src="image/reactor-flatMapForFlux.png" alt="flatMap marble diagram: each source item becomes an inner publisher whose items are merged, possibly interleaved, into the output" width="520"/>
</p>

<p align="center"><sub><code>flatMap</code> subscribes to the inner publishers eagerly and merges their items, so their order can mix. Diagram: <a href="https://projectreactor.io/docs/core/release/reference/">Project Reactor</a> marble diagram, Apache-2.0.</sub></p>

<img src="images/tables/README/transformation.webp" width="700" alt="Table: Transformation (map, flatMap, concatMap, transform)">

<details><summary>Table as text (to search, copy and use the links)</summary>

<!-- title: Transformation -->
| Operator | What it does | See |
|---|---|---|
| `map` | Turns each item into another one, synchronously | `FluxFlow` |
| `flatMap` | Starts an asynchronous step per item, many at once, and merges the results as they arrive | `FluxFlow`, `MovieInfoController.createMovieInfo` |
| `concatMap` | The same step, but one item at a time, so the order is kept | `FluxFlow`, `OutboxService` |
| `transform` | Applies a reusable [`Function<Flux<T>, Flux<R>>`][Function] to the pipeline | `FluxFlow` |

</details>

The difference between `flatMap` and `concatMap` shows as soon as the inner steps take time. Here each name becomes a stream of letters with random delays:

```
flatMap:    H N I A M Y A N A S K U    both names run at once, so the letters mix (one possible result)
concatMap:  H I M A N S U N A Y A K    the second name starts when the first is complete
```

`concatMap` pays for the order with time, because nothing overlaps.

#### <span style="color:hsl(176,80%,58%)">Filtering</span>

<img src="images/tables/README/filtering.webp" width="700" alt="Table: Filtering (filter, defaultIfEmpty, switchIfEmpty)">

<details><summary>Table as text (to search, copy and use the links)</summary>

<!-- title: Filtering -->
| Operator | What it does |
|---|---|
| `filter` | Drops items that don't match |
| `defaultIfEmpty` | Emits a fixed value if the source was empty |
| `switchIfEmpty` | Subscribes to another publisher if the source was empty |

</details>

#### <span style="color:hsl(314,80%,58%)">Combination (demonstrated in `CombineMonoFlux`)</span>

<img src="images/tables/README/combination-demonstrated-in-combinemonoflux.webp" width="700" alt="Table: Combination (demonstrated in CombineMonoFlux) (Flux.concat / concatWith, Flux.merge / mergeWith, Flux.mergeSequential, Flux.zip / zipWith)">

<details><summary>Table as text (to search, copy and use the links)</summary>

<!-- title: Combination (demonstrated in CombineMonoFlux) -->
| Operator | Behaviour | Order preserved? |
|---|---|---|
| [`Flux.concat`][Flux] / `concatWith` | Subscribes to the second source after the first has completed | Yes |
| `Flux.merge` / `mergeWith` | Subscribes to both at once, emits items as they arrive | No |
| `Flux.mergeSequential` | Subscribes to both at once, but emits the first source's items first | Yes |
| `Flux.zip` / `zipWith` | Pairs the first items, then the second ones, and so on; ends with the shorter source | Yes |

</details>

#### <span style="color:hsl(91,80%,58%)">Error Handling</span>

An error is a signal, too. It travels down the pipeline past every `map` and `flatMap` until one of these operators, or the subscriber, handles it:

<img src="images/tables/README/error-handling.webp" width="700" alt="Table: Error Handling (onErrorReturn, onErrorResume, onErrorMap, retryWhen, doOnError)">

<details><summary>Table as text (to search, copy and use the links)</summary>

<!-- title: Error Handling -->
| Operator | Behaviour |
|---|---|
| `onErrorReturn` | Emits a fixed value instead, then completes |
| `onErrorResume` | Continues with another publisher |
| `onErrorMap` | Replaces the error with another one |
| `retryWhen` | Subscribes to the source again, with a configurable pause |
| `doOnError` | Looks at the error (for a log line) and passes it on unchanged |

</details>

#### <span style="color:hsl(229,80%,58%)">Lifecycle Hooks</span>

The `doOn…` operators watch a pipeline without changing it:

```java
.doOnSubscribe(sub -> log.info("Subscribed"))
.doOnNext(item -> log.debug("Item: {}", item))
.doOnError(ex -> log.error("Error", ex))
.doFinally(signal -> log.info("Ended with {}", signal))  // onComplete, onError or cancel
```

#### <span style="color:hsl(271,80%,58%)">More examples in the core module</span>

<img src="images/tables/README/more-examples-in-the-core-module.webp" width="860" alt="Table: More examples in the core module (FluxCreationOperators, DeferOperators, BackpressureOperators, BatchingOperators, CachingOperators, SchedulerOperators, ParallelOperators, ContextOperators, RecursiveOperators, …)">

<details><summary>Table as text (to search, copy and use the links)</summary>

<!-- title: More examples in the core module -->
| Class | Question it answers |
|---|---|
| `FluxCreationOperators` | How do I turn callbacks or a loop into a `Flux`? (`create`, `push`, `generate`, `interval`) |
| `DeferOperators` | How do I make sure code runs per subscriber and not while the pipeline is built? (`defer`, `fromCallable`) |
| `BackpressureOperators` | What happens to items nobody asked for yet? (buffer, drop, latest, `limitRate`) |
| `BatchingOperators` | How do I group items? (`buffer`, `window`, `groupBy`, `scan`, `reduce`) |
| `CachingOperators` | How do several subscribers share one result? (`cache`, `share`, `replay`) |
| `SchedulerOperators`, `ParallelOperators` | Which thread runs what? (`publishOn`, `subscribeOn`, `parallel`) |
| `ContextOperators` | How do I pass a value such as a request id along without a parameter? |
| `RecursiveOperators` | How do I walk a tree whose children load asynchronously? (`expand`) |
| `ResourceOperators` | How do I close a resource even on an error or a cancel? (`using`, `usingWhen`, `doFinally`) |

</details>

---

<a id="reactor-internals"></a>

<a id="5--internals-reactor-core-38"></a>
## <span style="color:hsl(270,70%,62%)">5. 🔬 <a name="h-05-internals-reactor-core-3-8"><img src="images/icons/heading/README/05-internals-reactor-core-3-8.svg" height="36" align="middle" alt="Internals: Reactor Core 3.8"></a></span>

The previous section showed *what* `Mono` and `Flux` do. This one opens the library and shows *how*. You don't need it
to use Reactor, but it explains why a pipeline does nothing until it is subscribed, where threads change, and what the
long stack traces mean. The class names are those of `reactor-core` 3.8.8, which Spring Boot 4.1.2 brings in (as of 2026).

<a id="reactor-internals-1"></a>

### <span style="color:hsl(20,80%,58%)">5.1 Package map</span>

<img src="images/tables/README/package-map.webp" width="860" alt="Table: Package map (org.reactivestreams (JDK Flow equivalent), reactor.core, reactor.core.publisher, reactor.core.scheduler, reactor.util.concurrent, reactor.util.context)">

<details><summary>Table as text (to search, copy and use the links)</summary>

<!-- title: Package map -->
| Package | Key types | Job |
|---|---|---|
| `org.reactivestreams` (JDK `Flow` equivalent) | `Publisher`, `Subscriber`, `Subscription`, `Processor` | the 4-interface Reactive Streams contract |
| `reactor.core` | `CorePublisher`, `CoreSubscriber`, `Fuseable` (+ `QueueSubscription`, `ConditionalSubscriber`, `ScalarCallable`), `Disposable`, `Scannable` | Reactor's extensions of the contract |
| `reactor.core.publisher` | `Flux` (148 `Flux*` classes), `Mono` (118 `Mono*`), `InternalFluxOperator`, `Operators`, `Sinks`, `Hooks`, `ConnectableFlux` | the operators — one class per operator, e.g. `FluxMap` + `MapSubscriber` |
| `reactor.core.scheduler` | `Schedulers`, `Scheduler`, `Worker`, `ParallelScheduler`, `BoundedElasticScheduler`, `SingleScheduler` | where work runs |
| `reactor.util.concurrent` | `Queues` (`SMALL_BUFFER_SIZE` 256, `XS_BUFFER_SIZE` 32; SPSC/MPSC queues) | the bounded queues behind prefetch |
| `reactor.util.context` | `Context`, `ContextView` | immutable per-subscription key/value map |

</details>

<a id="reactor-internals-2"></a>

### <span style="color:hsl(80,80%,50%)">5.2 Design</span>

<img src="images/diagrams/readme-02-design.jpg" width="953" alt="Design">

- ***An operator is two objects*** — a `Publisher` that remembers its `source` (built at ***assembly***), and a
  `Subscriber`+`Subscription` pair created per ***subscription*** that sits between upstream and downstream.
  `MapSubscriber` is both: downstream sees it as its `Subscription`, upstream as its `Subscriber`.
- ***A pipeline is a linked list*** — `Flux.range(1,10).filter(…).map(…)` is
  `FluxMap(source = FluxFilter(source = FluxRange))`. Nothing runs until `subscribe()`.

<a id="reactor-internals-3"></a>

### <span style="color:hsl(300,70%,60%)">5.3 Assembly, subscription, execution — sequence</span>

A pipeline lives through three phases. **Assembly** only creates the operator objects, each remembering its source.
**Subscription** travels from the last operator up to the source, and each operator adds its own subscriber on the way.
**Execution** then runs in both directions: requests go up, items come down.

The diagram follows `Flux.range(1, 10).filter(odd).map(x -> x * 10)`, already assembled, with a subscriber that asks
for two items:

<img src="images/diagrams/readme-03-assembly-subscription-execution-sequence.jpg" width="991" alt="Assembly, subscription, execution — sequence">

- ***A dropped item doesn't count*** — the subscriber asked for two and gets two, so `filter` must make up for every item
  it drops. ***`subscribe(lambda)`*** asks for `Long.MAX_VALUE` items, which means "no limit".
- ***Each `subscribe()` repeats phases two and three*** — with a new chain of subscribers and a new run of the source.
  With `WebClient` that is a second HTTP call. `share()`, `publish().autoConnect()` and `cache()` avoid it.
- ***The `Context` belongs to the subscriber*** — it is a small key/value map, and `contextWrite` adds to it while the
  subscription travels up. Only operators *above* a `contextWrite` can read its value, so it must come below them.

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

<img src="images/tables/README/threading-schedulers-publishon-subscribeon.webp" width="860" alt="Table: Threading: schedulers, publishOn, subscribeOn (Schedulers.parallel(), Schedulers.boundedElastic(), Schedulers.single(), Schedulers.immediate(), Reactor Netty event loop)">

<details><summary>Table as text (to search, copy and use the links)</summary>

<!-- title: Threading: schedulers, publishOn, subscribeOn -->
| Scheduler | Threads | Use |
|---|---|---|
| `Schedulers.parallel()` | `reactor.schedulers.defaultPoolSize` = CPU count | CPU-bound work |
| `Schedulers.boundedElastic()` | cap `10 × CPU` threads, `100 000` queued tasks per thread, idle TTL 60 s; on Java 21+ virtual threads if `reactor.schedulers.defaultBoundedElasticOnVirtualThreads=true` | wrapping ***blocking*** calls (JDBC, files, legacy clients) |
| `Schedulers.single()` | 1 | serial, low-latency work |
| `Schedulers.immediate()` | caller | no switch |
| Reactor Netty event loop | CPU count, at least 4; owned by the server/client | all WebFlux/WebClient I/O — never block here |

</details>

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

Two neighbouring operators can sometimes share work instead of handing every item over with `onNext`. Reactor calls
this fusion, and it happens at two moments:

- ***Macro fusion (assembly time)*** — several operators become one. `Flux.just(x).publishOn(s)` turns into a single
  `FluxSubscribeOnValue`, because one known value needs no queue, and a chain of `concatWith` calls becomes one
  `FluxConcatArray`. Neighbouring `map`s and `filter`s are *not* merged.
- ***Micro fusion (subscription time)*** — adjacent operators negotiate a mode through `Fuseable.QueueSubscription`:
  `SYNC` (downstream pulls with `poll()` from the upstream's own queue, no `onNext`), `ASYNC` (upstream signals
  "data available", downstream `poll()`s), `NONE`; `THREAD_BARRIER` vetoes fusion across a thread switch. Fusion
  removes a queue and the per-item `onNext`/`request` overhead between, e.g., `range → map → publishOn`.

<a id="reactor-internals-8"></a>

### <span style="color:hsl(30,80%,55%)">5.8 Sinks (hot sources used for SSE)</span>

A sink lets ordinary code push items into a `Flux`. [§11](#10-server-sent-events-and-sinks) compares the kinds and shows
how the services use them; what matters here is what happens at the moment of pushing.

- ***One emission at a time*** — signals must never overlap (5.6). If two threads emit at once, the sink refuses one
  of them with `FAIL_NON_SERIALIZED`.
- ***`tryEmitNext(v)`*** — returns the result (`OK`, `FAIL_NON_SERIALIZED`, `FAIL_OVERFLOW`, `FAIL_TERMINATED`, …) and
  does nothing else. If the caller ignores a failure, the item is lost.
- ***`emitNext(v, handler)`*** — asks an `EmitFailureHandler` whether to try again.
  `EmitFailureHandler.busyLooping(duration)` repeats a refused concurrent emission until the time is up, which suits web
  requests that emit from several event-loop threads.
- ***`Sinks.one()` and `Sinks.empty()`*** — are the counterparts for a `Mono`: they emit a single value, or only the
  completion.

<a id="reactor-internals-9"></a>

### <span style="color:hsl(340,70%,60%)">5.9 Debugging assembly</span>

- ***`Hooks.onOperatorDebug()`*** — records a stack trace at every operator ***assembly*** so errors show where the
  failing pipeline was built; expensive, dev only. ***`checkpoint("name")`*** does it for one spot.
- ***`ReactorDebugAgent`*** (from `reactor-tools`) — gets the same information by changing the bytecode when classes
  load, which is cheap enough for production. The core module has the dependency but doesn't switch the agent on.
- ***`Hooks.enableAutomaticContextPropagation()`*** — bridges Reactor `Context` and `ThreadLocal`s (MDC, tracing)
  through Micrometer `context-propagation`.

<a id="reactor-internals-10"></a>

### <span style="color:hsl(0,70%,60%)">5.10 Design patterns and principles in Reactor</span>

<img src="images/tables/README/design-patterns-and-principles-in-reactor.webp" width="758" alt="Table: Design patterns and principles in Reactor (Observer / Publish–Subscribe (with demand), Decorator (operator chain), Builder / fluent API, Lazy evaluation, Iterator, inverted, Queue-drain (work-in-progress …)">

<details><summary>Table as text (to search, copy and use the links)</summary>

<!-- title: Design patterns and principles in Reactor -->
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

</details>

---

<a id="5-system-architecture"></a>
## <span style="color:hsl(144,80%,58%)">6. 🏗️ <a name="h-06-system-architecture"><img src="images/icons/heading/README/06-system-architecture.svg" height="36" align="middle" alt="System Architecture"></a></span>

### <span style="color:hsl(281,80%,58%)">Runtime Topology</span>

A client talks only to the gateway on port 8765. The gateway checks the login token and the rate limit and then forwards the request to the service that owns the URL. The services contain nothing but their own domain logic.

<img src="images/diagrams/readme-04-runtime-topology.jpg" width="812" alt="Runtime Topology">

The genre service has no gateway route yet, so it is called on its own port. The info service also contains a Redis cache, but no endpoint uses it so far ([§16](#15-reactive-caching-with-redis)).

### <span style="color:hsl(59,80%,50%)">Request Flow Through the Gateway</span>

`GET /v1/movies/1` touches most of the system, so it is a good request to follow once from end to end:

<img src="images/diagrams/readme-05-request-flow-through-the-gateway.jpg" width="1000" alt="Request Flow Through the Gateway">

No thread waits at any arrow. While the movies service has two calls open, its event-loop threads serve other requests.

---

<a id="6-module-breakdown"></a>
## <span style="color:hsl(196,80%,58%)">7. 🏗️ <a name="h-07-module-breakdown"><img src="images/icons/heading/README/07-module-breakdown.svg" height="36" align="middle" alt="Module Breakdown"></a></span>

Each module teaches one part of the picture. This section says where to start reading in the code and which later section explains the idea behind it.

### <span style="color:hsl(334,80%,58%)">Module 1: `non-spring-reactive-reactor-core`</span>

Plain Reactor without Spring, a server or a database. [§4](#4-project-reactor--mono-and-flux) lists its classes. Start with `FluxFlow` and `FluxFlowTest`, then `CombineMonoFlux`.

The package `advanced` in the test folder shows three tools of `reactor-test`: virtual time, `TestPublisher` and `PublisherProbe` ([§20](#19-testing-strategy)).

### <span style="color:hsl(111,80%,58%)">Module 2: `spring-reactive-service-info`</span>

Port 8080. The service for movies, and the one with the most features. It is written in the **annotation style**: `api/MovieInfoApi` is an interface that holds all mapping annotations, and `router/MovieInfoController` implements it.

<img src="images/tables/README/module-2-spring-reactive-service-info.webp" width="700" alt="Table: Module 2: spring-reactive-service-info (CRUD on MongoDB, with validation, Live stream of new movies (SSE), Live stream straight from the database, Short summaries instead of whole documents, Redis cache, not …)">

<details><summary>Table as text (to search, copy and use the links)</summary>

<!-- title: Module 2: spring-reactive-service-info -->
| Topic | Code | Explained in |
|---|---|---|
| CRUD on MongoDB, with validation | `MovieInfoController`, `MovieInfoServiceImpl` | [§10](#9-spring-webflux-deep-dive), [§15](#14-reactive-persistence--mongodb-and-r2dbcpostgresql), [§19](#18-validation-and-error-handling) |
| Live stream of new movies (SSE) | `MovieInfoController.getMovieInfoStream` | [§11](#10-server-sent-events-and-sinks) |
| Live stream straight from the database | `MovieInfoRepository.findWithTailableCursorBy` | [§15](#14-reactive-persistence--mongodb-and-r2dbcpostgresql) |
| Short summaries instead of whole documents | `projection/` | [§15](#14-reactive-persistence--mongodb-and-r2dbcpostgresql) |
| Redis cache, not used by an endpoint yet | `cache/` | [§16](#15-reactive-caching-with-redis) |
| Events that survive a broker failure | `outbox/` | [§17](#16-transactional-outbox-pattern) |
| WebSocket broadcast | `websocket/` | [§18](#17-reactive-websocket) |
| A request id in log lines, across threads | `util/ReactiveLogger` | below |

</details>

`GET /v1/mono`, `/v1/flux` and `/v1/stream` are the "hello world" endpoints: one value, three values, and a counter that never ends.

**A request id in log lines.** Logging frameworks keep such values in the MDC, which belongs to one thread. A reactive pipeline may change threads between any two operators, so a value put into the MDC at the start is lost later, or shows up in somebody else's log line. `ReactiveLogger` therefore keeps it in the Reactor [`Context`][Context], which travels with the subscription, and copies it into the MDC only while one log statement runs:

```java
mono.doOnEach(withMdc("correlationId", movie -> log.info("Saved {}", movie)))
    .transform(withCorrelationId("abc-123"))   // below the code that reads it
```

It uses `doOnEach` because the signals it receives carry the `Context`; `doOnNext` sees only the item.

### <span style="color:hsl(249,80%,58%)">Module 3: `spring-reactive-service-review`</span>

Port 8081. The service for reviews, also on MongoDB, but written in the **functional style**: `router/ReviewRouter` lists the routes as plain Java, and `handler/ReviewHandler` answers them. Read it next to the info service to compare the two styles ([§10](#9-spring-webflux-deep-dive)). It has [its own README](spring-reactive-service-review/README.md).

### <span style="color:hsl(26,80%,58%)">Module 4: `spring-reactive-service-movies`</span>

Port 8082. It owns no data. It calls the info and the review service at the same time with WebClient and joins the answers into one `Movie`. This is the place to study timeouts, retries and error mapping between services ([§12](#11-webclient--reactive-http)). It has [its own README](spring-reactive-service-movies/README.md).

### <span style="color:hsl(164,80%,58%)">Module 5: `spring-reactive-service-r2dbc`</span>

Port 8083. CRUD for movie genres on **PostgreSQL**. It shows that a relational database can be used without blocking, and how a transaction works when there is no thread to bind it to ([§15](#14-reactive-persistence--mongodb-and-r2dbcpostgresql)).

### <span style="color:hsl(301,80%,58%)">Module 6: `spring-reactive-gateway`</span>

Port 8765. The entry point for clients. It knows nothing about movies. It checks tokens, limits requests per user, forwards, and answers with a fallback when a service is down ([§13](#12-spring-cloud-gateway), [§14](#13-resilience-patterns)).

---

<a id="7-technology-stack"></a>
## <span style="color:hsl(79,80%,58%)">8. 🧰 <a name="h-08-technology-stack"><img src="images/icons/heading/README/08-technology-stack.svg" height="36" align="middle" alt="Technology Stack"></a></span>

Spring Boot manages most versions; Spring Cloud, Testcontainers and jjwt come from the parent POMs `super-pom` 1.2.2 and `learning-bom`. All versions as of 2026.

<img src="images/tables/README/technology-stack.webp" width="860" alt="Table: Technology Stack (Java, Spring Boot, Spring WebFlux, Project Reactor, Spring Cloud Gateway, Resilience4j, jjwt, MongoDB, PostgreSQL, Redis, Micrometer and Prometheus, Testcontainers, WireMock)">

<details><summary>Table as text (to search, copy and use the links)</summary>

<!-- title: Technology Stack -->
| Technology | Version | Role here |
|---|---|---|
| Java | 27 | records, pattern matching in `switch` |
| Spring Boot | 4.1.2 | configuration, embedded Netty, Actuator |
| Spring WebFlux | 7.0.10 | the web layer of all services |
| Project Reactor | 3.8.8 | `Mono`, `Flux`, `Sinks`, schedulers |
| Spring Cloud Gateway | 5.0.4 (Spring Cloud 2025.1.4) | routing and filters |
| Resilience4j | 2.3.0 | circuit breaker, time limiter and bulkhead in the gateway |
| `jjwt` | 0.13.0 | verifies the tokens |
| MongoDB | 8.0, reactive driver 5.8 | movies and reviews |
| PostgreSQL | 19 (Docker), 18 (tests), `r2dbc-postgresql` 1.1 | genres |
| Redis | 8 | rate-limit counters, cache example |
| Micrometer and Prometheus | from Spring Boot | metrics |
| Testcontainers | 2.0.5 | real databases in tests |
| WireMock | 3.13 | plays the other services in tests |

</details>

---

<a id="8-design-patterns-in-use"></a>
## <span style="color:hsl(216,80%,58%)">9. 🏗️ <a name="h-09-design-patterns-in-use"><img src="images/icons/heading/README/09-design-patterns-in-use.svg" height="36" align="middle" alt="Design Patterns in Use"></a></span>

Most of the design in this project follows a handful of known patterns. The table shows where to see each one.

<img src="images/tables/README/design-patterns-in-use.webp" width="860" alt="Table: Design Patterns in Use (Publish–subscribe, Interface for the HTTP contract, Router and handler, Event bus in memory, Aggregator, Retry with growing pauses, Chain of responsibility, Circuit breaker, bulkhead, …)">

<details><summary>Table as text (to search, copy and use the links)</summary>

<!-- title: Design Patterns in Use -->
| Pattern | The idea | Where |
|---|---|---|
| Publish–subscribe | The pipeline describes the work; whoever subscribes starts it and sets the pace | every `Mono` and `Flux`; WebFlux is the subscriber |
| Interface for the HTTP contract | One interface holds all mapping annotations, the controller implements it | `MovieInfoApi`, `MoviesApi` |
| Router and handler | A route table in code, separate from the code that answers | `ReviewRouter`, `ReviewHandler` |
| Event bus in memory | A sink takes events from any request and passes them to all open streams | [§11](#10-server-sent-events-and-sinks) |
| Aggregator | One service asks others and joins the answers, so the client needs one call | `MoviesController` |
| Retry with growing pauses | Give a failing service time to recover instead of hitting it again at once | [§12](#11-webclient--reactive-http) |
| Chain of responsibility | Each filter does one thing, then calls `chain.filter(...)` | [§13](#12-spring-cloud-gateway) |
| Circuit breaker, bulkhead | Stop calling a service that keeps failing; limit how many calls one service can occupy | [§14](#13-resilience-patterns) |
| Cache-aside | Ask the cache first, then the database, then fill the cache | [§16](#15-reactive-caching-with-redis) |
| Outbox | Save the event next to the data and publish it later | [§17](#16-transactional-outbox-pattern) |

</details>

---

<a id="9-spring-webflux-deep-dive"></a>
## <span style="color:hsl(14,80%,58%)">10. 🧵 <a name="h-10-spring-webflux-deep-dive"><img src="images/icons/heading/README/10-spring-webflux-deep-dive.svg" height="36" align="middle" alt="Spring WebFlux Deep Dive"></a></span>

### <span style="color:hsl(204,80%,58%)">The Event Loop — How Netty Handles Concurrency</span>

WebFlux runs on Netty. Netty has a small group of **event-loop threads**, one per CPU core and at least four. Every connection belongs to one of them for its whole life. This is what happens to a request:

1. The event-loop thread of the connection reads the request.
2. WebFlux calls your controller, which returns a `Mono` or `Flux`, and subscribes to it.
3. The pipeline sends its query or HTTP call and registers what to do with the answer.
4. The thread is free again and turns to its other connections.
5. When the answer arrives, the pipeline continues from there, and the response is written.

This only works while nobody blocks. [`Thread.sleep()`][Thread], a JDBC query or [`Mono.block()`][Mono] on an event-loop thread stops every connection that belongs to it.

### <span style="color:hsl(341,80%,58%)">Schedulers — Switching Thread Contexts</span>

Sometimes a blocking library can't be avoided. Then move the call to a thread that is allowed to wait:

```java
Mono.fromCallable(() -> legacyBlockingService.call())
    .subscribeOn(Schedulers.boundedElastic())            // runs the call on a thread meant for blocking
    .flatMap(result -> reactiveRepository.save(result)); // starts on that thread, but doesn't block it
```

[`Schedulers.boundedElastic()`][Schedulers] adds threads when needed, up to a limit, and drops them when idle. [§5.5](#reactor-internals-5) compares it with the others.

### <span style="color:hsl(151,80%,58%)">The Two Programming Models</span>

WebFlux offers two ways to write the endpoint itself. They run on the same engine and can do the same things.

#### <span style="color:hsl(289,80%,58%)">Annotation-based (info service)</span>

This looks like Spring MVC, except that the methods return [`Mono<T>`][Mono] or [`Flux<T>`][Flux]:

```java
@GetMapping("/v1/movieInfo/{movieInfoId}")
public Mono<ResponseEntity<MovieInfoDocument>> getMovieInfo(@PathVariable String movieInfoId) {
    return movieInfoService.getMovieById(movieInfoId)
        .map(doc -> ResponseEntity.ok().body(doc))
        .switchIfEmpty(Mono.just(ResponseEntity.notFound().build()));
}
```

An empty `Mono` becomes a response with status 200 and no body. The `switchIfEmpty` is what turns "not found" into a 404.

In this project the annotations sit on an interface (`MovieInfoApi`), so the whole HTTP contract can be read on one page.

#### <span style="color:hsl(66,80%,50%)">Functional (review service)</span>

Here the routes are data. A [`RouterFunction`][RouterFunction] maps requests to handler methods, and a handler takes a [`ServerRequest`][ServerRequest] and returns a `Mono<ServerResponse>`:

```java
route()
    .nest(path("/v1/reviews"), b -> b
        .POST("", handler::addReview)
        .GET("/stream", handler::getReviewsStream)   // before /{reviewId}, which would match it too
        .GET("/{reviewId}", handler::getReviews))
    .build();
```

Two differences matter in practice. Routes are tried **in the order they are written**, while annotated mappings are compared and the most specific one wins. And [`@Valid`][Valid] doesn't exist here, so the handler validates by itself ([§19](#18-validation-and-error-handling)).

---

<a id="10-server-sent-events-and-sinks"></a>
## <span style="color:hsl(119,80%,58%)">11. 🔹 <a name="h-11-server-sent-events-and-sinks"><img src="images/icons/heading/README/11-server-sent-events-and-sinks.svg" height="36" align="middle" alt="Server-Sent Events and Sinks"></a></span>

### <span style="color:hsl(256,80%,58%)">What is SSE?</span>

A normal response ends when the data is sent. With **Server-Sent Events** (SSE) the server keeps the response open and writes a new event whenever something happens. It is plain HTTP with the content type `text/event-stream`, goes only from server to client, and every browser can read it with `EventSource`. One event looks like this:

```
id:abc123
event:movie-info
data:{"movieInfoId":"abc123","name":"The Dark Knight","year":2008}
```

**NDJSON** (`application/x-ndjson`) is the simpler relative: one JSON object per line, without id or event name. It is easy to read for other services, but `EventSource` doesn't understand it.

This project uses both:

<img src="images/tables/README/this-project-uses-both.webp" width="700" alt="Table: This project uses both (GET /v1/movieInfo/stream, GET /v1/reviews/stream, GET /v1/movies/stream)">

<details><summary>Table as text (to search, copy and use the links)</summary>

<!-- title: This project uses both -->
| Endpoint | Format | A new client first gets |
|---|---|---|
| `GET /v1/movieInfo/stream` | SSE | all movies created since the service started |
| `GET /v1/reviews/stream` | NDJSON | the latest review |
| `GET /v1/movies/stream` | NDJSON | the same as the info stream, which it passes on |

</details>

### <span style="color:hsl(34,80%,58%)">How This Project Implements SSE</span>

New movies arrive in one request and must appear in many others, the open streams. A **sink** connects the two: the POST pushes the saved movie into it, and every stream subscribes to it.

```java
private final Sinks.Many<MovieInfoDocument> movieInfoSinks = Sinks.many().replay().all();

// POST /v1/movieInfo, after the save:
movieInfoSinks.emitNext(saved, Sinks.EmitFailureHandler.busyLooping(Duration.ofSeconds(1)));

// GET /v1/movieInfo/stream
public Flux<ServerSentEvent<MovieInfoDocument>> getMovieInfoStream() {
    return movieInfoSinks.asFlux()
        .map(doc -> ServerSentEvent.<MovieInfoDocument>builder()
            .id(doc.movieInfoId())
            .event("movie-info")
            .data(doc)
            .build());
}
```

**Why `emitNext` with a retry and not `tryEmitNext`?** Two requests can finish at the same moment on two threads. A sink accepts one emission at a time and refuses the other. `tryEmitNext` only reports that in its return value, so a movie would be saved but never appear in the stream. `busyLooping` tries again for up to a second, although the other emission takes only microseconds.

**A detail that looks like a hanging request:** WebFlux sends the response headers together with the first event. A client that opens an empty stream sees nothing at all, not even a status, until something happens.

The sink lives in the memory of one service instance. After a restart the history is gone, and a second instance would have its own.

### <span style="color:hsl(171,80%,58%)">Sink Strategies Compared</span>

<img src="images/tables/README/sink-strategies-compared.webp" width="700" alt="Table: Sink Strategies Compared (replay().all(), replay().limit(n), replay().latest(), multicast().onBackpressureBuffer(), multicast().directBestEffort(), unicast().onBackpressureBuffer())">

<details><summary>Table as text (to search, copy and use the links)</summary>

<!-- title: Sink Strategies Compared -->
| Sink | Subscribers | What a new subscriber gets |
|---|---|---|
| `replay().all()` | many | everything so far, then live events. The history is never deleted, so memory grows with every event |
| `replay().limit(n)` | many | the last n events, then live events |
| `replay().latest()` | many | the most recent event, then live events |
| `multicast().onBackpressureBuffer()` | many | live events only. The very first subscriber also gets what was buffered before it came |
| `multicast().directBestEffort()` | many | live events only; a slow subscriber misses some |
| `unicast().onBackpressureBuffer()` | exactly one | everything so far, then live events; a second subscriber gets an error |

</details>

`ServerSentEventTest` shows the difference between replay, multicast and unicast in three short tests.

`multicast().onBackpressureBuffer()` has a trap: by default it ends for good when its last subscriber leaves. [§18](#17-reactive-websocket) shows how to avoid that.

---

<a id="11-webclient--reactive-http"></a>
## <span style="color:hsl(86,80%,58%)">12. 🧵 <a name="h-12-webclient-reactive-http"><img src="images/icons/heading/README/12-webclient-reactive-http.svg" height="36" align="middle" alt="WebClient — Reactive HTTP"></a></span>

[`WebClient`][WebClient] is the non-blocking HTTP client of Spring. A call is a `Mono` or `Flux` like everything else, so nothing is sent until someone subscribes. The movies service uses it for all its work, and this section follows its call to the info service.

### <span style="color:hsl(224,80%,58%)">Building a Request</span>

```java
webClient.get()
    .uri(movieInfoUrl + "/{movieInfoId}", movieId)    // the template encodes the value
    .retrieve()
    .onStatus(HttpStatusCode::is4xxClientError, MovieInfoRestClient::clientError)
    .onStatus(HttpStatusCode::is5xxServerError, MovieInfoRestClient::serverError)
    .bodyToMono(MovieInfo.class)
    .retryWhen(Retry.backoff(3, Duration.ofSeconds(1))
        .filter(ex -> ex instanceof MoviesInfoServerException)
        .onRetryExhaustedThrow((spec, signal) -> signal.failure()));
```

### <span style="color:hsl(1,80%,58%)">Why `onStatus` Instead of Catching Exceptions Downstream</span>

Without `onStatus`, every 4xx and 5xx answer becomes the same [`WebClientResponseException`][WebClientResponseException]. `onStatus` turns each group into an exception of our own. The rest of the pipeline can then tell "the movie doesn't exist" from "the info service is broken" by type, retry only the second, and map each to its own status.

One trap hides here. The handler returns a `Mono<Throwable>`, and an **empty** `Mono` means "this is not an error". Code like `response.bodyToMono(String.class).map(MyException::new)` is empty whenever the error response has no body, and then a 500 is treated as a success without content. `ErrorMessages.of` in the movies service avoids that with `defaultIfEmpty`.

### <span style="color:hsl(139,80%,58%)">Retry Logic</span>

```
call 1 fails (5xx) → wait about 1s → call 2 fails → about 2s → call 3 fails → about 4s → call 4 fails → error
```

The pause doubles each time, so a service that is struggling gets more and more time. Reactor also varies each pause randomly, by up to 50 %, so that many clients don't come back at the same instant. Client errors (4xx) are not retried: the same request would fail again.

`onRetryExhaustedThrow` passes on the last real error. Without it the caller would get Reactor's own "retries exhausted" exception.

### <span style="color:hsl(181,80%,58%)">Timeouts</span>

A call without a timeout can wait forever. `WebClientConfig` sets two: one second to connect, and five seconds of silence while waiting for the response. The live stream has to switch the second one off, because silence is normal there ([movies README §7](spring-reactive-service-movies/README.md#7-the-sse-proxy-endpoint)).

---

<a id="12-spring-cloud-gateway"></a>
## <span style="color:hsl(54,80%,50%)">13. ☁️ <a name="h-13-spring-cloud-gateway"><img src="images/icons/heading/README/13-spring-cloud-gateway.svg" height="36" align="middle" alt="Spring Cloud Gateway"></a></span>

### <span style="color:hsl(191,80%,58%)">What the Gateway Does</span>

Spring Cloud Gateway is a WebFlux application whose job is to forward requests. Clients then need one address and one token check instead of four, and the services stay simple. For each request it does three things: find the **route**, run the **filters**, and call the service.

### <span style="color:hsl(329,80%,58%)">Route Matching</span>

A route consists of an id, one or more **predicates** (does this request belong here?), filters and a target address. The gateway tries the routes in ascending `order` and takes the first one whose predicates all match. This project needs only `Path` and `Weight`, but there are others, such as `Method=GET,POST` or `Header=X-Version, \d+` (the header must be a number).

This project defines its routes in two places, and the gateway merges them into one list:

<img src="images/tables/README/route-matching.webp" width="700" alt="Table: Route Matching (Used for, Order, Strength)">

<details><summary>Table as text (to search, copy and use the links)</summary>

<!-- title: Route Matching -->
| | Java, `GatewayRoutesConfig` | YAML, `application.yml` |
|---|---|---|
| Used for | normal requests, with circuit breaker and retry | live streams, and the canary profile |
| Order | 0 | -2 (streams), -1 (canary) |
| Strength | typed and refactored by the IDE | can be changed per environment without a new build |

</details>

```java
.route("movie-info-service", r -> r
    .path("/v1/movieInfo/**", "/v1/movieInfos")
    .filters(f -> commonFilters(f)
        .circuitBreaker(c -> c
            .setName("movieInfoCB")
            .setFallbackUri("forward:/fallback/movieInfo"))
        .retry(config -> config
            .setRetries(3)
            .setStatuses(INTERNAL_SERVER_ERROR, SERVICE_UNAVAILABLE)))
    .uri(infoServiceUrl))
```

```yaml
- id: movie-info-sse
  uri: ${services.info-url:http://localhost:8080}
  order: -2
  predicates:
    - Path=/v1/movieInfo/stream,/v1/movieInfo/tailable
  filters:
    - AddRequestHeader=X-Gateway-Source, spring-reactive-gateway
  metadata:
    response-timeout: -1        # a stream may stay silent for any time
```

`/v1/movieInfo/stream` also matches the Java route `/v1/movieInfo/**`. The lower order makes the YAML route win, which matters because the Java route would cut the stream off ([§14](#13-resilience-patterns)). `GatewayConfigurationTest` checks which route each path takes.

### <span style="color:hsl(159,80%,58%)">Filter Types</span>

Filters run in this order:

<img src="images/tables/README/filters-run-in-this-order.webp" width="700" alt="Table: Filters run in this order (1, 2, –, 3, 4, 5)">

<details><summary>Table as text (to search, copy and use the links)</summary>

<!-- title: Filters run in this order -->
| Step | Filter | What it does |
|---|---|---|
| 1 | `RequestIdWebFilter` | keeps the client's `X-Request-Id` or creates one, and also puts it into the Reactor [`Context`][Context] |
| 2 | `JwtAuthenticationWebFilter` | checks the token, answers 401 or sets `X-User-Id` |
| – | *the route is chosen* | |
| 3 | `GlobalLoggingFilter` | logs request and response with the time taken, adds `X-Correlation-Id` to both |
| 4 | common route filters | security headers, rate limit, `X-Gateway-Source` |
| 5 | circuit breaker, then retry | Java routes only; the movies route has no retry |

</details>

The first two are [`WebFilter`][WebFilter]s. They belong to WebFlux and run for every request, even if no route matches it. `GlobalLoggingFilter` is a gateway `GlobalFilter` and runs for every routed request. The others are attached to single routes.

**Default filters don't reach every route.** The `default-filters` in `application.yml` are added only to routes that are defined in YAML. Routes built in Java don't get them, and nothing warns you about it. That's why `commonFilters(...)` in `GatewayRoutesConfig` adds the same filters to the Java routes.

**The order numbers have a pitfall.** `Ordered.HIGHEST_PRECEDENCE` is the smallest integer. Subtracting 1 from it overflows to the largest one and puts the filter last, so the two `WebFilter`s use `+ 1` and `+ 10`.

**Many filters are built in.** Besides the ones used here, two are needed often: `StripPrefix=1` removes the first part of the path before forwarding, and `RewritePath=/old/(?<seg>.*), /$\{seg}` changes the path with a regular expression.

#### <span style="color:hsl(41,80%,58%)">Writing your own route filter</span>

`PreFilterGatewayFilterFactory` and `PostFilterGatewayFilterFactory` are examples of filters that a YAML route can list by name. The name is the class name without `GatewayFilterFactory`, so a route would say `- name: PreFilter`. No route uses them at the moment.

`PreFilter` changes the request before it is forwarded: it adds `X-Request-Start` with the current time. `PostFilter` changes the response: it reads that header and adds `X-Response-Time-Ms`. It has to do so in `beforeCommit`, because response headers can't be changed once the response is on its way.

### <span style="color:hsl(14,80%,58%)">Checking the Token</span>

A client logs in elsewhere and sends its token as `Authorization: Bearer <jwt>`. A **JWT** is a small JSON document with a signature. The gateway knows the secret behind the signature and can verify the token without asking anyone.

`JwtAuthenticationWebFilter` does the following for each request:

1. It removes any `X-User-Id` header the client sent. The rate limiter and the services trust this header, so only the gateway may set it.
2. It lets public paths pass: `/actuator/**`, `/fallback/**` and `/v1/public/**`. It also lets CORS preflight requests pass, which browsers always send without a token.
3. It verifies the signature and the expiry date. If something is wrong, it answers `401` at once, and no service sees the request.
4. It puts the user name from the token into `X-User-Id` and continues.

The services don't check tokens themselves. In a real deployment they must therefore not be reachable from outside.

### <span style="color:hsl(127,80%,58%)">Redis-Backed Rate Limiting</span>

Each user has a **token bucket** for each route: it holds up to 20 tokens and gains 10 per second, and a request costs one. An empty bucket means `429 Too Many Requests`. A user can thus send a short burst of 20 to a route, but on average only 10 requests per second. Using up the movies bucket leaves the reviews bucket full.

The buckets live in Redis, not in the gateway's memory. Several gateway instances then share the same count.

```java
@Bean
public RedisRateLimiter redisRateLimiter() {
    return new RedisRateLimiter(10, 20, 1);   // refill per second, bucket size, cost of a request
}
```

`userKeyResolver` decides whose bucket is used: the user in `X-User-Id`, or the IP address when there is no user. If Redis is down, the limiter lets every request through instead of rejecting all of them.

### <span style="color:hsl(264,80%,58%)">Canary / Weighted Routing</span>

A **canary release** gives a new version a small share of the real traffic before everyone gets it. The `canary` profile sends 20 % of the movie-info requests to a second instance:

```yaml
- id: movie-info-canary-v2
  uri: ${services.info-url-v2:http://localhost:8090}
  order: -1
  predicates:
    - Path=/v1/movieInfo/**,/v1/movieInfos
    - Weight=movie-info-group, 20      # movie-info-stable has the same group and 80
  filters:
    - AddRequestHeader=X-Canary, true
    # … circuit breaker and retry, as on the Java route
```

The choice is random for every request, so one user can meet both versions. The profile is off by default, because without a second instance on port 8090 a fifth of the requests would fail. Switch it on with `--spring.profiles.active=local,canary`.

### <span style="color:hsl(276,80%,58%)">Gateway-Level HTTP Client Configuration</span>

```yaml
spring:
  cloud:
    gateway:
      server:
        webflux:
          httpclient:
            wiretap: true          # with logging.level.reactor.netty=DEBUG, logs every byte
            connect-timeout: 1000  # milliseconds to open the connection
            response-timeout: 5s   # time until the response headers arrive
```

Mind the path. Since Spring Cloud Gateway 5 these settings are read only below `spring.cloud.gateway.server.webflux`. The same keys directly below `spring.cloud.gateway`, as older articles show them, are ignored without a warning. That switches off the YAML routes, the default filters, CORS and the timeouts.

---

<a id="13-resilience-patterns"></a>
## <span style="color:hsl(42,80%,58%)">14. 🛡️ <a name="h-14-resilience-patterns"><img src="images/icons/heading/README/14-resilience-patterns.svg" height="36" align="middle" alt="Resilience Patterns"></a></span>

What should the gateway do when a service is slow or down? If it keeps calling, requests pile up, and one broken service slows down everything. The gateway combines four measures against that.

### <span style="color:hsl(267,80%,58%)">Time limits</span>

A call that takes too long is given up. There are two clocks per route:

<img src="images/tables/README/a-call-that-takes-too-long-is-given-up-there-are-t.webp" width="700" alt="Table: A call that takes too long is given up. There are two clocks per route (movie info, reviews, movies, streams)">

<details><summary>Table as text (to search, copy and use the links)</summary>

<!-- title: A call that takes too long is given up. There are two clocks per route -->
| Route | Response headers must arrive within | The whole exchange may take |
|---|---|---|
| movie info, reviews | 5 s (`response-timeout`) | 5 s (`timelimiter`) |
| movies | 10 s | 10 s |
| streams | no limit | no limit |

</details>

The movies route waits longer because that service retries its own calls, which takes about 7 seconds ([§12](#11-webclient--reactive-http)).

### <span style="color:hsl(309,80%,58%)">Retry</span>

On the movie-info and review routes the gateway repeats a failed GET up to three times, without a pause. That helps against a short hiccup, such as a dropped connection. POST, PUT and DELETE are not repeated, since the first attempt may have been carried out.

The movies route has no gateway retry. Its service already retries, and retries on both levels would multiply: 4 × 4 calls for one request.

### <span style="color:hsl(179,80%,58%)">Circuit Breaker States</span>

Retries and time limits deal with one request. A **circuit breaker** remembers the last ten calls of a route. If at least half of them failed, it opens, and for ten seconds requests get the fallback at once, without a call:

<img src="images/diagrams/readme-06-circuit-breaker-states.jpg" width="567" alt="Circuit Breaker States">

```yaml
resilience4j:
  circuitbreaker:
    instances:
      movieInfoCB:
        slidingWindowSize: 10                        # look at the last 10 calls
        failureRateThreshold: 50                     # percent
        waitDurationInOpenState: 10s
        permittedNumberOfCallsInHalfOpenState: 3     # test calls
        automaticTransitionFromOpenToHalfOpenEnabled: true
```

**What counts as a failure?** Only a call that ends without a response: connection refused, a dropped connection, a timeout. A service that answers with a 500 has answered, so the gateway passes the 500 on and the breaker counts a success. To count such answers as failures too, list the codes with `setStatusCodes(...)` on the circuit breaker filter.

### <span style="color:hsl(94,80%,58%)">Fallback Controller</span>

When a call fails or the circuit is open, the breaker forwards the request inside the gateway to `/fallback/{service}`. `FallbackController` answers with `503 Service Unavailable` and a readable message. Its mappings accept every HTTP method, because the forward keeps the original one.

### <span style="color:hsl(232,80%,58%)">Bulkhead</span>

A ship is divided by bulkheads so that one leak doesn't sink it. Here the word means a limit on the number of calls that may be open to one service at a time. If the info service hangs, it can occupy at most ten calls:

```yaml
resilience4j:
  bulkhead:
    instances:
      movieInfoCB: { maxConcurrentCalls: 10, maxWaitDuration: 0ms }
```

The instance needs the **same name as the circuit breaker**. Spring Cloud looks it up by that name and uses a default of 25 calls if it finds none. With `maxWaitDuration: 0ms`, call number eleven goes to the fallback immediately.

### <span style="color:hsl(309,80%,58%)">Why SSE Routes Have No Circuit Breaker</span>

The breaker's time limit covers the whole exchange, and a stream is supposed to stay open. After five seconds the breaker would cut it off and count a failure. The stream routes therefore have neither breaker nor retry.

---

<a id="14-reactive-persistence--mongodb-and-r2dbcpostgresql"></a>
## <span style="color:hsl(9,80%,58%)">15. 🗄️ <a name="h-15-reactive-persistence-mongodb-and-r2dbc-postgresql"><img src="images/icons/heading/README/15-reactive-persistence-mongodb-and-r2dbc-postgresql.svg" height="36" align="middle" alt="Reactive Persistence — MongoDB and R2DBC/PostgreSQL"></a></span>

### <span style="color:hsl(147,80%,58%)">Why Reactive MongoDB</span>

A non-blocking web layer is of little use if every query blocks a thread. Spring Data therefore has a second kind of repository, built on MongoDB's reactive driver. In the code only the return type changes:

```java
List<MovieInfoDocument> findByYear(Integer year);   // MongoRepository: the thread waits
Flux<MovieInfoDocument> findByYear(Integer year);   // ReactiveMongoRepository: the thread moves on
```

In both cases Spring Data derives the query from the method name.

### <span style="color:hsl(284,80%,58%)">Java Records as `@Document`</span>

A document is a plain Java record:

```java
@Document
public record MovieInfoDocument(
    @Id String movieInfoId,
    @NotBlank String name,
    @NotNull @Positive Integer year,
    @NotNull List<@NotBlank String> cast,
    @JsonProperty("release_date") LocalDate releaseDate   // the name in the JSON, not in MongoDB
) {}
```

A record can't change after it was loaded, which suits code where several threads may touch it. An update creates a new record with the same id, as `MovieInfoServiceImpl.upsertMovieInfo` does.

### <span style="color:hsl(62,80%,50%)">MongoDB Field Projections — a CQRS-Lite Read Model</span>

A list view often needs three fields of a document that has many more. `MovieInfoProjectionRepository` asks MongoDB for just those and maps them to a smaller record:

```java
@Query(value = "{}", fields = "{ 'movieInfoId': 1, 'name': 1, 'year': 1 }")
Flux<MovieSummary> findAllSummaries();
```

`cast` and `release_date` then never leave the database. Having one model for writing and another for reading is the basic idea of **CQRS**, here in its smallest form.

### <span style="color:hsl(331,80%,58%)">A Live Stream from the Database</span>

`GET /v1/movieInfo/tailable` streams new movies without a sink. It uses a **tailable cursor**: a query that stays open at the end of the result and returns each document that is inserted later.

```java
@Tailable
Flux<MovieInfoDocument> findWithTailableCursorBy();
```

Because MongoDB itself is the source, this also shows movies that another instance of the service has saved. The sink in [§11](#10-server-sent-events-and-sinks) can't do that.

The price is high, though. Tailable cursors need a **capped collection**, which has a fixed size and deletes its oldest documents when it is full. `MovieInfoCappedCollectionInitializer` creates the movie collection with room for 500 documents or 1 MB. Movie number 501 therefore silently removes the first one. That is fine for a demo, but a real service would keep its data in a normal collection.

### <span style="color:hsl(199,80%,58%)">Why R2DBC Instead of Blocking JDBC</span>

JDBC can't be made non-blocking: `executeQuery()` returns the result, so the thread has to wait for it. **R2DBC** is a separate driver interface in which a query returns a [`Publisher`][Publisher] of rows. On top of it, Spring Data offers the same style of repository as for MongoDB:

```java
public interface GenreRepository extends ReactiveCrudRepository<Genre, Long> {

    Flux<Genre> findByNameContainingIgnoreCase(String name);

    @Query("SELECT * FROM genres WHERE created_at > NOW() - INTERVAL '1 day' ORDER BY created_at DESC")
    Flux<Genre> findRecentGenres();
}
```

It is much less than JPA. There is no lazy loading, no change tracking and no mapping of relations.

One rule deserves attention. `save()` decides by the id: without one it inserts, with one it updates that row. `GenreService.create` drops any id the client sent, because otherwise a POST could overwrite an existing genre.

[`@EnableR2dbcAuditing`][EnableR2dbcAuditing] fills the [`@CreatedDate`][CreatedDate] field on insert.

### <span style="color:hsl(337,80%,58%)">Reactive Transactions Without a ThreadLocal Connection</span>

With JDBC, [`@Transactional`][Transactional] opens a connection and binds it to the current thread. Every query on that thread then belongs to the transaction. In a reactive pipeline there is no such thread, so Spring keeps the transaction in the Reactor [`Context`][Context] instead, where every step of the pipeline can find it. [`TransactionalOperator`][TransactionalOperator] marks which part belongs together:

```java
public Flux<Genre> createBatch(List<Genre> genres) {
    return txOperator.transactional(
        repository.saveAll(Flux.fromIterable(genres).map(this::withoutId)));
}
```

If the wrapped pipeline fails, everything in it is rolled back. `@Transactional` also works on methods that return a `Mono` or `Flux`; the operator makes the limits visible in the code.

**Items can arrive before the commit.** A transactional `Flux` emits each saved row at once. If the third insert fails, the caller has already seen two rows that are now rolled back. For an HTTP response that would mean a `201 Created` followed by a broken body. `GenreController.createBatch` therefore collects the rows with `collectList()` and answers only when the outcome is known: `201` with all rows, or `409 Conflict` for a duplicate name with nothing saved.

---

<a id="15-reactive-caching-with-redis"></a>
## <span style="color:hsl(114,80%,58%)">16. ⚡ <a name="h-16-reactive-caching-with-redis"><img src="images/icons/heading/README/16-reactive-caching-with-redis.svg" height="36" align="middle" alt="Reactive Caching with Redis"></a></span>

### <span style="color:hsl(252,80%,58%)">Cache-Aside, Non-Blocking End to End</span>

Reading the same movie from MongoDB again and again is wasted work. With **cache-aside**, the application asks the cache first, goes to the database only on a miss, and then stores the result for the next reader. `MovieInfoCacheService` does this with [`ReactiveRedisTemplate`][ReactiveRedisTemplate]:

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

<img src="images/diagrams/readme-07-cache-aside-non-blocking-end-to-end.jpg" width="907" alt="Cache-Aside, Non-Blocking End to End">

The caller passes the database query as a `Mono`. That looks as if the query ran every time, but a `Mono` is only a description. `switchIfEmpty` subscribes to it only on a miss.

**This class is an example that no endpoint uses yet.** All reads of the info service go to MongoDB. To use it, wrap the lookup in `getMovieById` with `getOrLoad`, and call `evict(id)` after every update and delete.

### <span style="color:hsl(29,80%,58%)">Serialization Detail: Records and `LocalDate`</span>

Redis stores bytes, so `ReactiveRedisConfig` has to say how a movie becomes bytes. It uses [`JacksonJsonRedisSerializer`][JacksonJsonRedisSerializer], which is based on Jackson 3. Dates are written as readable text such as `"2008-07-18"` without further setup. Jackson 2 needed an extra module for that.

### <span style="color:hsl(167,80%,58%)">TTL and Eviction</span>

An entry expires after ten minutes. Without `evict` after a write, readers could see the old movie for that long.

`getAll()` is for demonstration only. It uses the Redis command `KEYS`, which looks at every key while all other clients wait. Production code would use `SCAN`, which works in small steps.

---

<a id="16-transactional-outbox-pattern"></a>
## <span style="color:hsl(304,80%,58%)">17. 🧩 <a name="h-17-transactional-outbox-pattern"><img src="images/icons/heading/README/17-transactional-outbox-pattern.svg" height="36" align="middle" alt="Transactional Outbox Pattern"></a></span>

### <span style="color:hsl(82,80%,58%)">The Dual-Write Problem</span>

A service saves a movie and should then tell others about it through a message broker such as Kafka. These are two systems, and either write can fail on its own. If the service crashes in between, the movie exists but nobody ever hears of it. If it sends the message first, others may hear of a movie that was never saved.

### <span style="color:hsl(219,80%,58%)">How This Project's Outbox Works</span>

The idea of the **outbox** is to write the event into the same database as the data. A separate job, the relay, publishes it later and marks it as sent. The broker may then be down for an hour without losing anything.

<img src="images/diagrams/readme-08-how-this-project-s-outbox-works.jpg" width="1000" alt="How This Project&#x27;s Outbox Works">

```java
@Scheduled(fixedDelay = 5000)
public Flux<OutboxEvent> relayPendingEvents() {
    return outboxRepository.findByStatus(OutboxEvent.PENDING)
            .concatMap(event -> { /* publish, then save as SENT */ });
}
```

The method **returns** the `Flux` instead of subscribing to it. Spring then subscribes and starts the five-second delay only after the stream has completed. If the method called `subscribe()` itself, it would end at once. A slow run would be overtaken by the next one, and both would publish the same events.

### <span style="color:hsl(170,80%,58%)">What It Guarantees, and What Is Missing Here</span>

The relay publishes **at least once**. If it crashes after publishing but before saving `SENT`, the event goes out again on the next run. Consumers must therefore be able to receive the same event twice.

The first half is weaker in this project. The movie and the event are saved one after the other and not in one transaction, so a crash between the two still loses the event. The complete pattern puts both into a single database transaction. MongoDB supports that only on a replica set, and the `docker-compose.yml` here starts a single server.

---

<a id="17-reactive-websocket"></a>
## <span style="color:hsl(134,80%,58%)">18. 🧵 <a name="h-18-reactive-websocket"><img src="images/icons/heading/README/18-reactive-websocket.svg" height="36" align="middle" alt="Reactive WebSocket"></a></span>

### <span style="color:hsl(272,80%,58%)">WebSocket vs. SSE</span>

With SSE only the server sends. A **WebSocket** is open in both directions: after an HTTP handshake, client and server can send messages at any time. It is the right choice for a chat or a shared editor. For a list that updates itself, SSE is simpler, and browsers reconnect by themselves.

### <span style="color:hsl(49,80%,50%)">`MovieInfoWebSocketHandler` — Broadcast Chat-Style Fan-Out</span>

The info service has a small broadcast on `ws://localhost:8080/ws/movieInfo`: what one client sends, all clients receive, the sender included.

<img src="images/diagrams/readme-09-movieinfowebsockethandler-broadcast-chat-style.jpg" width="1000" alt="MovieInfoWebSocketHandler — Broadcast Chat-Style Fan-Out">

```java
private final Sinks.Many<String> messageSink =
        Sinks.many().multicast().onBackpressureBuffer(Queues.SMALL_BUFFER_SIZE, false);

public Mono<Void> handle(WebSocketSession session) {
    Mono<Void> receive = session.receive()
            .map(WebSocketMessage::getPayloadAsText)
            .doOnNext(this::broadcast)
            .then();

    Mono<Void> send = session.send(messageSink.asFlux()
            .onBackpressureBuffer(Queues.SMALL_BUFFER_SIZE, BufferOverflowStrategy.DROP_OLDEST)
            .map(session::textMessage));

    return Mono.zip(receive, send).then();
}
```

Three lines need an explanation.

**`onBackpressureBuffer(…, false)`** on the sink switches off `autoCancel`. By default, a multicast sink ends when its last subscriber leaves, and it stays ended. The first client could then chat, disconnect, and every later client would be thrown out immediately.

**`onBackpressureBuffer(…, DROP_OLDEST)`** in `send` gives each client a buffer of its own. A multicast sink moves only as fast as its slowest subscriber, so without this one client that stops reading would soon hold up all the others. Now it loses its own oldest messages, and nobody else notices.

**`Mono.zip(receive, send)`** subscribes to both directions at once. The connection stays open as long as the returned `Mono` hasn't completed. `send` never completes by itself, because the sink doesn't. When the client leaves, `receive` completes, and `zip` then cancels `send`, since a pair is no longer possible.

`WebSocketConfig` connects the handler to its URL. The mapping has the highest precedence, so it sees the request before the controller mappings do.

---

<a id="18-validation-and-error-handling"></a>
## <span style="color:hsl(187,80%,58%)">19. ⚠️ <a name="h-19-validation-and-error-handling"><img src="images/icons/heading/README/19-validation-and-error-handling.svg" height="36" align="middle" alt="Validation and Error Handling"></a></span>

### <span style="color:hsl(324,80%,58%)">Bean Validation (`@RestController` style)</span>

The rules are annotations on the record ([§15](#14-reactive-persistence--mongodb-and-r2dbcpostgresql)), and [`@Valid`][Valid] on the parameter makes Spring check them:

```java
@PostMapping("/v1/movieInfo")
Mono<MovieInfoDocument> createMovieInfo(@RequestBody @Valid MovieInfoDocument movieInfoDocument);
```

If a rule is broken, the controller method isn't called. Spring raises a [`WebExchangeBindException`][WebExchangeBindException], and the `GlobalExceptionHandler` turns it into a `400` that lists all messages.

`POST /v1/movieInfo/batch` is an exception. It takes a `Flux` of movies without `@Valid`, so its items are not checked.

### <span style="color:hsl(102,80%,58%)">Manual Validation (Functional Router style)</span>

A functional handler reads the body itself, so there is no parameter for `@Valid`. The review service calls its own `ReviewValidator` as a step of the pipeline:

```java
.doOnNext(reviewValidator::validate)   // throws ReviewDataException if a rule is broken
```

### <span style="color:hsl(239,80%,58%)">Error Propagation in Reactive Pipelines</span>

Throwing inside an operator is fine. Reactor catches the exception and sends it down the pipeline as an error signal, just like [`Mono.error(...)`][Mono]:

```java
repository.findById(id)
    .switchIfEmpty(Mono.error(new ReviewNotFoundException("Review not found for " + id)))
    .flatMap(ServerResponse.ok()::bodyValue)   // skipped if there was an error
```

What no operator handles reaches the framework, which asks the exception handler of the service:

<img src="images/tables/README/error-propagation-in-reactive-pipelines.webp" width="700" alt="Table: Error Propagation in Reactive Pipelines (info, movies, review, r2dbc)">

<details><summary>Table as text (to search, copy and use the links)</summary>

<!-- title: Error Propagation in Reactive Pipelines -->
| Service | Mechanism | Answers |
|---|---|---|
| info, movies | [`@RestControllerAdvice`][RestControllerAdvice] | 400 for invalid input; movies passes on a 4xx from the info service |
| review | `ErrorWebExceptionHandler`, because the advice covers only annotated controllers | 400, 404, and 500 without details |
| r2dbc | an `@ExceptionHandler` in the controller | 409 for a duplicate name |

</details>

A normal `try`/`catch` around the pipeline catches nothing. When the error happens, the method has long returned.

---

<a id="19-testing-strategy"></a>
## <span style="color:hsl(17,80%,58%)">20. 🧪 <a name="h-20-testing-strategy"><img src="images/icons/heading/README/20-testing-strategy.svg" height="36" align="middle" alt="Testing Strategy"></a></span>

A test of reactive code has to do two things an ordinary test doesn't: subscribe, and wait for the end.

### <span style="color:hsl(154,80%,58%)">Layer 1: Unit Tests — Pure Reactor (`StepVerifier`)</span>

[`StepVerifier`][StepVerifier] subscribes to a publisher and compares each signal with what you expect:

```java
StepVerifier.create(Flux.just("Himansu", "Nayak").map(String::length))
    .expectNext(7, 5)
    .verifyComplete();
```

**The last line starts the test.** Everything before it only describes the expectation. A test that ends in `expectComplete()` without `verify()` never subscribes, checks nothing, and is always green.

For more difficult cases, `reactor-test` offers three more tools. The core module has an example of each:

<img src="images/tables/README/layer-1-unit-tests-pure-reactor-stepverifier.webp" width="700" alt="Table: Layer 1: Unit Tests — Pure Reactor (StepVerifier) (StepVerifier.withVirtualTime, TestPublisher, PublisherProbe)">

<details><summary>Table as text (to search, copy and use the links)</summary>

<!-- title: Layer 1: Unit Tests — Pure Reactor (StepVerifier) -->
| Tool | Use it when | Example |
|---|---|---|
| `StepVerifier.withVirtualTime` | the pipeline waits. A delay of an hour passes instantly | `VirtualTimeTest` |
| `TestPublisher` | the test should decide when an item or an error comes | `TestPublisherTest` |
| `PublisherProbe` | you want to know whether a fallback was subscribed at all | `PublisherProbeTest` |

</details>

### <span style="color:hsl(292,80%,58%)">Layer 2: Controller Unit Tests (`@WebFluxTest`)</span>

[`@WebFluxTest`][WebFluxTest] starts only the web layer. Everything behind the controller is a mock, and [`WebTestClient`][WebTestClient] sends the requests:

```java
@WebFluxTest(controllers = MovieInfoController.class)
class MovieInfoControllerTest {
    @MockitoBean MovieInfoService movieInfoService;
    @Autowired WebTestClient webTestClient;

    @Test
    void getMovieInfoTest() {
        when(movieInfoService.getMovieById("abc")).thenReturn(Mono.just(movieInfo));

        webTestClient.get().uri("/v1/movieInfo/{id}", "abc").exchange()
            .expectStatus().isOk()
            .expectBody(MovieInfoDocument.class).isEqualTo(movieInfo);
    }
}
```

These tests check the HTTP side: paths, status codes, validation and JSON.

### <span style="color:hsl(69,80%,50%)">Layer 3: Integration Tests (`@SpringBootTest` + Testcontainers)</span>

Whether a query really works only a real database can tell. Testcontainers starts one in Docker for the test, and [`@ServiceConnection`][ServiceConnection] gives its address to the application:

```java
@SpringBootTest(webEnvironment = RANDOM_PORT)
@Testcontainers
class MovieInfoControllerInt {
    @Container
    @ServiceConnection
    static MongoDBContainer mongoDBContainer = new MongoDBContainer("mongo:8.0");
}
```

### <span style="color:hsl(174,80%,58%)">Layer 4: WireMock Tests (movies service, gateway)</span>

The movies service needs two other services. WireMock plays both of them and answers as the test tells it to, with errors as well: a 500, an empty body, or a stream that ends. The test can then count the calls and so prove that a 500 was tried four times.

`GatewayProxyTest` does the same for the gateway with a small stub server.

---

<a id="20-api-reference"></a>
## <span style="color:hsl(344,80%,58%)">21. 📚 <a name="h-21-api-reference"><img src="images/icons/heading/README/21-api-reference.svg" height="36" align="middle" alt="API Reference"></a></span>

### <span style="color:hsl(122,80%,58%)">Gateway Entry Point: `http://localhost:8765`</span>

Every path below needs a Bearer token when it is called through the gateway ([§22](#21-running-the-project) shows how to make one). On its own port, each service answers without a token.

### <span style="color:hsl(259,80%,58%)">Movie Info Service (via Gateway)</span>

<img src="images/tables/README/movie-info-service-via-gateway.webp" width="860" alt="Table: Movie Info Service (via Gateway) (POST, GET, GET, GET, GET, PUT, DELETE, POST, GET, GET, GET, GET)">

<details><summary>Table as text (to search, copy and use the links)</summary>

<!-- title: Movie Info Service (via Gateway) -->
| Method | Path | Description | Response |
|---|---|---|---|
| POST | `/v1/movieInfo` | Create a movie. With an existing `movieInfoId` it replaces that movie | `201`, `400` if invalid |
| GET | `/v1/movieInfos` | All movies | `200` array |
| GET | `/v1/movieInfos?year=2008` | Movies of one year | `200` array, `400` if not a number |
| GET | `/v1/movieInfos?name=Batman Begins` | Movies with exactly this name | `200` array |
| GET | `/v1/movieInfo/{id}` | One movie | `200` or `404` |
| PUT | `/v1/movieInfo/{id}` | Replace a movie | `200`, `400` or `404` |
| DELETE | `/v1/movieInfo/{id}` | Delete a movie | `204` |
| POST | `/v1/movieInfo/batch` | Create many movies; items are not validated | `201` array |
| GET | `/v1/movieInfo/summary` | All movies, only id, name and year | `200` array |
| GET | `/v1/movieInfo/{id}/summary` | One of them | `200`, without a body if unknown |
| GET | `/v1/movieInfo/stream` | Movies created since the start, then live ones | `text/event-stream` |
| GET | `/v1/movieInfo/tailable` | All stored movies, then live ones | `text/event-stream` |

</details>

```json
{
  "movieInfoId": "1",
  "name": "The Dark Knight",
  "year": 2008,
  "cast": ["Christian Bale", "Heath Ledger"],
  "release_date": "2008-07-18"
}
```

If `movieInfoId` is left out, MongoDB creates one such as `665f1c…`. Reviews can only refer to a **number**, so give the movie a numeric id if it should have reviews.

The gateway has no route for the WebSocket (`ws://localhost:8080/ws/movieInfo`), for the demo endpoints `/v1/mono`, `/v1/flux` and `/v1/stream` of the info service, or for the genre service below.

### <span style="color:hsl(37,80%,58%)">Review Service (via Gateway)</span>

<img src="images/tables/README/review-service-via-gateway.webp" width="700" alt="Table: Review Service (via Gateway) (POST, GET, GET, GET, PUT, DELETE, GET)">

<details><summary>Table as text (to search, copy and use the links)</summary>

<!-- title: Review Service (via Gateway) -->
| Method | Path | Description | Response |
|---|---|---|---|
| POST | `/v1/reviews` | Create a review | `201`, `400` if invalid |
| GET | `/v1/reviews` | All reviews | `200` array |
| GET | `/v1/reviews?movieInfoId=1` | Reviews of one movie | `200` array, `404` if there are none, `400` if not a number |
| GET | `/v1/reviews/{id}` | One review | `200` or `404` |
| PUT | `/v1/reviews/{id}` | Change comment and rating | `200`, `400` or `404` |
| DELETE | `/v1/reviews/{id}` | Delete a review | `204` |
| GET | `/v1/reviews/stream` | The latest review, then live ones | `application/x-ndjson` |

</details>

```json
{ "reviewId": "r1", "movieInfoId": 1, "comment": "Excellent film", "rating": 9.5 }
```

### <span style="color:hsl(174,80%,58%)">Movies Aggregation Service (via Gateway)</span>

<img src="images/tables/README/movies-aggregation-service-via-gateway.webp" width="700" alt="Table: Movies Aggregation Service (via Gateway) (GET, GET)">

<details><summary>Table as text (to search, copy and use the links)</summary>

<!-- title: Movies Aggregation Service (via Gateway) -->
| Method | Path | Description | Response |
|---|---|---|---|
| GET | `/v1/movies/{id}` | A movie with its reviews | `200`; `404` if unknown; `400` if the id is not a number |
| GET | `/v1/movies/stream` | The info service's stream, passed on | `application/x-ndjson` |

</details>

```json
{ "movieInfo": { "movieInfoId": "1", "…": "…" }, "reviewList": [ { "reviewId": "r1", "…": "…" } ] }
```

### <span style="color:hsl(312,80%,58%)">Genre Service (R2DBC / PostgreSQL) — direct, port 8083</span>

<img src="images/tables/README/genre-service-r2dbc-postgresql-direct-port-8083.webp" width="700" alt="Table: Genre Service (R2DBC / PostgreSQL) — direct, port 8083 (GET, GET, GET, POST, POST, PUT, DELETE)">

<details><summary>Table as text (to search, copy and use the links)</summary>

<!-- title: Genre Service (R2DBC / PostgreSQL) — direct, port 8083 -->
| Method | Path | Description | Response |
|---|---|---|---|
| GET | `/v1/genres` | All genres | `200` array |
| GET | `/v1/genres/{id}` | One genre | `200` or `404` |
| GET | `/v1/genres/search?name=sci` | Names that contain the text, ignoring case | `200` array |
| POST | `/v1/genres` | Create a genre | `201`, `400` if invalid, `409` if the name exists |
| POST | `/v1/genres/batch` | Create many in one transaction | `201` array; `409` with nothing saved |
| PUT | `/v1/genres/{id}` | Change a genre | `200`, `400`, `404`, or `409` if the name exists |
| DELETE | `/v1/genres/{id}` | Delete a genre | `204` or `404` |

</details>

```json
{ "id": 1, "name": "Science Fiction", "description": "Speculative fiction", "createdAt": "2026-01-01T12:00:00" }
```

The service sets `id` and `createdAt` itself and ignores what a POST sends for them.

### <span style="color:hsl(89,80%,58%)">Gateway Actuator Endpoints</span>

These need no token.

<img src="images/tables/README/gateway-actuator-endpoints.webp" width="700" alt="Table: Gateway Actuator Endpoints (GET /actuator/health, GET /actuator/gateway/routes, GET /actuator/metrics, GET /actuator/prometheus)">

<details><summary>Table as text (to search, copy and use the links)</summary>

<!-- title: Gateway Actuator Endpoints -->
| Path | Description |
|---|---|
| `GET /actuator/health` | Health of the gateway and its Redis connection, not of the services behind it |
| `GET /actuator/gateway/routes` | All routes, from Java and YAML. Read-only, so nobody can add a route over HTTP |
| `GET /actuator/metrics` | Metrics, for example the state of the circuit breakers |
| `GET /actuator/prometheus` | The same for Prometheus |

</details>

---

<a id="21-running-the-project"></a>
## <span style="color:hsl(227,80%,58%)">22. 🚀 <a name="h-22-running-the-project"><img src="images/icons/heading/README/22-running-the-project.svg" height="36" align="middle" alt="Running the Project"></a></span>

### <span style="color:hsl(4,80%,58%)">Prerequisites</span>

- Java 27 and Maven 3.9 or newer
- Docker, for the databases and for the integration tests
- The parent POMs `super-pom` and `learning-bom` in your local Maven repository. They are not on Maven Central; `.github/workflows/ci.yml` shows how to install them from their GitHub repositories

### <span style="color:hsl(142,80%,58%)">Start Infrastructure with Docker Compose</span>

```bash
docker compose up -d --wait   # MongoDB and Redis
```

The database is the PostgreSQL 19 installed on the machine itself: `localhost:5432`, database `postgres`, user and password `admin`. All my projects share it, and the tables of this one are in the schema `reactive`. On a new machine, [install PostgreSQL](https://www.postgresql.org/download/) and create the user with `sudo -u postgres psql -c "create role admin superuser login password 'admin'"`.

### <span style="color:hsl(93,80%,58%)">Build Everything and Run All Tests</span>

```bash
mvn clean verify
```

On macOS with Docker Desktop, Testcontainers may not find Docker. Then set `export DOCKER_HOST="unix://${HOME}/.docker/run/docker.sock"` first.

### <span style="color:hsl(292,80%,58%)">Start Services</span>

Each service runs in its own terminal, started from the repository root:

```bash
mvn spring-boot:run -pl spring-reactive-service-info      # 8080
mvn spring-boot:run -pl spring-reactive-service-review    # 8081
mvn spring-boot:run -pl spring-reactive-service-movies    # 8082
mvn spring-boot:run -pl spring-reactive-service-r2dbc     # 8083
mvn spring-boot:run -pl spring-reactive-gateway           # 8765
```

### <span style="color:hsl(332,80%,58%)">Authenticating Through the Gateway</span>

The project has no login endpoint, so you make a token yourself. A JWT is a header and a payload, both base64-encoded, plus a signature made with the shared secret. The shell can do that:

```bash
SECRET="default-learning-secret-key-min-256-bits-padding1"   # security.jwt.secret, for development only
b64url() { openssl base64 -A | tr '+/' '-_' | tr -d '='; }

HEADER=$(printf '{"alg":"HS256"}' | b64url)
PAYLOAD=$(printf '{"sub":"demo-user","exp":%d}' $(($(date +%s) + 3600)) | b64url)
SIGNATURE=$(printf '%s' "$HEADER.$PAYLOAD" | openssl dgst -sha256 -hmac "$SECRET" -binary | b64url)
export TOKEN="$HEADER.$PAYLOAD.$SIGNATURE"                   # bash or zsh; valid for one hour
```

### <span style="color:hsl(109,80%,58%)">Try the SSE Stream End-to-End</span>

```bash
# Terminal A: open the stream. Nothing is printed until the first movie exists.
curl -N -H "Authorization: Bearer $TOKEN" http://localhost:8765/v1/movieInfo/stream

# Terminal B: create a movie. It appears in terminal A.
curl -X POST http://localhost:8765/v1/movieInfo \
  -H "Authorization: Bearer $TOKEN" -H "Content-Type: application/json" \
  -d '{"movieInfoId":"1","name":"Inception","year":2010,"cast":["Leonardo DiCaprio"],"release_date":"2010-07-16"}'

# Add a review and ask for both together
curl -X POST http://localhost:8765/v1/reviews \
  -H "Authorization: Bearer $TOKEN" -H "Content-Type: application/json" \
  -d '{"movieInfoId":1,"comment":"Go and see it twice","rating":9.0}'
curl -H "Authorization: Bearer $TOKEN" http://localhost:8765/v1/movies/1
```

### <span style="color:hsl(247,80%,58%)">Try the Circuit Breaker</span>

Start only the gateway. Then no service answers, and each call ends in the fallback:

```bash
for i in $(seq 10); do
  curl -s -w ' %{http_code}\n' -H "Authorization: Bearer $TOKEN" http://localhost:8765/v1/movieInfo/1
done
# Movie Info Service is temporarily unavailable. Please try again later. 503   (ten times)

curl "http://localhost:8765/actuator/metrics/resilience4j.circuitbreaker.state?tag=name:movieInfoCB&tag=state:open"
# "value":1.0 — the circuit is open. Ten seconds later it is 0.0 and test calls are allowed.
```

The answers look the same with a closed and an open circuit, since a refused connection fails quickly too. The metric shows the difference.

### <span style="color:hsl(24,80%,58%)">Try the R2DBC Genre Service</span>

```bash
curl -X POST http://localhost:8083/v1/genres/batch \
  -H "Content-Type: application/json" -d '[{"name":"Cyberpunk"},{"name":"Space Opera"}]'

# The second name exists already: 409, and "Western" isn't saved either
curl -i -X POST http://localhost:8083/v1/genres/batch \
  -H "Content-Type: application/json" -d '[{"name":"Western"},{"name":"Cyberpunk"}]'
curl http://localhost:8083/v1/genres
```

All requests are also available for the REST client Insomnia in [`insomnia-collection.json`](insomnia-collection.json) (gateway fallbacks and genres), and as `curl-commands.txt` in the resources of the info, review and movies services.

<a id="logs-in-splunk"></a>
### <span style="color:hsl(100,80%,45%)">Logs in Splunk</span>

Every application writes its log to the console as text, and as JSON to its own file in the folder `logs`, for example `logs/spring-reactive-gateway.log`. Splunk can collect these files and make them searchable. The code doesn't know about Splunk.

Splunk starts only when you accept its [General Terms](https://www.splunk.com/en_us/legal/splunk-general-terms.html). If you do, copy `.env.example` to `.env` and remove the `#` before the two settings. Then:

```bash
docker compose up -d splunk        # the first start takes a minute or two
docker compose rm -sfv splunk      # stop it and delete what it has collected
```

Open http://localhost:8000 (`admin` / `observability`), choose "Search & Reporting" and search for `index=services`, or for one application with `index=services service=spring-reactive-gateway`. `index=services level=ERROR` shows only the errors.

Splunk reads the folder `logs` of this repo. `mvn spring-boot:run` always writes there; in all other cases, start the applications in the main folder of the repo, or set `LOG_DIR`. All `learning-*` projects use port 8000 for Splunk, so run it for one project at a time. [learning-observability](https://github.com/himnay/learning-observability#9-logs-in-splunk) explains how it works, and how it is done in production.

---

<a id="22-pros-and-cons-of-reactive-programming"></a>
## <span style="color:hsl(162,80%,58%)">23. 🧵 <a name="h-23-pros-and-cons-of-reactive-programming"><img src="images/icons/heading/README/23-pros-and-cons-of-reactive-programming.svg" height="36" align="middle" alt="Pros and Cons of Reactive Programming"></a></span>

### <span style="color:hsl(299,80%,58%)">Advantages</span>

- **Few threads for many connections.** Ten thousand open connections need ten thousand threads in the classic model, and a handful here.
- **Several calls at once.** `Mono.zip` runs three calls in parallel in one line and cancels the others if one fails.
- **Streams are normal.** A live feed is the same `Flux` as a list, only longer.
- **The consumer sets the pace.** A large result is read as fast as the client takes it, instead of being loaded into memory first.
- **Timing is part of the vocabulary.** Timeouts, retries with pauses, buffers and windows are operators, not hand-written thread code.

### <span style="color:hsl(77,80%,58%)">Disadvantages</span>

- **It is a different way of thinking.** Loops, `try`/`catch` and "call, then use the result" are replaced by operators.
- **Errors are harder to trace.** The stack trace shows Reactor's classes rather than your line, and a debugger can't step through a pipeline from top to bottom. `checkpoint("name")` helps ([§5.9](#reactor-internals-9)).
- **One blocking call spoils it.** The symptom is an occasional slow response under load, without an error message.
- **Everything must take part.** Each driver and client needs a reactive version, or its calls go to `boundedElastic()` and occupy a thread again.
- **Values bound to a thread get lost.** Logging context, security context and tracing need the Reactor `Context` ([§7](#module-2-spring-reactive-service-info)).

### <span style="color:hsl(351,80%,58%)">Virtual Threads Change the Comparison</span>

Since Java 21, a **virtual thread** costs next to nothing while it waits. Spring MVC can use them with `spring.threads.virtual.enabled=true`. Ordinary blocking code then serves many slow requests at once, and stays easy to read and to debug.

That takes away the main argument for reactive code in simple request/response services. What remains are its real strengths: streams, backpressure and combining many asynchronous steps.

### <span style="color:hsl(214,80%,58%)">Summary Verdict</span>

<img src="images/tables/README/summary-verdict.webp" width="700" alt="Table: Summary Verdict (Yes, Maybe, No)">

<details><summary>Table as text (to search, copy and use the links)</summary>

<!-- title: Summary Verdict -->
| Use reactive? | Scenario |
|---|---|
| Yes | API gateways, live streams over SSE or WebSocket, pipelines that need backpressure |
| Maybe | Services that combine many calls. Compare with virtual threads first |
| No | CPU-bound work, simple CRUD, code with blocking dependencies, a team without experience and little time |

</details>

---

<a id="23-key-learning-takeaways"></a>
## <span style="color:hsl(352,80%,58%)">24. 🔹 <a name="h-24-key-learning-takeaways"><img src="images/icons/heading/README/24-key-learning-takeaways.svg" height="36" align="middle" alt="Key Learning Takeaways"></a></span>

These are the points that are easy to get wrong. The right column names the code that shows it.

<img src="images/tables/README/key-learning-takeaways.webp" width="860" alt="Table: Key Learning Takeaways (Nothing runs until it is subscribed, and that includes a StepVerifier without verify(), flatMap is fast and mixes the order; concatMap keeps it, Calls that don't depend on each other …)">

<details><summary>Table as text (to search, copy and use the links)</summary>

<!-- title: Key Learning Takeaways -->
| Remember | Seen in |
|---|---|
| Nothing runs until it is subscribed, and that includes a `StepVerifier` without `verify()` | `FluxFlowTest` |
| `flatMap` is fast and mixes the order; `concatMap` keeps it | `FluxFlow`, `OutboxService` |
| Calls that don't depend on each other belong in `Mono.zip` | `MoviesController` |
| An empty `Mono` is an answer. Decide what it means | `MovieInfoController.getMovieInfo`, `ReviewHandler.addReview` |
| An empty `onStatus` handler means "no error" | `ErrorMessages` |
| Two threads must not emit into a sink at once; `tryEmitNext` loses items silently | `ReviewHandler.publish` |
| A multicast sink ends with its last subscriber unless told otherwise | `MovieInfoWebSocketHandler` |
| A `subscribe()` inside a method cuts the link to the caller: no waiting, no `Context`, no error | `OutboxService`, `ReactiveLogger` |
| Functional routes are tried in the order they are written | `ReviewRouter` |
| `default-filters` reach only YAML routes | `GatewayRoutesConfig` |
| A stream needs its own route, without time limits | `application.yml` of the gateway |
| Rows of a transactional `Flux` arrive before the commit | `GenreController.createBatch` |

</details>

<!-- Library classes mentioned above, linked to their source at the versions this project builds with. -->

[Context]: https://github.com/reactor/reactor-core/blob/v3.8.8/reactor-core/src/main/java/reactor/util/context/Context.java
[CreatedDate]: https://github.com/spring-projects/spring-data-commons/blob/4.1.2/src/main/java/org/springframework/data/annotation/CreatedDate.java
[EnableR2dbcAuditing]: https://github.com/spring-projects/spring-data-relational/blob/4.1.2/spring-data-r2dbc/src/main/java/org/springframework/data/r2dbc/config/EnableR2dbcAuditing.java
[Flow]: https://github.com/openjdk/jdk/blob/jdk-27-ga/src/java.base/share/classes/java/util/concurrent/Flow.java
[Flux]: https://github.com/reactor/reactor-core/blob/v3.8.8/reactor-core/src/main/java/reactor/core/publisher/Flux.java
[Function]: https://github.com/openjdk/jdk/blob/jdk-27-ga/src/java.base/share/classes/java/util/function/Function.java
[JacksonJsonRedisSerializer]: https://github.com/spring-projects/spring-data-redis/blob/4.1.2/src/main/java/org/springframework/data/redis/serializer/JacksonJsonRedisSerializer.java
[Mono]: https://github.com/reactor/reactor-core/blob/v3.8.8/reactor-core/src/main/java/reactor/core/publisher/Mono.java
[Publisher]: https://github.com/reactive-streams/reactive-streams-jvm/blob/v1.0.4/api/src/main/java/org/reactivestreams/Publisher.java
[ReactiveRedisTemplate]: https://github.com/spring-projects/spring-data-redis/blob/4.1.2/src/main/java/org/springframework/data/redis/core/ReactiveRedisTemplate.java
[RestControllerAdvice]: https://github.com/spring-projects/spring-framework/blob/v7.0.10/spring-web/src/main/java/org/springframework/web/bind/annotation/RestControllerAdvice.java
[RouterFunction]: https://github.com/spring-projects/spring-framework/blob/v7.0.10/spring-webflux/src/main/java/org/springframework/web/reactive/function/server/RouterFunction.java
[Schedulers]: https://github.com/reactor/reactor-core/blob/v3.8.8/reactor-core/src/main/java/reactor/core/scheduler/Schedulers.java
[ServerRequest]: https://github.com/spring-projects/spring-framework/blob/v7.0.10/spring-webflux/src/main/java/org/springframework/web/reactive/function/server/ServerRequest.java
[ServiceConnection]: https://github.com/spring-projects/spring-boot/blob/v4.1.2/core/spring-boot-testcontainers/src/main/java/org/springframework/boot/testcontainers/service/connection/ServiceConnection.java
[Sinks]: https://github.com/reactor/reactor-core/blob/v3.8.8/reactor-core/src/main/java/reactor/core/publisher/Sinks.java
[StepVerifier]: https://github.com/reactor/reactor-core/blob/v3.8.8/reactor-test/src/main/java/reactor/test/StepVerifier.java
[Thread]: https://github.com/openjdk/jdk/blob/jdk-27-ga/src/java.base/share/classes/java/lang/Thread.java
[Transactional]: https://github.com/spring-projects/spring-framework/blob/v7.0.10/spring-tx/src/main/java/org/springframework/transaction/annotation/Transactional.java
[TransactionalOperator]: https://github.com/spring-projects/spring-framework/blob/v7.0.10/spring-tx/src/main/java/org/springframework/transaction/reactive/TransactionalOperator.java
[Valid]: https://github.com/jakartaee/validation/blob/3.1.1/src/main/java/jakarta/validation/Valid.java
[WebClient]: https://github.com/spring-projects/spring-framework/blob/v7.0.10/spring-webflux/src/main/java/org/springframework/web/reactive/function/client/WebClient.java
[WebClientResponseException]: https://github.com/spring-projects/spring-framework/blob/v7.0.10/spring-webflux/src/main/java/org/springframework/web/reactive/function/client/WebClientResponseException.java
[WebExchangeBindException]: https://github.com/spring-projects/spring-framework/blob/v7.0.10/spring-web/src/main/java/org/springframework/web/bind/support/WebExchangeBindException.java
[WebFilter]: https://github.com/spring-projects/spring-framework/blob/v7.0.10/spring-web/src/main/java/org/springframework/web/server/WebFilter.java
[WebFluxTest]: https://github.com/spring-projects/spring-boot/blob/v4.1.2/module/spring-boot-webflux-test/src/main/java/org/springframework/boot/webflux/test/autoconfigure/WebFluxTest.java
[WebTestClient]: https://github.com/spring-projects/spring-framework/blob/v7.0.10/spring-test/src/main/java/org/springframework/test/web/reactive/server/WebTestClient.java
