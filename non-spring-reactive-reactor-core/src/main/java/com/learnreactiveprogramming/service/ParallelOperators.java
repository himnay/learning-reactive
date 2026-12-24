package com.learnreactiveprogramming.service;

import reactor.core.publisher.Flux;
import reactor.core.scheduler.Schedulers;

/**
 * Parallel processing with Reactor's ParallelFlux, for CPU-bound work.
 * For work that mostly waits for I/O, flatMap with a concurrency limit is the better tool:
 * many calls can be in flight without a thread for each.
 */
public class ParallelOperators {

    /**
     * parallel(4): splits the upstream into 4 "rails" (partitions).
     * runOn(parallel()): assigns each rail to a thread from the parallel scheduler.
     * Without runOn the rails exist, but they all run on the subscribing thread.
     */
    public Flux<Integer> parallelFlux() {
        return Flux.range(1, 8)
                .parallel(4)
                .runOn(Schedulers.parallel())
                .map(n -> {
                    System.out.println("Processing " + n + " on " + Thread.currentThread().getName());
                    return n * n;
                })
                .sequential(); // merge rails back into a single Flux
    }

    /**
     * .sequential() merges the parallel rails back into a single Flux.
     * Items from different rails are interleaved by arrival time, so the original order is lost.
     * Use when you need a Flux<T> consumer after parallel processing.
     */
    public Flux<Integer> sequentialMerge() {
        return Flux.range(1, 8)
                .parallel(4)
                .runOn(Schedulers.parallel())
                .map(n -> n * 2)
                .sequential();
    }

    /**
     * flatMap(fn, 4) keeps up to 4 inner publishers subscribed at the same time.
     * flatMap itself never switches threads: with WebClient calls all 4 could share one event loop.
     * Here the threads come from subscribeOn, which gives each inner Flux a boundedElastic worker.
     */
    public Flux<Integer> parallelVsFlatMap() {
        return Flux.range(1, 8)
                .flatMap(n -> Flux.just(n * n).subscribeOn(Schedulers.boundedElastic()), 4);
    }
}
