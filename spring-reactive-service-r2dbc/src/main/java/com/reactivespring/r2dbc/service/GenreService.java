package com.reactivespring.r2dbc.service;

import com.reactivespring.r2dbc.entity.Genre;
import com.reactivespring.r2dbc.repository.GenreRepository;
import lombok.RequiredArgsConstructor;
import org.springframework.http.HttpStatus;
import org.springframework.stereotype.Service;
import org.springframework.transaction.reactive.TransactionalOperator;
import org.springframework.web.server.ResponseStatusException;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

import java.util.List;

@Service
@RequiredArgsConstructor
public class GenreService {

    private final GenreRepository repository;
    private final TransactionalOperator txOperator;

    /** Finds all. */
    public Flux<Genre> findAll() {
        return repository.findAll();
    }

    /** Finds by id. */
    public Mono<Genre> findById(Long id) {
        return repository.findById(id)
                .switchIfEmpty(Mono.error(new ResponseStatusException(HttpStatus.NOT_FOUND,
                        "Genre not found: " + id)));
    }

    /** Finds by name. */
    public Mono<Genre> findByName(String name) {
        return repository.findByName(name)
                .switchIfEmpty(Mono.error(new ResponseStatusException(HttpStatus.NOT_FOUND,
                        "Genre not found: " + name)));
    }

    /** Searches. */
    public Flux<Genre> search(String name) {
        return repository.findByNameContainingIgnoreCase(name);
    }

    /** Creates. */
    public Mono<Genre> create(Genre genre) {
        // TransactionalOperator.transactional(mono) wraps the reactive pipeline in a
        // database transaction. If the Mono emits an error the transaction rolls back.
        // This is the reactive equivalent of @Transactional on a method.
        return txOperator.transactional(repository.save(withoutId(genre)));
    }

    /** Updates. */
    public Mono<Genre> update(Long id, Genre incoming) {
        return txOperator.transactional(
                repository.findById(id)
                        .switchIfEmpty(Mono.error(new ResponseStatusException(HttpStatus.NOT_FOUND,
                                "Genre not found: " + id)))
                        .flatMap(existing -> repository.save(
                                new Genre(existing.id(), incoming.name(), incoming.description(), existing.createdAt())))
        );
    }

    /** Deletes. */
    public Mono<Void> delete(Long id) {
        return txOperator.transactional(
                repository.findById(id)
                        .switchIfEmpty(Mono.error(new ResponseStatusException(HttpStatus.NOT_FOUND,
                                "Genre not found: " + id)))
                        .flatMap(g -> repository.deleteById(g.id()))
        );
    }

    // All inserts run in a single transaction; any failure rolls back all rows.
    /** Creates batch. */
    public Flux<Genre> createBatch(List<Genre> genres) {
        return txOperator.transactional(
                repository.saveAll(Flux.fromIterable(genres).map(this::withoutId))
        );
    }

    // Demonstrates TransactionalOperator with deliberate rollback:
    // saves two genres atomically; if the second one fails (e.g. duplicate name)
    // the first insert is also rolled back.
    /** Returns the transactional pair example. */
    public Flux<Genre> transactionalPairExample(Genre first, Genre second) {
        Flux<Genre> pipeline = repository.save(first)
                .concatWith(repository.save(second));
        return txOperator.transactional(pipeline);
    }

    // save() inserts only when the id is null; with an id it updates that row. An id sent by the
    // client must therefore be dropped, or a POST could overwrite an existing genre.
    private Genre withoutId(Genre genre) {
        return Genre.of(genre.name(), genre.description());
    }
}
