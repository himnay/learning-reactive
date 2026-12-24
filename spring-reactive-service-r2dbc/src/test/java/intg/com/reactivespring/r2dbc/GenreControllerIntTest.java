package intg.com.reactivespring.r2dbc;

import com.reactivespring.r2dbc.R2dbcServiceApplication;
import com.reactivespring.r2dbc.entity.Genre;
import com.reactivespring.r2dbc.repository.GenreRepository;
import com.reactivespring.r2dbc.service.GenreService;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.testcontainers.service.connection.ServiceConnection;
import org.springframework.boot.webtestclient.autoconfigure.AutoConfigureWebTestClient;
import org.springframework.dao.DuplicateKeyException;
import org.springframework.test.web.reactive.server.WebTestClient;
import org.testcontainers.postgresql.PostgreSQLContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import reactor.test.StepVerifier;

import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.springframework.boot.test.context.SpringBootTest.WebEnvironment.RANDOM_PORT;

@Testcontainers
@AutoConfigureWebTestClient
@SpringBootTest(webEnvironment = RANDOM_PORT, classes = R2dbcServiceApplication.class)
class GenreControllerIntTest {

    @Container
    @ServiceConnection
    static PostgreSQLContainer postgres = new PostgreSQLContainer("postgres:18-alpine");

    @Autowired
    WebTestClient webTestClient;

    @Autowired
    GenreRepository repository;

    @Autowired
    GenreService genreService;

    @BeforeEach
    void setUp() {
        repository.deleteAll()
                .thenMany(repository.saveAll(List.of(
                        Genre.of("Action", "Fast-paced movies"),
                        Genre.of("Drama", "Character-driven stories"),
                        Genre.of("Comedy", "Humorous films")
                )))
                .blockLast();
    }

    @Test
    @DisplayName("GET /v1/genres returns all genres")
    void findAll() {
        webTestClient.get().uri("/v1/genres")
                .exchange()
                .expectStatus().isOk()
                .expectBodyList(Genre.class)
                .hasSize(3);
    }

    @Test
    @DisplayName("POST /v1/genres creates a genre within a transaction")
    void create() {
        Genre newGenre = Genre.of("Thriller", "Suspenseful movies");

        webTestClient.post().uri("/v1/genres")
                .bodyValue(newGenre)
                .exchange()
                .expectStatus().isCreated()
                .expectBody(Genre.class)
                .value(g -> {
                    assertThat(g.id()).isNotNull();
                    assertThat(g.name()).isEqualTo("Thriller");
                });
    }

    @Test
    @DisplayName("POST /v1/genres/batch inserts multiple genres in one transaction")
    void createBatch() {
        List<Genre> batch = List.of(
                Genre.of("Horror", "Scary movies"),
                Genre.of("Romance", "Love stories"),
                Genre.of("Sci-Fi", "Science fiction")
        );

        webTestClient.post().uri("/v1/genres/batch")
                .bodyValue(batch)
                .exchange()
                .expectStatus().isCreated()
                .expectBodyList(Genre.class)
                .hasSize(3)
                .value(list -> assertThat(list).allMatch(g -> g.id() != null));
    }

    @Test
    @DisplayName("PUT /v1/genres/{id} updates genre name")
    void update() {
        Genre existing = repository.findByName("Action").block();
        assertThat(existing).isNotNull();

        Genre updated = Genre.of("Action Updated", "Updated description");

        webTestClient.put().uri("/v1/genres/{id}", existing.id())
                .bodyValue(updated)
                .exchange()
                .expectStatus().isOk()
                .expectBody(Genre.class)
                .value(g -> assertThat(g.name()).isEqualTo("Action Updated"));
    }

    @Test
    @DisplayName("DELETE /v1/genres/{id} removes genre")
    void delete() {
        Genre existing = repository.findByName("Drama").block();
        assertThat(existing).isNotNull();

        webTestClient.delete().uri("/v1/genres/{id}", existing.id())
                .exchange()
                .expectStatus().isNoContent();

        StepVerifier.create(repository.findById(existing.id()))
                .verifyComplete();
    }

    @Test
    @DisplayName("GET /v1/genres/search filters by name substring")
    void search() {
        webTestClient.get().uri("/v1/genres/search?name=edy")
                .exchange()
                .expectStatus().isOk()
                .expectBodyList(Genre.class)
                .hasSize(1)
                .value(list -> assertThat(list.get(0).name()).isEqualTo("Comedy"));
    }

    @Test
    @DisplayName("POST /v1/genres returns 400 for blank name")
    void createValidation() {
        Genre invalid = Genre.of("", "no name");

        webTestClient.post().uri("/v1/genres")
                .bodyValue(invalid)
                .exchange()
                .expectStatus().isBadRequest();
    }

    @Test
    @DisplayName("POST never overwrites: an id in the body is ignored")
    void createIgnoresClientId() {
        Genre existing = repository.findByName("Action").block();
        Genre withId = new Genre(existing.id(), "Western", "Cowboys", null);

        webTestClient.post().uri("/v1/genres").bodyValue(withId).exchange()
                .expectStatus().isCreated();
        webTestClient.post().uri("/v1/genres/batch")
                .bodyValue(List.of(new Genre(existing.id(), "Musical", "Songs", null))).exchange()
                .expectStatus().isCreated();

        StepVerifier.create(repository.findById(existing.id()).map(Genre::name))
                .expectNext("Action")
                .verifyComplete();
        StepVerifier.create(repository.count()).expectNext(5L).verifyComplete();
    }

    @Test
    @DisplayName("POST /v1/genres/batch returns 400 when one genre is invalid")
    void createBatchValidation() {
        webTestClient.post().uri("/v1/genres/batch")
                .bodyValue(List.of(Genre.of("Horror", "fine"), Genre.of("", "no name")))
                .exchange()
                .expectStatus().isBadRequest();
    }

    @Test
    @DisplayName("transactionalPairExample saves both genres, or neither when the second fails")
    void transactionalPairRollsBackTheFirst() {
        StepVerifier.create(genreService.transactionalPairExample(
                        Genre.of("First", null), Genre.of("Action", "duplicate")))
                .expectNextCount(1)     // already emitted when the second insert fails...
                .verifyError(DuplicateKeyException.class);
        StepVerifier.create(repository.findByName("First")).verifyComplete();     // ...but rolled back

        StepVerifier.create(genreService.transactionalPairExample(Genre.of("First", null), Genre.of("Second", null))
                        .map(Genre::name))
                .expectNext("First", "Second")
                .verifyComplete();
    }

    @Test
    @DisplayName("Duplicate batch insert answers 409 and rolls back the entire transaction")
    void batchRollbackOnDuplicate() {
        // "Action" already exists; this batch should fail and roll back "NewOne"
        List<Genre> batch = List.of(
                Genre.of("NewOne", "will be rolled back"),
                Genre.of("Action", "duplicate — triggers constraint violation")
        );

        webTestClient.post().uri("/v1/genres/batch")
                .bodyValue(batch)
                .exchange()
                .expectStatus().isEqualTo(409);   // duplicate name: Conflict, not a server error

        // NewOne must NOT be in the DB (transaction rolled back)
        StepVerifier.create(repository.findByName("NewOne"))
                .verifyComplete();
    }
}
