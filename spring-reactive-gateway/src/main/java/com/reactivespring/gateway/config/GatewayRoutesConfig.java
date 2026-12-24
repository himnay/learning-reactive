package com.reactivespring.gateway.config;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.cloud.gateway.filter.ratelimit.KeyResolver;
import org.springframework.cloud.gateway.filter.ratelimit.RedisRateLimiter;
import org.springframework.cloud.gateway.route.RouteLocator;
import org.springframework.cloud.gateway.route.builder.GatewayFilterSpec;
import org.springframework.cloud.gateway.route.builder.RouteLocatorBuilder;
import org.springframework.cloud.gateway.support.RouteMetadataUtils;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

import static org.springframework.http.HttpStatus.INTERNAL_SERVER_ERROR;
import static org.springframework.http.HttpStatus.SERVICE_UNAVAILABLE;

/**
 * The request/response routes, defined with the RouteLocator DSL for type-safety and IDE support.
 * The streaming routes are in application.yml. The base URL of each service can be overridden
 * there or with an environment variable, so the gateway doesn't depend on where they run.
 */
@Configuration
public class GatewayRoutesConfig {

    @Value("${services.info-url:http://localhost:8080}")
    private String infoServiceUrl;

    @Value("${services.review-url:http://localhost:8081}")
    private String reviewServiceUrl;

    @Value("${services.movies-url:http://localhost:8082}")
    private String moviesServiceUrl;

    private final RedisRateLimiter rateLimiter;
    private final KeyResolver userKeyResolver;

    public GatewayRoutesConfig(RedisRateLimiter rateLimiter, KeyResolver userKeyResolver) {
        this.rateLimiter = rateLimiter;
        this.userKeyResolver = userKeyResolver;
    }

    /** Defines the gateway route locator bean. */
    @Bean
    public RouteLocator gatewayRouteLocator(RouteLocatorBuilder builder) {
        return builder.routes()

            // ── Movie Info Service ───────────────────────────────────────────────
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

            // ── Movie Review Service ─────────────────────────────────────────────
            .route("movie-review-service", r -> r
                .path("/v1/reviews/**")
                .filters(f -> commonFilters(f)
                    .circuitBreaker(c -> c
                        .setName("reviewsCB")
                        .setFallbackUri("forward:/fallback/reviews"))
                    .retry(config -> config
                        .setRetries(3)
                        .setStatuses(INTERNAL_SERVER_ERROR, SERVICE_UNAVAILABLE)))
                .uri(reviewServiceUrl))

            // ── Movies Aggregation Service ───────────────────────────────────────
            // No retry here: that service already retries its own downstream calls, which can
            // take 7 seconds, so this route also waits longer than the global 5s response timeout.
            .route("movies-service", r -> r
                .path("/v1/movies/**")
                .filters(f -> commonFilters(f)
                    .circuitBreaker(c -> c
                        .setName("moviesCB")
                        .setFallbackUri("forward:/fallback/movies")))
                .metadata(RouteMetadataUtils.RESPONSE_TIMEOUT_ATTR, 10_000)
                .uri(moviesServiceUrl))

            .build();
    }

    /**
     * The default-filters of application.yml reach only the routes defined in YAML. The routes
     * above need the same ones, or they would have no rate limit and no security headers.
     */
    private GatewayFilterSpec commonFilters(GatewayFilterSpec filters) {
        return filters
                .addResponseHeader("X-Powered-By", "Spring-Cloud-Gateway")
                .secureHeaders()
                .requestRateLimiter(config -> config
                        .setRateLimiter(rateLimiter)
                        .setKeyResolver(userKeyResolver))
                .addRequestHeader("X-Gateway-Source", "spring-reactive-gateway");
    }
}
