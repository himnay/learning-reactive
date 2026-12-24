package com.reactivespring.gateway.config;

import org.springframework.cloud.gateway.filter.ratelimit.KeyResolver;
import org.springframework.cloud.gateway.filter.ratelimit.RedisRateLimiter;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import reactor.core.publisher.Mono;

@Configuration
public class RateLimiterConfig {

    /** Token bucket in Redis: 10 new tokens per second, at most 20 saved up, 1 token per request.
     *  Each user has one bucket per route. */
    @Bean
    public RedisRateLimiter redisRateLimiter() {
        return new RedisRateLimiter(10, 20, 1);
    }

    /**
     * Whose bucket a request uses: the user in X-User-Id (set by JwtAuthenticationWebFilter), or
     * the remote IP on public paths, where there is no user.
     */
    @Bean
    public KeyResolver userKeyResolver() {
        return exchange -> Mono.fromSupplier(() -> {
            String userId = exchange.getRequest().getHeaders().getFirst("X-User-Id");
            return userId != null
                    ? userId
                    : exchange.getRequest().getRemoteAddress().getAddress().getHostAddress();
        });
    }
}
