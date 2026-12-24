package com.reactivespring.gateway.filter;

import io.jsonwebtoken.Claims;
import io.jsonwebtoken.JwtException;
import io.jsonwebtoken.Jwts;
import io.jsonwebtoken.security.Keys;

import javax.crypto.SecretKey;
import java.nio.charset.StandardCharsets;
import java.util.Date;

/**
 * Helper for generating and validating HMAC-signed JWTs with jjwt, which picks the algorithm from
 * the length of the secret: HS256 from 32 bytes, HS384 from 48, HS512 from 64. Shorter ones are refused.
 */
public final class TokenUtil {

    private TokenUtil() {}

    /** Returns the signing key. */
    public static SecretKey signingKey(String secret) {
        return Keys.hmacShaKeyFor(secret.getBytes(StandardCharsets.UTF_8));
    }

    /**
     * Generate a signed JWT with subject=userId, valid for ttlMillis milliseconds.
     */
    public static String generateToken(String userId, String secret, long ttlMillis) {
        return Jwts.builder()
                .subject(userId)
                .issuedAt(new Date())
                .expiration(new Date(System.currentTimeMillis() + ttlMillis))
                .signWith(signingKey(secret))
                .compact();
    }

    /**
     * Parse and validate the token, returning its Claims.
     * Throws JwtException (subclass of RuntimeException) if invalid or expired.
     */
    public static Claims validateToken(String token, String secret) throws JwtException {
        return Jwts.parser()
                .verifyWith(signingKey(secret))
                .build()
                .parseSignedClaims(token)
                .getPayload();
    }
}
