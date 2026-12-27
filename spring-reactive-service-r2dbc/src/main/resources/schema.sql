CREATE SCHEMA IF NOT EXISTS reactive; -- the connections use it, see spring.r2dbc.properties.schema

CREATE TABLE IF NOT EXISTS genres (
    id         BIGSERIAL PRIMARY KEY,
    name       VARCHAR(100) NOT NULL UNIQUE,
    description TEXT,
    created_at  TIMESTAMP DEFAULT NOW()
);
