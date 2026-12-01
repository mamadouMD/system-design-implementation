-- Chapter 8: Design a URL Shortener — PostgreSQL Schema
-- Mirrors Figure 8-2 in Alex Xu's System Design Interview + click analytics table

CREATE TABLE IF NOT EXISTS urls (
    id BIGINT PRIMARY KEY,
    short_url VARCHAR(64) UNIQUE NOT NULL,
    long_url TEXT NOT NULL,
    strategy VARCHAR(32) NOT NULL,
    redirect_code INTEGER NOT NULL DEFAULT 302,
    created_at DOUBLE PRECISION NOT NULL,
    expires_at DOUBLE PRECISION,
    click_count INTEGER NOT NULL DEFAULT 0
);

CREATE INDEX IF NOT EXISTS idx_urls_short ON urls(short_url);
CREATE INDEX IF NOT EXISTS idx_urls_long ON urls(long_url);

CREATE TABLE IF NOT EXISTS clicks (
    click_id BIGSERIAL PRIMARY KEY,
    short_url VARCHAR(64) NOT NULL,
    redirect_code INTEGER NOT NULL,
    source VARCHAR(64) NOT NULL,
    user_agent TEXT NOT NULL DEFAULT '',
    clicked_at DOUBLE PRECISION NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_clicks_short ON clicks(short_url);
