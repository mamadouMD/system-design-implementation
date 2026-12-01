"""Chapter 8: Design a URL Shortener (Alex Xu - System Design Interview).

Core zero-dependency Python modules:
- Base62 encoding/decoding with division-step explanations + Snowflake 64-bit ID generator
- Hash + Collision Resolution with Bloom Filter fast negative lookups
- LRU Cache for high-read-ratio redirect traffic (10:1 read:write)
- SQLite relational storage for URL mappings & click analytics
- Token Bucket Rate Limiter protecting shorten endpoints
- Back-of-the-envelope capacity estimator (QPS, storage, 62^n key space)
"""

from .base62 import (
    ALPHABET,
    SnowflakeIDGenerator,
    base62_decode,
    base62_encode,
    explain_base62,
    explain_snowflake_id,
)
from .bloom_filter import BloomFilter
from .cache import LRUCache
from .database import URLDatabase, URLRecord
from .rate_limiter import TokenBucketRateLimiter
from .service import URLShortenerService

__all__ = [
    "ALPHABET",
    "BloomFilter",
    "LRUCache",
    "SnowflakeIDGenerator",
    "TokenBucketRateLimiter",
    "URLDatabase",
    "URLRecord",
    "URLShortenerService",
    "base62_decode",
    "base62_encode",
    "explain_base62",
    "explain_snowflake_id",
]
