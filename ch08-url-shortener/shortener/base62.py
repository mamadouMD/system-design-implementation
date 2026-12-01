"""Base62 Conversion & Distributed Unique ID Generators.

Chapter 8 — URL Shortening (Base62 Conversion):
- Uses the 62-character alphabet: [0-9][a-z][A-Z] (10 + 26 + 26 = 62 symbols).
- Book example: 11157_10 = 2 * 62^2 + 55 * 62^1 + 59 * 62^0 = "2TX"
  (note: with alphabet 0-9a-zA-Z, '2'=2, 'T'=55, 'X'=59!).
- 62^7 = 3,521,614,606,208 (~3.52 trillion), easily covering 365 billion URLs
  over 10 years at 100 million URLs/day.
- Includes a Snowflake-style 64-bit ID generator (sign + 41-bit timestamp +
  5-bit datacenter + 5-bit machine + 12-bit sequence) so IDs are globally unique
  without database coordination.
"""

from __future__ import annotations

import threading
import time
from typing import List

ALPHABET = "0123456789abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ"
BASE = len(ALPHABET)
CHAR_TO_VAL = {ch: idx for idx, ch in enumerate(ALPHABET)}

# Custom epoch: 2020-01-01T00:00:00Z in milliseconds (matches book publication year)
CUSTOM_EPOCH_MS = 1577836800000


def base62_encode(num: int) -> str:
    """Convert a non-negative base-10 integer into a Base62 string."""
    if num < 0:
        raise ValueError("num must be non-negative")
    if num == 0:
        return ALPHABET[0]

    chars: List[str] = []
    n = num
    while n > 0:
        n, rem = divmod(n, BASE)
        chars.append(ALPHABET[rem])
    return "".join(reversed(chars))


def base62_decode(short_code: str) -> int:
    """Convert a Base62 string back into its base-10 integer ID."""
    if not short_code:
        raise ValueError("short_code must be non-empty")
    total = 0
    for ch in short_code:
        if ch not in CHAR_TO_VAL:
            raise ValueError(f"Invalid Base62 character: '{ch}'")
        total = total * BASE + CHAR_TO_VAL[ch]
    return total


def explain_base62(num: int) -> dict:
    """Return step-by-step division-by-62 math and polynomial verification."""
    if num < 0:
        raise ValueError("num must be non-negative")
    if num == 0:
        return {
            "decimal": 0,
            "encoded": "0",
            "steps": [{"dividend": 0, "quotient": 0, "remainder": 0, "symbol": "0"}],
            "expansion": "0 × 62^0 = 0",
        }

    steps: List[dict] = []
    n = num
    while n > 0:
        q, r = divmod(n, BASE)
        steps.append(
            {
                "dividend": n,
                "quotient": q,
                "remainder": r,
                "symbol": ALPHABET[r],
            }
        )
        n = q

    encoded = "".join(reversed([s["symbol"] for s in steps]))
    terms = []
    power = len(encoded) - 1
    for ch in encoded:
        val = CHAR_TO_VAL[ch]
        terms.append(f"{val}×62^{power}")
        power -= 1

    return {
        "decimal": num,
        "encoded": encoded,
        "length": len(encoded),
        "steps": steps,
        "expansion": " + ".join(terms) + f" = {num}",
    }


def explain_snowflake_id(snowflake_id: int) -> dict:
    """Decompose a 64-bit Snowflake ID into timestamp, datacenter, machine, and sequence."""
    sequence = snowflake_id & 0xFFF
    machine_id = (snowflake_id >> 12) & 0x1F
    datacenter_id = (snowflake_id >> 17) & 0x1F
    timestamp_delta_ms = snowflake_id >> 22
    return {
        "id": snowflake_id,
        "base62": base62_encode(snowflake_id),
        "bits_binary": format(snowflake_id, "064b"),
        "timestamp_delta_ms": timestamp_delta_ms,
        "datacenter_id": datacenter_id,
        "machine_id": machine_id,
        "sequence": sequence,
    }


class SnowflakeIDGenerator:
    """Thread-safe 64-bit Snowflake unique ID generator (Twitter / Alex Xu Ch. 7 & 8)."""

    def __init__(self, datacenter_id: int = 1, machine_id: int = 1) -> None:
        if not (0 <= datacenter_id <= 31):
            raise ValueError("datacenter_id must be in [0, 31]")
        if not (0 <= machine_id <= 31):
            raise ValueError("machine_id must be in [0, 31]")
        self.datacenter_id = datacenter_id
        self.machine_id = machine_id
        self._lock = threading.Lock()
        self._last_ts = -1
        self._sequence = 0

    def _current_ms(self) -> int:
        return int(time.time() * 1000)

    def next_id(self) -> int:
        with self._lock:
            ts = self._current_ms()
            if ts < self._last_ts:
                ts = self._last_ts
            if ts == self._last_ts:
                self._sequence = (self._sequence + 1) & 0xFFF
                if self._sequence == 0:
                    while ts <= self._last_ts:
                        ts = self._current_ms()
            else:
                self._sequence = 0

            self._last_ts = ts
            delta = max(0, ts - CUSTOM_EPOCH_MS)
            return (
                (delta << 22)
                | (self.datacenter_id << 17)
                | (self.machine_id << 12)
                | self._sequence
            )
