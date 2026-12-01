# System Design Implementation

Hands-on code implementations and interactive labs accompanying **Alex Xu — *System Design Interview: An Insider's Guide* (2020)**.

Each chapter lives in its own self-contained folder so you can run, test, and experiment with the distributed systems concepts directly rather than keeping them purely theoretical.

## Projects

| Chapter | Topic | Folder | Key Concepts Implemented |
| :--- | :--- | :--- | :--- |
| Chapter 6 | Design a Key-Value Store | [`ch06-key-value-store/`](./ch06-key-value-store/) | Consistent Hashing (virtual nodes), N/W/R Quorum Consensus, Vector Clocks & Conflict Resolution, Gossip Failure Detection, Sloppy Quorum & Hinted Handoff, Merkle Tree Anti-Entropy, LSM-Tree (WAL, MemTable, SSTables, Bloom Filters) |
| Chapter 8 | Design a URL Shortener | [`ch08-url-shortener/`](./ch08-url-shortener/) | Base62 Conversion (`11157 → 2TX`), 64-bit Snowflake IDs, Hash + Collision Resolution + Bloom Filter, HTTP `301` vs `302` Redirects, LRU Cache + SQLite DB, Token Bucket Rate Limiter (`429`), Capacity Estimator ($62^7$) |

## Structure Convention

```text
System Design Implementation/
├── README.md
├── ch06-key-value-store/       # Chapter 6: Design a Key-Value Store
│   ├── kvstore/                # Core distributed KV store modules (zero external deps)
│   ├── web/                    # Interactive visual explorer (Python HTTP server + web UI)
│   ├── tests/                  # Unit & distributed-scenario tests
│   ├── cli_demo.py             # Terminal walkthrough of Chapter 6 concepts
│   └── README.md               # Chapter 6 study guide & concept-to-code map
├── ch08-url-shortener/         # Chapter 8: Design a URL Shortener
│   ├── shortener/              # Base62, Snowflake, Bloom Filter, LRU Cache, SQLite DB, Rate Limiter
│   ├── web/                    # Interactive visual explorer + real /r/<key> 301/302 redirect server
│   ├── tests/                  # Unit & integration tests
│   ├── cli_demo.py             # Terminal walkthrough of Chapter 8 concepts
│   └── README.md               # Chapter 8 study guide & concept-to-code map
└── <future-chapters>/          # e.g., ch04-rate-limiter/, ch05-consistent-hashing/, ...
```

## Quick Start

```bash
# Chapter 6: Distributed Key-Value Store (port 8060)
cd ch06-key-value-store
python3 -m unittest discover -s tests -v
python3 cli_demo.py --auto
python3 -m web.server --port 8060

# Chapter 8: URL Shortener (port 8080)
cd ../ch08-url-shortener
python3 -m unittest discover -s tests -v
python3 cli_demo.py --auto
python3 -m web.server --port 8080
```
