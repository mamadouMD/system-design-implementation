# System Design Implementation

Hands-on code implementations and interactive labs accompanying **Alex Xu — *System Design Interview: An Insider's Guide* (2020)**.

Each chapter lives in its own self-contained folder so you can run, test, and experiment with the distributed systems concepts directly rather than keeping them purely theoretical.

## Projects

| Chapter | Topic | Folder | Key Concepts Implemented |
| :--- | :--- | :--- | :--- |
| Chapter 6 | Design a Key-Value Store | [`ch06-key-value-store/`](./ch06-key-value-store/) | Consistent Hashing (virtual nodes), N/W/R Quorum Consensus, Vector Clocks & Conflict Resolution, Gossip Failure Detection, Sloppy Quorum & Hinted Handoff, Merkle Tree Anti-Entropy, LSM-Tree (WAL, MemTable, SSTables, Bloom Filters) |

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
└── <future-chapters>/          # e.g., ch04-rate-limiter/, ch05-consistent-hashing/, ...
```

## Quick Start (Chapter 6)

```bash
cd "ch06-key-value-store"

# Run the test suite
python3 -m unittest discover -s tests -v

# Run the interactive terminal walkthrough
python3 cli_demo.py --auto

# Launch the interactive visual web explorer (http://localhost:8060)
python3 -m web.server --port 8060
```
