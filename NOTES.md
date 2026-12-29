# NOTES

Team: Aspandiyar Saparbek, Alikhan Turgali

How to run my image:
IMAGE=ghcr.io/valkevalas/cdc-lab2:14b03d348bae445b9214b09da7da251682876f3c docker compose up -d

One design decision and why:
We used a separate per-peer FIFO queue (`ReliableQueue`) for money transfers and Chandy-Lamport snapshot markers, keeping it independent from the chat/KV replication queue. Because the sender thread pops the head item only after receiving HTTP 200 and every channel item carries a monotonic `seq`, a transfer sent before a snapshot marker can never be overtaken by that marker during network partitions or retries, and duplicate deliveries after timeouts are safely ignored. Keeping network I/O outside `bank_lock` also keeps `/transfer` and `/snapshot` responsive even when a peer is unreachable.

One bug I had, how I found it, and a link to the commit that fixed it:
The first CI run failed after adding only `Dockerfile` because the template `node.py` did not implement the required HTTP endpoints yet. After implementing Parts 1–6 (including causal hold-back buffering, versioned KV merging, and Chandy-Lamport snapshots) in `node.py`, all tests and image publishing passed: https://github.com/valkevalas/cdc-lab2/commit/14b03d348bae445b9214b09da7da251682876f3c