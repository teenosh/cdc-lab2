# Notes

Team: Bolat Bekzhan (solo)

**How to run my image:**

Published to `ghcr.io/teenosh/cdc-lab2:<full-commit-sha>` (public). To run all three nodes locally on the submitted commit (or replace `$IMAGE` with the exact full 40-character SHA from `main`):

```bash
IMAGE=ghcr.io/teenosh/cdc-lab2:$(git rev-parse HEAD)
docker network create lab2
docker run -d --name node-a --network lab2 -p 8001:8000 -e NODE_ID=node-a -e PEERS=node-b:8000,node-c:8000 "$IMAGE"
docker run -d --name node-b --network lab2 -p 8002:8000 -e NODE_ID=node-b -e PEERS=node-a:8000,node-c:8000 "$IMAGE"
docker run -d --name node-c --network lab2 -p 8003:8000 -e NODE_ID=node-c -e PEERS=node-a:8000,node-b:8000 "$IMAGE"
```

Verify readiness with curl http://localhost:8001/health (and ports 8002/8003 for the other two nodes). Each container listens on 0.0.0.0:8000 and receives NODE_ID and PEERS via environment variables.

**One design decision and why:**

I gave every peer its own unbounded FIFO queue.Queue and dedicated background worker thread, while guarding all in-memory state with a single threading.RLock that is never held during network I/O. Workers send internal HTTP requests with a 1-second timeout and retry the head item every 0.1 seconds until they get HTTP 200, paired with deduplication on receivers (seen_ids for chat, seen_tx_ids for transfers, and idempotent _merge_kv for KV). This single pattern solves three problems at once: when one peer is partitioned, only its worker blocks while /health, local writes, and the other peer stay responsive; no message is lost or double-counted on retry; and routing both transfers and Chandy-Lamport markers through the same per-peer FIFO queue guarantees markers cannot overtake earlier transfers, while recording self.balance and enqueueing markers under the same lock makes snapshots atomic.

One bug I had, how I found it, and a link to the commit that fixed it:

All parts (1–6) passed ./test.sh without a failing code commit in this repository (https://github.com/teenosh/cdc-lab2/commits/main). The closest subtle pitfall I caught before committing was in Part 3 causal ordering: seen must be copied from delivered_counts before incrementing the sender's own counter, otherwise every node would wait forever for the outgoing message itself; similarly, vc dicts must be copied with dict(...) so later events do not mutate earlier log entries.