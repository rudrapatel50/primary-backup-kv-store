# Primary-Backup Key-Value Store
Rudra Patel (rp1523)
CS417

## Design

- Server (`KVServer`). A `map[string]string` holds the data. Three dedup tables map each `Xid` to the reply that was sent: `getReplies` and `putReplies` on the server that receives client calls, and `fwdReplies` for `ForwardOp` on the backup. Each handler checks whether the server is dead, takes `kv.mu`, returns the saved reply if it has seen the `Xid` before, and otherwise applies the operation and saves the reply. The check, the apply and the save all happen under the same lock.
- **Replication.** On the primary (`backup != ""`), `Put` applies the write locally, then sends `ForwardOp` to the backup with the same `Xid` and retries until the backup answers `OK`. Only after that does it save the reply and return to the client. `kv.mu` is held during forwarding, so the backup applies writes in the same order as the primary. Reads are served by the primary only.
- **Client (`Clerk`).** Each operation takes one fresh `Xid` and reuses it on every retry. The `*rpc.Client` connection is cached and redialed after an error. `ck.xid` starts at a random 64-bit value so that two clerks do not produce the same `Xid`s, since `sealed.go` has no client-ID field.

I started from the P2 skeleton (`p2.go`) rather than copying `p1.go`. I reused patterns from my P1 code: the listen/accept server from `RunWorker` and the dial/call/retry structure from `RunCoordinator`.

## Performance

**ilab1: 4111 sgd_steps_per_sec** (median of 5 runs with `go test -run Perf -count=1 -v .`; range 3234–4727). Training converged in every run (loss 9.9401 → 0.0001).

Every SGD step does three RPC round trips, one after another: the clerk's `Get`, the clerk's `Put`, and the primary's `ForwardOp` to the backup, which the primary must wait for before replying. Throughput is therefore limited by RPC latency, not by the server's own work. On a quieter iLab machine (cpp.cs.rutgers.edu) the same code measured about 16,000 steps/sec, and a bare `net/rpc` loopback round trip there took about 15 µs. That puts a ceiling of roughly 20,000 steps/sec on any design that makes three synchronous RPCs per step. The large variation on ilab1 comes from load on the shared machine.

## Testing

`yours_test.go` contains `TestSmokeSingleServer` and `TestSmokePrimaryBackup`. The second test writes 100 keys through the primary, checks that a `Get` returns the last write, and checks that the backup's store matches the primary's. The full suite passes 5 times in a row under `go test -race`. I also ran the primary, the backup and the clerk by hand with `go run . -mode ...` (Section 5).