# mini-redis-java

An experiment: a small Redis-compatible server in Java 21, built from scratch to learn how Redis works
inside. It speaks the real Redis protocol, so `redis-cli`, `redis-benchmark` and normal Redis client
libraries can talk to it.

Author: **Nadeem Sheikh**. License: MIT. No runtime dependencies (JUnit 4 for tests only).

## What it does

| Area | Details |
|---|---|
| Protocol | RESP2 arrays of bulk strings plus inline commands (telnet), pipelining, binary-safe values |
| Strings | `SET` (EX, PX, EXAT, PXAT, NX, XX), `GET`, `GETDEL`, `MSET`, `MGET`, `APPEND`, `STRLEN`, `INCR`, `DECR`, `INCRBY`, `DECRBY` |
| Keys | `DEL`, `EXISTS`, `TYPE`, `KEYS` (glob), `DBSIZE`, `FLUSHALL` |
| Expiry | `EXPIRE`, `PEXPIRE`, `EXPIREAT`, `PEXPIREAT`, `TTL`, `PTTL`, `PERSIST` |
| Lists | `LPUSH`, `RPUSH`, `LPOP`, `RPOP` (with count), `LLEN`, `LRANGE` |
| Hashes | `HSET`, `HGET`, `HDEL`, `HGETALL`, `HLEN`, `HEXISTS` |
| Persistence | Append-only file in RESP format, fsync every second, safe load of a truncated tail |
| Other | `PING`, `ECHO`, `SELECT 0`, `QUIT`, stubs for `COMMAND`, `CONFIG`, `INFO` |

## Design choices (the interesting part)

1. **Commands run one at a time, like Redis.** `CommandProcessor.execute()` is `synchronized`.
   Every command is atomic, and the data structures need no locks. Redis proves that a single
   command thread is fast enough when each command is a short in-memory operation.
2. **One virtual thread per connection.** Java 21 virtual threads make blocking socket code cheap,
   so the network code is simple sequential code, and thousands of idle clients cost little.
3. **Pipelining with one flush per batch.** Replies are buffered and flushed only when the client
   has no more bytes waiting. 16 pipelined commands get one TCP write back.
4. **Expiry the Redis way.** *Lazy*: every read checks the deadline. *Active*: 10 times a second,
   sample 20 keys that have a TTL, delete the expired ones, and repeat while more than 25% were expired.
   Keys with a TTL live in a separate array with an index map, so sampling and removal are O(1).
5. **TTLs are logged as absolute deadlines.** `SET k v EX 60` is written to the AOF as `SET` plus
   `PEXPIREAT k <epoch ms>`. A restart 30 seconds later leaves 30 seconds, not a fresh 60.
   `INCR` on a key with a TTL is logged as `SET` plus `PEXPIREAT`, because `SET` clears TTLs.
6. **Binary-safe strings.** Bytes are decoded as ISO-8859-1, which maps each byte to one char,
   so any byte sequence survives a round trip, while the code works with plain Java `String`s.
7. **Crash-safe AOF load.** If the last command in the file is cut off (crash mid-write), the load
   stops at the last complete command and truncates the file there, like Redis' `aof-load-truncated`.

## Run

```bash
mvn -q package
java -jar target/mini-redis-0.1.0.jar --port 6379 --aof appendonly.aof
redis-cli -p 6379 SET greeting hello EX 100
redis-cli -p 6379 TTL greeting
```

Options: `--port`, `--bind` (default 127.0.0.1), `--aof <file>` or `--no-aof`.

## Benchmark

`redis-benchmark -n 50000 -c 50` on a 2 vCPU Linux machine. Real Redis 7.0.15 on the same
machine for reference. Treat these as rough numbers, not a fair contest.

| Test | mini-redis-java | Redis 7.0.15 |
|---|---|---|
| SET | ~81,000 req/s | ~122,000 req/s |
| GET | ~102,000 req/s | ~112,000 req/s |
| INCR / LPUSH / HSET | ~87,000 - 93,000 req/s | |
| SET, pipeline 16 | ~293,000 req/s | |
| GET, pipeline 16 | ~702,000 req/s | |

## Tests

```bash
mvn verify
```

25 tests: RESP parsing and encoding (including binary data and malformed input), every command
group, lazy and active expiry with a fake clock, AOF restart and truncated-tail recovery, and TCP
integration tests (pipelining 1,000 commands, 50 parallel clients doing 10,000 `INCR`s with no lost update).

## Bugs the tests caught while building it

- The AOF loader counted bytes **below** a buffered stream, so it counted read-ahead bytes and
  could not find the right truncation point. The counter now is the buffered stream.
- A bulk string cut off right before its final CRLF raised a protocol error instead of
  "end of stream", so a crash in that spot would have stopped the server from starting.

## Not implemented (yet)

Sets, sorted sets, streams, pub/sub, transactions (`MULTI`/`EXEC`), RDB snapshots, AOF rewrite,
replication, ACLs, RESP3, and eviction policies.
