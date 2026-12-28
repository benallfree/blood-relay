# blood-relay

A reverse proxy for HTTP/1.1 in Blood. One thread handles every connection, and the program decides about each request on other threads: answer it, or pass it to a server on a Unix socket or a TCP address.

Bodies, streamed answers and upgraded connections (WebSockets) pass through in pieces, with at most a few hundred KB of each waiting in memory.

## Use

The program provides a `relay.Front`:

- `decide(ask)` returns `.Answer { status, headers, body }`, `.Pass { to, key, headers, reply }`, or `.Later { key }`, which asks again about 250 ms later without keeping a thread. It may take as long as it needs, such as while a server starts.
- `failed(ask, key, sent)` decides again when the server couldn't be reached, or ended the connection without an answer (`sent`).
- `ended(end)` reports each request that was passed on: its status, the bytes in both directions and how long it took.

[check/main.blood](check/main.blood) is a whole program: `relay.bind` gives the relay and a handle, `relay.run` runs it, and the threads that decide and report run `relay.work` and `relay.report` with the handle. `handle.stop()` lets requests in progress finish.

It also provides `relay.Peer`, which gives the address of a connection's client. That is a C call, so the program needs `ffi: Ffi { symbols: ["getpeername"] }`.

## What it does with a request

- It uses Blood's own `http.parse_head`, so a request with two lengths, a length and chunks, or a folded header is refused with a 4xx status.
- Headers about one connection (`Connection` and those it names, `Keep-Alive`, `TE`, `Upgrade` and so on) don't go on.
- Each request gets a connection of its own to the server. The client's connection stays open.
- When the client leaves, the server's connection closes too.
- An answer that the server cuts off is cut off for the client too.

## Limits

- No TLS or HTTP/2.
- A request whose body has begun to go to a server isn't passed on again: it gets a 502.

## Test

```bash
blood test
```

```bash
(cd check && blood build check.main -o ../out/check)
```

```bash
(cd client && CHECK=../out/check go test -count=1 .)
```
