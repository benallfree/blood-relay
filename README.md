# blood-relay

A reverse proxy for HTTP/1.1 in Blood. One thread handles every connection, and the program decides about each request on other threads: answer it, or pass it to a server on a Unix socket or a TCP address.

Bodies, streamed answers and upgraded connections (WebSockets) pass through in pieces, with at most a few hundred KB of each waiting in memory.

## Install

Blood asks you to approve what the package's own dependencies may use. Add this to your `package.blood` first:

```blood
grants: [
    Grant { via: ["relay", "http"], caps: [.Clock, .Fs, .Net, .Process, .Random, .Scheduler] }
    Grant { via: ["relay", "http", "schedule"], caps: [.Clock] }
    Grant { via: ["relay", "http", "tls"], caps: [.Fs] }
    Grant { via: ["relay", "http", "tls.io"], caps: [.Fs, .Net] }
]
```

Then install it from the command line or by hand.

### Command line

```bash
blood pkg add github:benallfree/blood-relay@v0.1.1 --name relay --caps Clock,Fs,Net,Process,Random,Scheduler --allow-ffi
```

This adds the package to `package.blood` and records the exact commit in `package.lock`.

### By hand

Add this to `package.blood`, next to the `grants`:

```blood
deps: [
    Dep {
        name: "relay"
        source: .Git {
            url: "https://github.com/benallfree/blood-relay.git"
            tag: "v0.1.1"
        }
        caps: [.Clock, .Fs, .Net, .Process, .Random, .Scheduler]
        allow_ffi: true
    }
]
```

Then run `blood pkg lock`.

## Use

The program provides a `relay.Front`:

- `decide(ask)` returns `.Answer { status, headers, body }`, `.Pass { to, key, headers }`, or `.Later { key }`, which asks again about 250 ms later without keeping a thread. It may take as long as it needs, such as while a server starts.
  A `.Pass` can also change the answer: `reply` adds headers, `defaults` adds those that the answer doesn't have, `hide` takes away headers by the start of their names, and `timing` adds to `Server-Timing`.
- `failed(ask, key, sent)` decides again when the server couldn't be reached, or ended the connection without an answer (`sent`).
- `ended(end)` reports each request that was passed on: its status, the bytes in both directions and how long it took. A request whose client left before it was passed on is reported with status 0.

[check/main.blood](check/main.blood) is a whole program: `relay.bind` gives the relay and a handle, `relay.run` runs it, and the threads that decide and report run `relay.work` and `relay.report` with the handle. `handle.stop()` lets requests in progress finish. `relay.adopt` is `relay.bind` for a socket that already listens.

It also provides `relay.Peer`, which gives the address of a connection's client, and `std.os.Libc`, which `relay.run` uses to connect to Unix sockets without waiting. Both are C calls, so the program's manifest needs an `ffi` entry, and `allow_ffi: true` on the relay's `Dep`, as in [check/package.blood](check/package.blood).

## What it does with a request

- It uses Blood's own `http.parse_head`, so a request with two lengths, a length and chunks, or a folded header is refused with a 4xx status.
- Headers about one connection (`Connection` and those it names, `Keep-Alive`, `TE`, `Upgrade` and so on) don't go on.
- Each request gets a connection of its own to the server. The client's connection stays open.
- When the client leaves, the server's connection closes too.
- An answer that the server cuts off is cut off for the client too.

## Limits

- No TLS or HTTP/2.
- A server that takes a request and doesn't answer isn't timed out. The request waits until the server or the client closes its connection.
- A request's head can have 1 MiB, or what `Config.max_head` says.
- When a server's Unix socket has no room for another connection, the request tries again every 250 ms for up to `Config.connect_ms`, and then `failed` decides. This is on Linux; macOS refuses the connection at once.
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

## License

[MIT](LICENSE)
