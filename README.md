## Description

RusTorrent is an async BitTorrent client written in Rust programming language with `tokio`, supporting HTTP/HTTPS and BEP 15 UDP tracker announces, bounded peer concurrency, 16 KB block pipelining, SHA-1 piece verification, multi-file byte-range mapping, `event=completed` tracker reporting, race-free stdout/stderr logging, and a `--verbose` CLI flag.

## Architecture

RusTorrent is structured around a modular async pipeline that separates metainfo decoding, tracker discovery, wire-protocol I/O, and piece verification:

* **Metainfo & Bencode (`src/bencode.rs`, `src/metainfo.rs`):** Parses bencoded dictionaries while preserving the raw `info` slice for SHA-1 `info_hash` computation, deduplicates `announce-list` entries, and maps piece offsets across single- or multi-file layouts.


* **Tracker Discovery (`src/tracker.rs`, `src/udp_tracker.rs`):** Fans out concurrent `started` and `completed` announces across HTTP/HTTPS and UDP trackers with timeouts, deduplicates valid IPv4/IPv6 peer addresses, and tolerates dead hosts or non-200 responses.


* **Peer Wire & Piece Engine (`src/peer.rs`, `src/piece.rs`, `src/main.rs`):** Performs the 68-byte handshake, frames length-prefixed messages, gates active sockets behind a `Semaphore` pool (`MAX_CONCURRENT_PEERS`), pipelines block requests, re-queues timed-out in-flight blocks, verifies completed pieces against SHA-1 hashes before writing to disk, and serializes console output behind a `Mutex`-protected writer.



## Dependencies

```
1. Install Rust (cargo, rustc) from the official website.

2. Download the dependencies. The Cargo.toml files includes it.

```

## Build & Run

**Confirm rustc and cargo are available:**

```bash
rustc --version
cargo --version
```

1. **Build in release mode:**
```bash
cargo build --release

```


2. **Run unit tests:**
```bash
cargo test

```


3. **Download a torrent (output folder `./downloads`):**
```bash
cargo run --release -- ./<FILENAME>.torrent ./downloads

```


4. **Download with verbose tracker and peer diagnostics:**
```bash
cargo run --release -- --verbose ./<FILENAME>.torrent ./downloads

```
