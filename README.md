# `credit-flow`

> [!WARNING]
> **NB: Beta software — use with caution.** This crate is in beta and under active development; public APIs and interfaces may change without further notice prior to `1.0`.

Pure-Rust, runtime-agnostic, **`#![no_std]` + `alloc`**, **zero-dependency** credit-based end-to-end flow-control and backpressure state machines.

`#![forbid(unsafe_code)]` · Zero dependencies · Lock-outside-wake design · Woken-waiter drop handoff · Ready for Glommio `io_uring`, Tokio, `smol`, embedded targets, Loom DPOR, and Kani SMT verification.

---

## Features

- **[`CreditWindow`] (sender side):**
  - FIFO multi-waiter async `poll_acquire` queuing with unique waiter IDs (compatible with both `RefCell` and `Mutex` wrapping — mutating methods return `Vec<Waker>` / `Option<Waker>` to wake strictly *after* releasing the lock or borrow).
  - **Woken-waiter drop handoff:** Cancelling a previously woken waiter before it re-polls transfers its wakeup to the next waiting sender, preventing lost wakeups.
  - Clean `reset()` for transport reconnects and `close()` to wake every parked sender.
- **[`InboundCreditTracker`] (receiver side):**
  - Enforces the peer's advertised credit ceiling (`CreditProtocolViolation` when `in_flight + releasable >= max_credits`).
  - Coalesces credit grants at a configurable threshold (`grant_threshold = (max_credits / 4).max(1)` by default) while flushing immediately on burst drain (`in_flight == 0`) or low sender remaining window (preventing partial head-of-line stalls).

---

## Quick Start

```rust
use credit_flow::{CreditWindow, InboundCreditTracker};

let mut sender = CreditWindow::new(4, 4);
let mut receiver = InboundCreditTracker::new(4);

// Sender consumes 1 credit and transmits a frame.
sender.try_acquire().unwrap();
receiver.on_receive().unwrap();

// Receiver finishes processing and emits a coalesced grant (in_flight == 0 drains immediately).
let grant = receiver.on_complete().unwrap();
assert_eq!(grant, 1);

// Sender replenishes credits and wakes any parked futures outside its lock.
let wakers = sender.grant(grant);
for w in wakers {
    w.wake();
}
assert_eq!(sender.available(), 4);
```

---

## Verification

```bash
cargo test
RUSTFLAGS="--cfg loom" cargo test --release
cargo clippy --all-targets -- -D warnings
RUSTDOCFLAGS="-D warnings" cargo doc --no-deps
```

Includes unit tests covering FIFO multi-waiter acquisition, woken-waiter drop handoff, close/reset behavior, randomized credit-conservation stress tests, **Loom DPOR** concurrency proofs directly on production `CreditWindow`, and a `#[cfg(kani)]` conservation proof.

---

## License

Dual-licensed under either [Apache-2.0](LICENSE-APACHE) or [MIT](LICENSE-MIT) at your option.
