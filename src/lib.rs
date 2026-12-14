//! Pure-Rust, runtime-agnostic `#![no_std]` + `alloc` credit-based end-to-end
//! flow-control and backpressure state machines.
//!
//! Provides both halves of a credit-windowed multiplexed transport protocol:
//! - [`CreditWindow`] (sender side): consumes credits for outbound data frames,
//!   parks excess senders in a FIFO queue via [`CreditWindow::poll_acquire`],
//!   returns `Waker`s so callers invoke `.wake()` strictly *outside* any lock
//!   or `RefCell` borrow, and hands off wakeups when an already-woken waiter is
//!   dropped before re-polling (preventing lost wakeups).
//! - [`InboundCreditTracker`] (receiver side): tracks in-flight deliveries,
//!   rejects peers that violate their credit budget ([`CreditProtocolViolation`]),
//!   and coalesces outbound credit grants while flushing immediately on burst
//!   drain or low sender remaining window (preventing head-of-line stalls).

#![no_std]
#![forbid(unsafe_code)]
#![warn(missing_docs, missing_debug_implementations)]
#![cfg_attr(doc, deny(rustdoc::broken_intra_doc_links))]

extern crate alloc;
#[cfg(test)]
extern crate std;

use alloc::{collections::VecDeque, vec::Vec};
use core::{
    fmt,
    task::{Context, Poll, Waker},
};

/// Errors returned by [`CreditWindow`] permit acquisition.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CreditError {
    /// No data-lane credits are currently available (non-blocking attempt).
    Exhausted,
    /// The transport session or credit window has been closed.
    Closed,
}

impl fmt::Display for CreditError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Exhausted => f.write_str("remote link credit window exhausted"),
            Self::Closed => f.write_str("remote link credit window closed"),
        }
    }
}

impl core::error::Error for CreditError {}

/// Error returned by [`InboundCreditTracker::on_receive`] when a remote peer
/// sends more in-flight data frames than it was granted credits for.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct CreditProtocolViolation {
    /// Currently tracked in-flight + unreleased frames on this link.
    pub in_flight: u32,
    /// Hard maximum credits granted to the peer.
    pub max_credits: u32,
}

impl fmt::Display for CreditProtocolViolation {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "peer violated credit limit: in_flight={} >= max_credits={}",
            self.in_flight, self.max_credits
        )
    }
}

impl core::error::Error for CreditProtocolViolation {}

struct CreditWaiter {
    id: u64,
    waker: Waker,
    woken: bool,
}

/// Sender-side credit window with FIFO waiter queuing and woken-waiter drop handoff.
///
/// Designed to sit inside a `RefCell` or `Mutex`: every mutating method returns
/// `Waker`s to invoke strictly *after* releasing the guard.
pub struct CreditWindow {
    available: u32,
    max_credits: u32,
    closed: bool,
    next_waiter_id: u64,
    waiters: VecDeque<CreditWaiter>,
}

impl fmt::Debug for CreditWindow {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("CreditWindow")
            .field("available", &self.available)
            .field("max_credits", &self.max_credits)
            .field("closed", &self.closed)
            .field("waiters", &self.waiters.len())
            .finish()
    }
}

impl CreditWindow {
    /// Creates a new credit window initialized with `initial_credits` available
    /// permits and hard cap `max_credits.max(initial_credits).max(1)`.
    pub fn new(initial_credits: u32, max_credits: u32) -> Self {
        let cap = max_credits.max(initial_credits).max(1);
        Self {
            available: initial_credits,
            max_credits: cap,
            closed: false,
            next_waiter_id: 1,
            waiters: VecDeque::new(),
        }
    }

    /// Returns the number of currently available credits.
    #[inline]
    pub const fn available(&self) -> u32 {
        self.available
    }

    /// Returns the configured maximum credit ceiling.
    #[inline]
    pub const fn max_credits(&self) -> u32 {
        self.max_credits
    }

    /// Returns `true` if the window has been closed.
    #[inline]
    pub const fn is_closed(&self) -> bool {
        self.closed
    }

    /// Returns the number of senders currently parked waiting for credits.
    #[inline]
    pub fn waiter_count(&self) -> usize {
        self.waiters.len()
    }

    /// Non-blockingly acquires one credit if available.
    pub fn try_acquire(&mut self) -> Result<(), CreditError> {
        if self.closed {
            return Err(CreditError::Closed);
        }
        if self.available > 0 {
            self.available -= 1;
            Ok(())
        } else {
            Err(CreditError::Exhausted)
        }
    }

    /// Polls for one credit, registering `waiter_slot` in the FIFO waiter queue
    /// if the window is currently exhausted.
    ///
    /// Callers must call [`Self::cancel_waiter`] in `Drop` if `waiter_slot` is
    /// still `Some(id)` when the future is cancelled, and invoke any returned
    /// [`Waker`] after releasing the lock/borrow.
    pub fn poll_acquire(
        &mut self,
        cx: &mut Context<'_>,
        waiter_slot: &mut Option<u64>,
    ) -> Poll<Result<(), CreditError>> {
        if self.closed {
            if let Some(id) = waiter_slot.take() {
                self.remove_waiter_only(id);
            }
            return Poll::Ready(Err(CreditError::Closed));
        }
        if self.available > 0 {
            self.available -= 1;
            if let Some(id) = waiter_slot.take() {
                self.remove_waiter_only(id);
            }
            return Poll::Ready(Ok(()));
        }

        if let Some(id) = *waiter_slot
            && let Some(entry) = self.waiters.iter_mut().find(|w| w.id == id)
        {
            if !entry.waker.will_wake(cx.waker()) {
                entry.waker = cx.waker().clone();
            }
            entry.woken = false;
            return Poll::Pending;
        }

        let id = self.next_waiter_id;
        self.next_waiter_id = self.next_waiter_id.wrapping_add(1).max(1);
        self.waiters.push_back(CreditWaiter {
            id,
            waker: cx.waker().clone(),
            woken: false,
        });
        *waiter_slot = Some(id);
        Poll::Pending
    }

    /// Cancels a previously registered waiter.
    ///
    /// If the dropped waiter had already been woken and credits remain (or the
    /// window is closed), returns the next unwoken waiter's [`Waker`] so the
    /// caller can wake it after dropping the guard (preventing lost wakeups).
    #[must_use]
    pub fn cancel_waiter(&mut self, waiter_id: u64) -> Option<Waker> {
        let pos = self.waiters.iter().position(|w| w.id == waiter_id)?;
        let removed = self.waiters.remove(pos)?;
        if removed.woken && (self.available > 0 || self.closed) {
            for waiter in &mut self.waiters {
                if !waiter.woken {
                    waiter.woken = true;
                    return Some(waiter.waker.clone());
                }
            }
        }
        None
    }

    /// Adds `credits` granted by the remote receiver (capped at `max_credits`)
    /// and returns wakers for up to the number of newly coverable unwoken waiters.
    #[must_use]
    pub fn grant(&mut self, credits: u32) -> Vec<Waker> {
        if self.closed || credits == 0 {
            return Vec::new();
        }
        self.available = self
            .available
            .saturating_add(credits)
            .min(self.max_credits);
        self.collect_wakers_for_available()
    }

    /// Resets the credit window upon reconnect with a new peer handshake window
    /// and wakes waiters if the fresh window has positive credits.
    #[must_use]
    pub fn reset(&mut self, initial_credits: u32, max_credits: u32) -> Vec<Waker> {
        if self.closed {
            return Vec::new();
        }
        self.max_credits = max_credits.max(initial_credits).max(1);
        self.available = initial_credits.min(self.max_credits);
        self.collect_wakers_for_available()
    }

    /// Permanently closes the window and returns every queued waiter's [`Waker`].
    #[must_use]
    pub fn close(&mut self) -> Vec<Waker> {
        self.closed = true;
        self.waiters.drain(..).map(|w| w.waker).collect()
    }

    fn remove_waiter_only(&mut self, id: u64) {
        if let Some(pos) = self.waiters.iter().position(|w| w.id == id) {
            let _ = self.waiters.remove(pos);
        }
    }

    fn collect_wakers_for_available(&mut self) -> Vec<Waker> {
        let mut to_wake = Vec::new();
        let already_woken = self.waiters.iter().filter(|w| w.woken).count();
        let mut budget = (self.available as usize).saturating_sub(already_woken);
        if budget == 0 {
            return to_wake;
        }
        for waiter in &mut self.waiters {
            if !waiter.woken {
                waiter.woken = true;
                to_wake.push(waiter.waker.clone());
                budget -= 1;
                if budget == 0 {
                    break;
                }
            }
        }
        to_wake
    }
}

/// Receiver-side credit accounting and grant coalescing tracker.
///
/// Tracks in-flight inbound data frames, rejects peers that exceed their
/// granted credit window, and coalesces credit-grant replies while flushing
/// immediately whenever the sender's remaining window drops to or below the
/// low watermark (preventing partial-head-of-line stalls).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct InboundCreditTracker {
    max_credits: u32,
    in_flight: u32,
    releasable: u32,
    grant_threshold: u32,
}

impl InboundCreditTracker {
    /// Creates an inbound tracker enforcing `max_credits` concurrent frames with
    /// default grant threshold `(max_credits / 4).max(1)`.
    pub fn new(max_credits: u32) -> Self {
        let max_credits = max_credits.max(1);
        let grant_threshold = (max_credits / 4).max(1);
        Self::with_grant_threshold(max_credits, grant_threshold)
    }

    /// Creates an inbound tracker with an explicit coalescing `grant_threshold`
    /// clamped to `1..=max_credits`.
    pub fn with_grant_threshold(max_credits: u32, grant_threshold: u32) -> Self {
        let max_credits = max_credits.max(1);
        let grant_threshold = grant_threshold.clamp(1, max_credits);
        Self {
            max_credits,
            in_flight: 0,
            releasable: 0,
            grant_threshold,
        }
    }

    /// Returns the hard credit limit advertised to the peer.
    #[inline]
    pub const fn max_credits(&self) -> u32 {
        self.max_credits
    }

    /// Returns the configured coalescing grant threshold.
    #[inline]
    pub const fn grant_threshold(&self) -> u32 {
        self.grant_threshold
    }

    /// Returns the number of currently in-flight inbound data frames.
    #[inline]
    pub const fn in_flight(&self) -> u32 {
        self.in_flight
    }

    /// Returns the number of completed frames awaiting a coalesced credit grant.
    #[inline]
    pub const fn releasable(&self) -> u32 {
        self.releasable
    }

    /// Records arrival of one credit-consuming data frame.
    ///
    /// Fails with [`CreditProtocolViolation`] if the peer exceeded its credit
    /// budget (`in_flight + releasable >= max_credits`).
    pub fn on_receive(&mut self) -> Result<(), CreditProtocolViolation> {
        let accounted = self.in_flight.saturating_add(self.releasable);
        if accounted >= self.max_credits {
            return Err(CreditProtocolViolation {
                in_flight: accounted,
                max_credits: self.max_credits,
            });
        }
        self.in_flight += 1;
        Ok(())
    }

    /// Records completion of one inbound data frame delivery.
    ///
    /// Returns `Some(grant)` when accumulated credits should be sent back to
    /// the peer immediately:
    /// - `releasable >= grant_threshold`, OR
    /// - `in_flight == 0` (draining the final burst cleanly), OR
    /// - the peer's upper-bound remaining window (`max_credits - in_flight - releasable`)
    ///   is `<= grant_threshold` (preventing stalls when slow operations hold part
    ///   of the credit window while fast operations finish).
    pub fn on_complete(&mut self) -> Option<u32> {
        if self.in_flight == 0 {
            return None;
        }
        self.in_flight -= 1;
        self.releasable += 1;

        let sender_remaining = self
            .max_credits
            .saturating_sub(self.in_flight.saturating_add(self.releasable));
        if self.releasable >= self.grant_threshold
            || self.in_flight == 0
            || sender_remaining <= self.grant_threshold
        {
            let grant = self.releasable;
            self.releasable = 0;
            Some(grant)
        } else {
            None
        }
    }

    /// Flushes any accumulated releasable credits unconditionally.
    pub fn take_pending_grant(&mut self) -> Option<u32> {
        if self.releasable > 0 {
            let grant = self.releasable;
            self.releasable = 0;
            Some(grant)
        } else {
            None
        }
    }
}

#[cfg(kani)]
mod kani_proofs {
    use super::*;

    #[kani::proof]
    #[kani::unwind(8)]
    fn kani_credit_window_and_inbound_conservation() {
        let max_credits: u32 = kani::any();
        kani::assume((1..=8).contains(&max_credits));

        let mut sender = CreditWindow::new(max_credits, max_credits);
        let mut receiver = InboundCreditTracker::new(max_credits);
        let mut in_transit_frames: u32 = 0;
        let mut in_transit_grants: u32 = 0;

        let steps: usize = kani::any();
        kani::assume(steps <= 4);

        for _ in 0..steps {
            let op: u8 = kani::any();
            match op % 5 {
                0 => {
                    if sender.try_acquire().is_ok() {
                        in_transit_frames += 1;
                    }
                }
                1 => {
                    if in_transit_frames > 0 {
                        in_transit_frames -= 1;
                        assert!(receiver.on_receive().is_ok());
                    }
                }
                2 => {
                    if let Some(grant) = receiver.on_complete() {
                        in_transit_grants += grant;
                    }
                }
                3 => {
                    if let Some(grant) = receiver.take_pending_grant() {
                        in_transit_grants += grant;
                    }
                }
                _ => {
                    if in_transit_grants > 0 {
                        let deliver: u32 = kani::any();
                        kani::assume(deliver >= 1 && deliver <= in_transit_grants);
                        in_transit_grants -= deliver;
                        let _ = sender.grant(deliver);
                    }
                }
            }

            assert!(sender.available() <= sender.max_credits());
            let accounted = receiver.in_flight() + receiver.releasable();
            assert!(accounted <= receiver.max_credits());
            assert_eq!(
                sender.available() + in_transit_frames + accounted + in_transit_grants,
                max_credits
            );
        }

        if receiver.in_flight() + receiver.releasable() == max_credits {
            assert!(receiver.on_receive().is_err());
        }
    }
}

#[cfg(all(test, not(loom)))]
mod tests {
    use super::*;
    use std::sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    };
    use std::task::Wake;

    struct CountWaker(AtomicUsize);

    impl Wake for CountWaker {
        fn wake(self: Arc<Self>) {
            self.0.fetch_add(1, Ordering::SeqCst);
        }

        fn wake_by_ref(self: &Arc<Self>) {
            self.0.fetch_add(1, Ordering::SeqCst);
        }
    }

    fn counting_waker() -> (Arc<CountWaker>, Waker) {
        let ctr = Arc::new(CountWaker(AtomicUsize::new(0)));
        let w = Waker::from(Arc::clone(&ctr));
        (ctr, w)
    }

    #[test]
    fn fifo_multi_waiter_woken_handoff_and_no_spurious_overwake() {
        let mut win = CreditWindow::new(0, 4);
        let (c1, w1) = counting_waker();
        let (c2, w2) = counting_waker();
        let (c3, w3) = counting_waker();
        let mut cx1 = Context::from_waker(&w1);
        let mut cx2 = Context::from_waker(&w2);
        let mut cx3 = Context::from_waker(&w3);

        let mut s1 = None;
        let mut s2 = None;
        let mut s3 = None;
        assert!(win.poll_acquire(&mut cx1, &mut s1).is_pending());
        assert!(win.poll_acquire(&mut cx2, &mut s2).is_pending());
        assert!(win.poll_acquire(&mut cx3, &mut s3).is_pending());
        assert_eq!(win.waiter_count(), 3);

        // Grant 1 credit: wakes waiter 1 only.
        for w in win.grant(1) {
            w.wake();
        }
        assert_eq!(c1.0.load(Ordering::SeqCst), 1);
        assert_eq!(c2.0.load(Ordering::SeqCst), 0);
        assert_eq!(c3.0.load(Ordering::SeqCst), 0);

        // Second grant of 1 while waiter 1 is still woken (unpolled): wakes waiter 2, NOT waiter 3.
        for w in win.grant(1) {
            w.wake();
        }
        assert_eq!(c1.0.load(Ordering::SeqCst), 1);
        assert_eq!(c2.0.load(Ordering::SeqCst), 1);
        assert_eq!(c3.0.load(Ordering::SeqCst), 0);

        // Cancel woken waiter 1 before it polls: must hand off wakeup to waiter 3!
        let handoff = win.cancel_waiter(s1.take().unwrap());
        assert!(handoff.is_some());
        handoff.unwrap().wake();
        assert_eq!(c3.0.load(Ordering::SeqCst), 1);

        // Waiters 2 and 3 both acquire the 2 available credits.
        assert_eq!(win.poll_acquire(&mut cx2, &mut s2), Poll::Ready(Ok(())));
        assert_eq!(win.poll_acquire(&mut cx3, &mut s3), Poll::Ready(Ok(())));
        assert_eq!(win.available(), 0);
        assert_eq!(win.waiter_count(), 0);
    }

    #[test]
    fn reset_and_close_wake_semantics() {
        let mut win = CreditWindow::new(0, 2);
        let (c1, w1) = counting_waker();
        let (c2, w2) = counting_waker();
        let mut cx1 = Context::from_waker(&w1);
        let mut cx2 = Context::from_waker(&w2);
        let mut s1 = None;
        let mut s2 = None;

        assert!(win.poll_acquire(&mut cx1, &mut s1).is_pending());
        assert!(win.poll_acquire(&mut cx2, &mut s2).is_pending());

        // Reset to 1 credit wakes waiter 1.
        for w in win.reset(1, 4) {
            w.wake();
        }
        assert_eq!(win.max_credits(), 4);
        assert_eq!(c1.0.load(Ordering::SeqCst), 1);
        assert_eq!(c2.0.load(Ordering::SeqCst), 0);

        // Close wakes all remaining waiters and causes Closed error.
        for w in win.close() {
            w.wake();
        }
        assert!(win.is_closed());
        assert_eq!(c1.0.load(Ordering::SeqCst), 2);
        assert_eq!(c2.0.load(Ordering::SeqCst), 1);
        assert_eq!(
            win.poll_acquire(&mut cx1, &mut s1),
            Poll::Ready(Err(CreditError::Closed))
        );
        assert_eq!(win.try_acquire(), Err(CreditError::Closed));
        assert!(win.grant(5).is_empty());
        assert!(win.reset(5, 5).is_empty());
    }

    #[test]
    fn inbound_tracker_coalescing_low_watermark_and_violation() {
        let mut rx = InboundCreditTracker::new(8);
        assert_eq!(rx.grant_threshold(), 2);

        // Receive 3 frames: sender remaining = 5 (> threshold 2).
        for _ in 0..3 {
            rx.on_receive().unwrap();
        }
        // Complete 1st frame: releasable=1 (<2), in_flight=2 (>0), remaining=5 (>2) => coalesced.
        assert_eq!(rx.on_complete(), None);
        assert_eq!(rx.releasable(), 1);
        // Complete 2nd frame: releasable=2 (>=2) => flushes 2.
        assert_eq!(rx.on_complete(), Some(2));
        // Complete 3rd frame: in_flight becomes 0 => flushes 1 immediately.
        assert_eq!(rx.on_complete(), Some(1));
        assert_eq!(rx.on_complete(), None);

        // Fill window completely and check protocol violation.
        for _ in 0..8 {
            rx.on_receive().unwrap();
        }
        assert_eq!(
            rx.on_receive(),
            Err(CreditProtocolViolation {
                in_flight: 8,
                max_credits: 8
            })
        );
        // Low-watermark flush: sender remaining == 0 <= threshold => even 1 completion flushes!
        assert_eq!(rx.on_complete(), Some(1));
    }

    #[test]
    fn randomized_end_to_end_credit_conservation() {
        let mut seed: u64 = 0xC2ED_17F0;
        let mut next = || {
            seed = seed.wrapping_add(0x9e37_79b9_7f4a_7c15);
            let mut z = seed;
            z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
            z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
            z ^ (z >> 31)
        };

        for max_credits in [1u32, 2, 4, 8, 16, 64] {
            let mut sender = CreditWindow::new(max_credits, max_credits);
            let mut receiver = InboundCreditTracker::new(max_credits);
            let mut in_transit_frames = 0u32;
            let mut in_transit_grants = 0u32;

            for _ in 0..2_000 {
                match next() % 5 {
                    0 => {
                        if sender.try_acquire().is_ok() {
                            in_transit_frames += 1;
                        }
                    }
                    1 => {
                        if in_transit_frames > 0 {
                            in_transit_frames -= 1;
                            receiver.on_receive().unwrap();
                        }
                    }
                    2 => {
                        if let Some(g) = receiver.on_complete() {
                            in_transit_grants += g;
                        }
                    }
                    3 => {
                        if let Some(g) = receiver.take_pending_grant() {
                            in_transit_grants += g;
                        }
                    }
                    _ => {
                        if in_transit_grants > 0 {
                            let part = 1 + ((next() as u32) % in_transit_grants);
                            in_transit_grants -= part;
                            let _ = sender.grant(part);
                        }
                    }
                }
                let accounted = receiver.in_flight() + receiver.releasable();
                assert_eq!(
                    sender.available() + in_transit_frames + accounted + in_transit_grants,
                    max_credits
                );
            }
        }
    }
}

#[cfg(all(test, loom))]
mod loom_tests {
    use super::*;
    use core::{future::Future, pin::Pin};
    use loom::{
        future::block_on,
        sync::{Arc, Mutex},
        thread,
    };

    fn noop_waker() -> Waker {
        Waker::noop().clone()
    }

    struct AcquireFuture {
        win: Arc<Mutex<CreditWindow>>,
        slot: Option<u64>,
    }

    impl Future for AcquireFuture {
        type Output = Result<(), CreditError>;

        fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
            let this = self.get_mut();
            let mut guard = this.win.lock().unwrap();
            guard.poll_acquire(cx, &mut this.slot)
        }
    }

    impl Drop for AcquireFuture {
        fn drop(&mut self) {
            if let Some(id) = self.slot.take() {
                let handoff = {
                    let mut guard = self.win.lock().unwrap();
                    guard.cancel_waiter(id)
                };
                if let Some(w) = handoff {
                    w.wake();
                }
            }
        }
    }

    #[test]
    fn loom_woken_waiter_drop_handoff() {
        loom::model(|| {
            let win = Arc::new(Mutex::new(CreditWindow::new(0, 2)));

            let mut cancelled = AcquireFuture {
                win: Arc::clone(&win),
                slot: None,
            };
            let noop = noop_waker();
            let mut cx = Context::from_waker(&noop);
            assert!(Pin::new(&mut cancelled).poll(&mut cx).is_pending());

            let w2 = Arc::clone(&win);
            let t2 = thread::spawn(move || {
                let fut = AcquireFuture { win: w2, slot: None };
                assert!(block_on(fut).is_ok());
            });

            let w3 = Arc::clone(&win);
            let t3 = thread::spawn(move || {
                let wakers = {
                    let mut guard = w3.lock().unwrap();
                    guard.grant(1)
                };
                for w in wakers {
                    w.wake();
                }
            });

            drop(cancelled);
            t3.join().unwrap();
            t2.join().unwrap();

            assert_eq!(win.lock().unwrap().available(), 0);
        });
    }
}
