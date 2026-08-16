//! Global lock-free block source.
//!
//! Hands out fixed-size blocks (4 KiB task pages) carved out of much larger hyperblocks
//! (2 MiB) obtained from the system allocator. Every worker draws from this as its last
//! resort, after its own free list and after begging pages from peers.
//!
//! # The packed word
//!
//! All mutable state lives in a single atomic:
//!
//! ```text
//! [ hyperblock address | block index | CAPPED | LOCK ]
//!                        bits 2..N     bit 1    bit 0
//! ```
//!
//! Keeping the address and the index in *one* word is what makes the allocator correct:
//! both are read from the same atomic snapshot, so an index can never be paired with a
//! hyperblock address it wasn't drawn against. Splitting them across two fields admits
//! this:
//!
//! > Thread A draws index 5 and stalls. Other threads drain the hyperblock; one refills,
//! > publishing a new address. A resumes, reads the *new* address, and returns
//! > `new_hb + 5 * BLOCK_SIZE`. Thread C later draws index 5 from the new hyperblock and
//! > gets the identical address -- two owners, one page.
//!
//! [`Word`] owns the encoding. Nothing outside it shifts or masks.
//!
//! # Why index overflow is harmless
//!
//! Every caller completes its `fetch_add` before inspecting what it got, including the
//! ones that bail. So the index keeps climbing while a refill is in flight, and can run
//! past [`BLOCKS_PER_HYPERBLOCK`] and even into the address bits.
//!
//! That is safe because `fetch_add(1 << INDEX_SHIFT)` cannot disturb bits 0 or 1 -- carry
//! propagates only upward. `LOCK` and `CAPPED` therefore survive arbitrary overflow, and
//! the address is consumed only when both are clear. A caller spinning while the refiller
//! sits inside a slow `aligned_alloc` will shred the address bits, but nothing observes
//! that state, and every exit path rewrites the whole word.
//!
//! The one window that needs headroom is lock-clear: between the index crossing the limit
//! and the refill lock landing, callers can observe a clear lock with an over-limit index.
//! That window contains no allocation, so the excess is bounded by the number of
//! concurrent racers, never by spin duration. See [`MAX_EXPECTED_RACERS`].

use crate::commons::static_assert;
use core::fmt;
use core::num::NonZeroU32;
use core::ptr::NonNull;
use core::sync::atomic::{AtomicUsize, Ordering};

/// Size of one hyperblock, the unit this allocator refills in.
///
/// Hyperblocks are allocated aligned to their own size. That is what frees up the low
/// bits the index and flags live in, and it makes the region transparent-hugepage
/// eligible.
pub const HYPERBLOCK_SIZE: usize = 2 * 1024 * 1024;
/// Size of one block -- a task page. Also its alignment.
pub const BLOCK_SIZE: usize = 4096;
/// How many blocks one hyperblock yields.
pub const BLOCKS_PER_HYPERBLOCK: usize = HYPERBLOCK_SIZE / BLOCK_SIZE;

/// Bit 0: a thread is refilling the hyperblock.
const LOCK: usize = 1;
/// Bit 1: the hyperblock quota is spent. Sticky -- once set, never cleared.
const CAPPED: usize = 1 << 1;
/// The block index starts here, above both flag bits.
const INDEX_SHIFT: u32 = 2;

/// Bits of the packed word below the address: the block index and both flags. Alignment
/// equals size, so this is 21 bits.
const LOW_MASK: usize = HYPERBLOCK_SIZE - 1;
/// Bits of the packed word occupied by the hyperblock address.
const ADDR_MASK: usize = !LOW_MASK;
/// Distinct values the index field can hold before it carries into the address.
const INDEX_CAPACITY: usize = 1 << (HYPERBLOCK_SIZE.trailing_zeros() - INDEX_SHIFT);

/// Headroom for threads racing between the index crossing [`BLOCKS_PER_HYPERBLOCK`] and
/// the refill lock landing.
///
/// What actually bounds this is the number of threads that can be inside `try_get_block`
/// at once -- one per worker, and workers are one per core. 1024 is far above any
/// plausible core count; the static assert below has ~500x more room still.
const MAX_EXPECTED_RACERS: usize = 1024;

static_assert!(@ HYPERBLOCK_SIZE % BLOCK_SIZE == 0, "Blocks must tessellate a hyperblock without residue");
static_assert!(@ HYPERBLOCK_SIZE.is_power_of_two(), "Hyperblock size must be a power of two -- it doubles as the alignment");
static_assert!(@ BLOCK_SIZE.is_power_of_two(), "Block size must be a power of two -- it doubles as the alignment");
static_assert!(@ BLOCKS_PER_HYPERBLOCK + MAX_EXPECTED_RACERS <= INDEX_CAPACITY, "Block index field is too narrow for the block count plus racing threads");

// ---------------------------------------------------------------------------------------
// The packed word
// ---------------------------------------------------------------------------------------

/// A snapshot of the allocator word.
///
/// This type owns the encoding: every constructor and accessor is a `const fn` over a
/// plain integer, so the entire layout is unit-testable without allocating anything, and
/// no caller ever shifts or masks by hand.
#[derive(Clone, Copy, PartialEq, Eq)]
struct Word(usize);

impl Word {
	/// `index` blocks handed out from `addr`, unlocked and uncapped.
	const fn ready(addr: usize, index: usize) -> Self {
		Word(addr | (index << INDEX_SHIFT))
	}

	/// A refill is in flight. Carries no address -- the refiller keeps the outgoing one
	/// in a local and republishes a coherent word when it finishes.
	const fn locked() -> Self {
		Word(LOCK)
	}

	/// Quota spent, terminal.
	///
	/// Never carries `LOCK`: see the invariant on [`RootAllocator::publish`].
	const fn capped(addr: usize) -> Self {
		Word(addr | CAPPED)
	}

	/// Index parked at the limit so the next caller re-enters the refill path. Used when
	/// an allocation fails transiently and may succeed later.
	const fn parked(addr: usize) -> Self {
		Word(addr | (BLOCKS_PER_HYPERBLOCK << INDEX_SHIFT))
	}

	const fn addr(self) -> usize {
		self.0 & ADDR_MASK
	}

	/// The block index.
	///
	/// The address bits *must* be masked off before shifting -- shifting the whole word
	/// yields the address, not the index.
	const fn index(self) -> usize {
		(self.0 & LOW_MASK) >> INDEX_SHIFT
	}

	const fn is_locked(self) -> bool {
		self.0 & LOCK != 0
	}

	const fn is_capped(self) -> bool {
		self.0 & CAPPED != 0
	}

	/// Address of the block this word's index selects.
	///
	/// The one place `addr + index * BLOCK_SIZE` is computed.
	///
	/// Only meaningful when the word is [`State::Ready`]: that is what guarantees the
	/// address bits hold a real hyperblock base rather than zero. A `Refilling` word
	/// carries no address, so calling this on one would produce a null pointer.
	const fn block_ptr(self) -> NonNull<u8> {
		debug_assert!(
			self.addr() != 0,
			"block_ptr on a word with no hyperblock address -- only valid for State::Ready"
		);
		let addr = self.addr() + self.index() * BLOCK_SIZE;
		// SAFETY: a Ready word's address bits hold a hyperblock base, which came from
		// aligned_alloc and is therefore non-null; adding an in-range offset keeps it so.
		unsafe { NonNull::new_unchecked(addr as *mut u8) }
	}

	/// What this snapshot means.
	///
	/// The order matters: `CAPPED` is terminal and outranks everything, and a refill in
	/// flight outranks the index. Encoding that order here once is the point -- it used
	/// to be an emergent property of `if` ordering inside a 70-line function.
	const fn state(self) -> State {
		if self.is_capped() {
			return State::Capped;
		}
		if self.is_locked() {
			return State::Refilling;
		}
		let index = self.index();
		if index >= BLOCKS_PER_HYPERBLOCK {
			return State::Exhausted { addr: self.addr() };
		}
		State::Ready { addr: self.addr(), index }
	}
}

impl fmt::Debug for Word {
	fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
		// A bare usize tells you nothing when a concurrent test fails; this tells you
		// everything.
		f.debug_struct("Word")
			.field("addr", &format_args!("{:#x}", self.addr()))
			.field("index", &self.index())
			.field("lock", &self.is_locked())
			.field("capped", &self.is_capped())
			.finish()
	}
}

/// The meaning of a [`Word`] snapshot.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum State {
	/// Quota spent. Terminal.
	Capped,
	/// Another thread holds the refill lock.
	Refilling,
	/// This block is ours.
	Ready { addr: usize, index: usize },
	/// The hyperblock is spent; someone must refill.
	Exhausted { addr: usize },
}

// ---------------------------------------------------------------------------------------
// Public API
// ---------------------------------------------------------------------------------------

/// The outcome of asking for a block.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BlockRequest {
	/// A block, exclusively owned by the caller.
	Got(NonNull<u8>),
	/// Nothing right now -- a refill is in flight, or the system is out of memory.
	/// Transient: it is fine to spin on this.
	Retry,
	/// The configured memory quota is spent. Terminal: retrying can never succeed, so
	/// callers should stop consulting this allocator and look elsewhere for pages.
	Capped,
}

pub struct RootAllocator {
	/// Address + block index + flags. See [`Word`].
	word: AtomicUsize,
	/// How many hyperblocks have been taken.
	///
	/// Only ever touched by the thread holding `LOCK`, so the atomicity is incidental --
	/// it exists because this is mutated through `&self`, not because there is
	/// contention to resolve. `Relaxed` throughout is deliberate.
	hypers_taken_count: AtomicUsize,
	/// `None` means unbounded. The geometry is fixed, but the quota is not.
	hyperblock_max_count: Option<NonZeroU32>,
}

// SAFETY: every mutable field is atomic; the rest is written once at construction and
// read-only thereafter. There is no interior `&mut` aliasing.
unsafe impl Sync for RootAllocator {}
// SAFETY: as above -- the type owns no thread-affine resources.
unsafe impl Send for RootAllocator {}

impl RootAllocator {
	/// Creates an allocator, taking its first hyperblock up front.
	///
	/// `hyperblock_max_count` is the quota; 0 means unbounded. The geometry is fixed --
	/// see [`HYPERBLOCK_SIZE`] and [`BLOCK_SIZE`].
	pub fn new(hyperblock_max_count: u32) -> Option<Self> {
		let addr = alloc_hyperblock()?;
		debug_assert!(addr & LOW_MASK == 0, "hyperblock is not hyperblock-aligned");
		Some(RootAllocator {
			// Index 0: nobody has taken a block from this hyperblock yet.
			//
			// This differs from the refill path deliberately -- there the refilling
			// thread keeps block 0 for itself and publishes index 1.
			word: AtomicUsize::new(Word::ready(addr, 0).0),
			hypers_taken_count: AtomicUsize::new(1),
			hyperblock_max_count: NonZeroU32::new(hyperblock_max_count),
		})
	}

	/// Requests one block.
	///
	/// It is fine to spin on [`BlockRequest::Retry`]. [`BlockRequest::Capped`] is
	/// terminal and spinning on it will never succeed.
	pub fn try_get_block(&self) -> BlockRequest {
		// One RMW claims an index and snapshots the address alongside it. That
		// inseparability is the whole correctness argument -- see the module docs.
		let snapshot = Word(self.word.fetch_add(1 << INDEX_SHIFT, Ordering::AcqRel));
		match snapshot.state() {
			State::Capped => BlockRequest::Capped,
			// Our increment above is harmless: it cannot clear either flag bit, so no
			// caller can mistake this for a usable state.
			State::Refilling => BlockRequest::Retry,
			State::Ready { .. } => BlockRequest::Got(snapshot.block_ptr()),
			State::Exhausted { .. } => self.refill(),
		}
	}

	/// Slow path: the hyperblock is spent. At most one thread refills; the rest retry.
	fn refill(&self) -> BlockRequest {
		let outgoing_addr = match self.try_acquire_refill_lock() {
			Ok(addr) => addr,
			Err(request) => return request,
		};

		if self.quota_exhausted() {
			// This never reverses -- nothing frees a hyperblock -- so latch it and let
			// every future caller bail on the flag instead of re-entering this path
			// forever, taking the lock and re-checking each time.
			self.publish(Word::capped(outgoing_addr));
			return BlockRequest::Capped;
		}

		let Some(new_addr) = alloc_hyperblock() else {
			// Out of memory *right now*, which may resolve. Park at the limit with a
			// coherent address so the next caller re-enters this path and retries.
			// Rewriting the whole word also resets the index, so it cannot accumulate
			// across retry cycles.
			self.publish(Word::parked(outgoing_addr));
			return BlockRequest::Retry;
		};

		self.hypers_taken_count.fetch_add(1, Ordering::Relaxed);
		// One store publishes the new address, resets the index to 1 (reserving block 0
		// for us), and releases the lock.
		self.publish(Word::ready(new_addr, 1));
		// SAFETY: alloc_hyperblock returns a non-null address.
		BlockRequest::Got(unsafe { NonNull::new_unchecked(new_addr as *mut u8) })
	}

	/// Tries to become the refilling thread.
	///
	/// On success returns the outgoing hyperblock address, which the caller needs in
	/// order to republish a coherent word on every exit path.
	fn try_acquire_refill_lock(&self) -> Result<usize, BlockRequest> {
		let prev = Word(self.word.swap(Word::locked().0, Ordering::AcqRel));

		if prev.is_capped() {
			// Another thread latched the quota while we were arriving, and our swap just
			// clobbered it. Restore the terminal state rather than leaving the lock set.
			self.publish(Word::capped(prev.addr()));
			return Err(BlockRequest::Capped);
		}
		if prev.is_locked() {
			// Another thread already holds it and will publish a fresh word when done.
			// Our swap wrote the same locked value, so nothing was lost.
			return Err(BlockRequest::Retry);
		}
		Ok(prev.addr())
	}

	fn quota_exhausted(&self) -> bool {
		let Some(limit) = self.hyperblock_max_count else {
			return false;
		};
		self.hypers_taken_count.load(Ordering::Relaxed) >= limit.get() as usize
	}

	/// Publishes a new word, releasing the refill lock.
	///
	/// # Invariant
	///
	/// `CAPPED` never carries `LOCK`. Both capping paths funnel through here, so the
	/// terminal state is always reachable-and-unlocked. Without this, capping via the
	/// clobber-restore path would leave the word permanently locked, and correctness
	/// would rest on `state()` happening to test `CAPPED` before `LOCK`.
	fn publish(&self, word: Word) {
		debug_assert!(
			!(word.is_capped() && word.is_locked()),
			"CAPPED must never carry LOCK: {word:?}"
		);
		self.word.store(word.0, Ordering::Release);
	}
}

/// Allocates one hyperblock, aligned to its own size. Returns its address.
fn alloc_hyperblock() -> Option<usize> {
	#[cfg(test)]
	if fault::take_failure() {
		return None;
	}
	// SAFETY: HYPERBLOCK_SIZE is a non-zero power of two and is trivially a multiple of
	// itself, which is what aligned_alloc requires of its alignment and size.
	let ptr = unsafe { libc::aligned_alloc(HYPERBLOCK_SIZE, HYPERBLOCK_SIZE) };
	if ptr.is_null() {
		// The only documented failure for a well-formed request is ENOMEM; treat anything
		// else the same way rather than aborting on an unexpected errno.
		return None;
	}
	Some(ptr as usize)
}

/// Simulated allocation failure, so the OOM paths can be tested.
///
/// Compiled out of non-test builds entirely.
///
/// Deliberately **thread-local**, not a global. Cargo runs tests in parallel threads
/// within one binary, and a global switch leaks pending failures into unrelated tests --
/// a runtime smoke test in another module suddenly fails to start. Serialising the
/// fault-injecting tests with a mutex does not fix that, because the victims never take
/// the mutex. Thread-local scoping makes the leak structurally impossible: only the
/// thread that armed a failure can consume one.
#[cfg(test)]
mod fault {
	use core::cell::Cell;

	thread_local! {
		static FAIL_NEXT: Cell<usize> = const { Cell::new(0) };
	}

	/// Arms the next `n` hyperblock allocations *on this thread* to fail.
	pub fn fail_next(n: usize) {
		FAIL_NEXT.with(|c| c.set(n));
	}

	/// Consumes one pending failure, if any.
	pub fn take_failure() -> bool {
		FAIL_NEXT.with(|c| {
			let n = c.get();
			if n == 0 {
				return false;
			}
			c.set(n - 1);
			true
		})
	}
}

#[cfg(test)]
mod tests {
	use super::*;
	use std::collections::HashSet;
	use std::sync::Arc;

	fn mk(max_hypers: u32) -> RootAllocator {
		RootAllocator::new(max_hypers).expect("allocation failed")
	}

	// -- Word: the encoding, tested without allocating anything ---------------------

	#[test]
	fn word_round_trips_addr_and_index() {
		// This is the layer the shipped index-masking bug would have been caught at.
		//
		// Every address here is non-zero: address 0 is not a representable hyperblock
		// base (it comes from aligned_alloc, which never returns null), and block_ptr
		// relies on that.
		let addrs = [HYPERBLOCK_SIZE, 0x7f_1234_0000_0000 & ADDR_MASK, ADDR_MASK];
		let indices = [0usize, 1, 7, 511, BLOCKS_PER_HYPERBLOCK - 1];
		for addr in addrs {
			for index in indices {
				let w = Word::ready(addr, index);
				assert_eq!(w.addr(), addr, "addr lost for {w:?}");
				assert_eq!(w.index(), index, "index lost for {w:?}");
				assert!(!w.is_locked());
				assert!(!w.is_capped());
				assert_eq!(
					w.block_ptr().as_ptr() as usize,
					addr + index * BLOCK_SIZE,
					"block_ptr wrong for {w:?}"
				);
			}
		}
	}

	#[test]
	fn word_constructors_produce_expected_states() {
		let addr = HYPERBLOCK_SIZE * 3;
		assert_eq!(Word::ready(addr, 5).state(), State::Ready { addr, index: 5 });
		assert_eq!(Word::locked().state(), State::Refilling);
		assert_eq!(Word::capped(addr).state(), State::Capped);
		assert_eq!(Word::parked(addr).state(), State::Exhausted { addr });
	}

	#[test]
	fn capped_outranks_everything() {
		// state() must test CAPPED first: a capped word may legitimately be observed
		// with a past-the-limit index, and must still read as terminal.
		let addr = HYPERBLOCK_SIZE;
		let w = Word(Word::capped(addr).0 | (BLOCKS_PER_HYPERBLOCK << INDEX_SHIFT));
		assert_eq!(w.state(), State::Capped);
	}

	#[test]
	fn flag_bits_survive_index_overflow() {
		// The core invariant: fetch_add on the index can never disturb LOCK or CAPPED,
		// which is what makes a shredded address unobservable.
		let word = AtomicUsize::new((!0 << INDEX_SHIFT) | LOCK | CAPPED);
		for _ in 0..5 {
			let old = Word(word.fetch_add(1 << INDEX_SHIFT, Ordering::Relaxed));
			assert!(old.is_locked());
			assert!(old.is_capped());
		}
	}

	// -- Handing out blocks -----------------------------------------------------------

	#[test]
	fn hands_out_distinct_blocks() {
		let alloc = mk(0);
		let mut seen = HashSet::new();
		// Draw more than one hyperblock's worth so at least one refill happens.
		for _ in 0..BLOCKS_PER_HYPERBLOCK * 3 {
			match alloc.try_get_block() {
				BlockRequest::Got(p) => {
					assert!(seen.insert(p.as_ptr() as usize), "block {p:?} handed out twice");
				}
				BlockRequest::Retry => {}
				BlockRequest::Capped => panic!("unbounded allocator reported Capped"),
			}
		}
		assert!(seen.len() > BLOCKS_PER_HYPERBLOCK, "no refill was exercised");
	}

	/// Distinctness alone is a weak assertion -- an allocator that returns a fresh
	/// hyperblock on every call also passes it, while wasting all but one block of each.
	/// Pin down that blocks are actually carved *out of* hyperblocks.
	#[test]
	fn blocks_are_carved_out_of_hyperblocks() {
		let alloc = mk(0);
		let mut bases = HashSet::new();
		let mut got = 0usize;
		for _ in 0..BLOCKS_PER_HYPERBLOCK * 3 {
			if let BlockRequest::Got(p) = alloc.try_get_block() {
				got += 1;
				bases.insert(p.as_ptr() as usize & !(HYPERBLOCK_SIZE - 1));
			}
		}
		assert!(
			bases.len() <= 4,
			"expected ~3 hyperblocks for {got} blocks, saw {} -- blocks are not being \
			 carved out of hyperblocks",
			bases.len()
		);
		assert!(got >= BLOCKS_PER_HYPERBLOCK, "expected at least one full hyperblock");
	}

	/// Within a single hyperblock the index must advance one block at a time.
	#[test]
	fn consecutive_blocks_are_adjacent() {
		let alloc = mk(0);
		let mut prev: Option<usize> = None;
		let mut adjacent = 0usize;
		for _ in 0..BLOCKS_PER_HYPERBLOCK / 2 {
			if let BlockRequest::Got(p) = alloc.try_get_block() {
				let addr = p.as_ptr() as usize;
				if prev == Some(addr - BLOCK_SIZE) {
					adjacent += 1;
				}
				prev = Some(addr);
			}
		}
		assert!(
			adjacent > 0,
			"no two consecutive draws were one block apart -- the index is not advancing \
			 within a hyperblock"
		);
	}

	#[test]
	fn blocks_are_block_aligned() {
		let alloc = mk(0);
		for _ in 0..256 {
			if let BlockRequest::Got(p) = alloc.try_get_block() {
				assert_eq!(p.as_ptr() as usize % BLOCK_SIZE, 0, "{p:?} is not block-aligned");
			}
		}
	}

	// -- Quota ------------------------------------------------------------------------

	#[test]
	fn quota_latches_and_is_terminal() {
		// One hyperblock only. Drain it, then every subsequent call must report Capped.
		let alloc = mk(1);
		let mut got = 0usize;
		let mut capped = false;
		for _ in 0..BLOCKS_PER_HYPERBLOCK * 2 {
			match alloc.try_get_block() {
				BlockRequest::Got(_) => got += 1,
				BlockRequest::Retry => {}
				BlockRequest::Capped => {
					capped = true;
					break;
				}
			}
		}
		assert!(capped, "quota of 1 hyperblock was never enforced");
		assert!(got <= BLOCKS_PER_HYPERBLOCK, "handed out more blocks than the quota allows");

		// Terminal, including after the index is driven far past the point where it
		// carries into the address bits.
		for _ in 0..10_000 {
			assert_eq!(alloc.try_get_block(), BlockRequest::Capped);
		}
	}

	#[test]
	fn capped_is_never_locked() {
		// The invariant from publish(): if capping left LOCK set, the allocator would be
		// permanently locked and correctness would rest on state()'s check order.
		let alloc = mk(1);
		while alloc.try_get_block() != BlockRequest::Capped {}
		let w = Word(alloc.word.load(Ordering::Acquire));
		assert!(w.is_capped(), "expected capped, got {w:?}");
		assert!(!w.is_locked(), "capped word must not carry LOCK: {w:?}");
	}

	// -- Failure injection ------------------------------------------------------------

	/// Draws until the hyperblock is spent, so the next call must refill.
	fn drain_one_hyperblock(alloc: &RootAllocator) {
		let mut drawn = 0;
		while drawn < BLOCKS_PER_HYPERBLOCK {
			if let BlockRequest::Got(_) = alloc.try_get_block() {
				drawn += 1;
			}
		}
	}

	#[test]
	fn oom_reports_retry_then_recovers() {
		let alloc = mk(0);
		drain_one_hyperblock(&alloc);

		// Refills fail: transient, so Retry -- never Capped, the quota is unbounded.
		fault::fail_next(3);
		for _ in 0..3 {
			assert_eq!(alloc.try_get_block(), BlockRequest::Retry, "OOM must be transient");
		}

		// Memory comes back.
		assert!(
			matches!(alloc.try_get_block(), BlockRequest::Got(_)),
			"allocator did not recover once allocation succeeded again"
		);
	}

	#[test]
	fn oom_parking_does_not_accumulate_index() {
		let alloc = mk(0);
		drain_one_hyperblock(&alloc);

		// Each failed refill republishes the index at the limit rather than letting it
		// climb, so cycling through many OOM attempts must not drift it upward.
		for _ in 0..50 {
			fault::fail_next(1);
			assert_eq!(alloc.try_get_block(), BlockRequest::Retry);
			let w = Word(alloc.word.load(Ordering::Acquire));
			assert_eq!(
				w.index(),
				BLOCKS_PER_HYPERBLOCK,
				"OOM parking let the index accumulate: {w:?}"
			);
		}
	}

	#[test]
	fn quota_outranks_oom() {
		// At quota, an allocation failure must still report the terminal Capped rather
		// than the transient Retry -- the quota check runs before the allocation.
		let alloc = mk(1);
		drain_one_hyperblock(&alloc);
		fault::fail_next(100);
		assert_eq!(
			alloc.try_get_block(),
			BlockRequest::Capped,
			"at quota, OOM must report Capped, not Retry"
		);
	}

	// -- Concurrency ------------------------------------------------------------------

	#[test]
	fn concurrent_draws_never_alias() {
		let alloc = Arc::new(mk(0));
		let threads: Vec<_> = (0..8)
			.map(|_| {
				let alloc = Arc::clone(&alloc);
				std::thread::spawn(move || {
					let mut mine = Vec::new();
					for _ in 0..4096 {
						if let BlockRequest::Got(p) = alloc.try_get_block() {
							mine.push(p.as_ptr() as usize);
						}
					}
					mine
				})
			})
			.collect();

		let mut seen = HashSet::new();
		for t in threads {
			for addr in t.join().expect("worker thread panicked") {
				assert!(seen.insert(addr), "address {addr:#x} handed to two threads");
			}
		}
	}
}
