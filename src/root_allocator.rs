use core::sync::atomic::{AtomicU32, Ordering};
use core::alloc::Layout;
use core::cell::UnsafeCell;

use libc;

pub struct RootAllocator(UnsafeCell<RootAllocatorInner>);

#[repr(C)]
#[repr(align(64))]
struct RootAllocatorInner {
	hyperblock_start_addr: *mut (),
	subblock_index: AtomicU32,
	hyperblock_bytesize: u32,
	slab_bytesize: u32,
	slab_alignment: u32,
	slab_index_limit: u32,
	hypers_taken_count: AtomicU32,
	hyperblock_max_count: u32,
}

unsafe impl Sync for RootAllocator {}

pub fn try_mk_block_source(
	hyperblock_bytesize: u32,
	subblock_bytesize: u32,
	align: u32,
	hyperblock_max_count: u32
) -> Option<RootAllocator> {
	let block_count = hyperblock_bytesize / subblock_bytesize;
	let tess_ok = block_count * subblock_bytesize == hyperblock_bytesize;
	let non_zero = hyperblock_bytesize != 0 && subblock_bytesize != 0;
	let ok = tess_ok && non_zero;
	assert!(ok, "Subblocks must tessalate any hyperblock without residue!");
	let align_pow_two = align.is_power_of_two();
	assert!(align_pow_two, "Alignment of subblocks must be a 2^N number");
	let aling_less_than_sub = subblock_bytesize >= align;
	assert!(aling_less_than_sub, "Size of subblock must not be less than alignment");
	let spare_bit_patterns_in_index = block_count <= u32::MAX>>1;
	assert!(spare_bit_patterns_in_index, "BRUH WHAT ARE THOSE NUMBERS!");

	let init_alloc = alloc_hyper(
		unsafe { Layout::from_size_align_unchecked(
							hyperblock_bytesize as _,
							align as _) }
	);
	let init_hyper = match init_alloc {
		Some(hb) => hb,
		None => return None,
	};
	Some(RootAllocator(UnsafeCell::new(RootAllocatorInner {
		hyperblock_start_addr: init_hyper,
		subblock_index: AtomicU32::new(0),
		hyperblock_bytesize,
		slab_bytesize: subblock_bytesize,
		slab_alignment: align,
		slab_index_limit: block_count,
		hypers_taken_count: AtomicU32::new(0),
		hyperblock_max_count
	})))
}

fn alloc_hyper(layout: Layout) -> Option<*mut ()> {
	use core::ptr::null_mut;
	let len = layout.size();
	let ptr = unsafe { libc::aligned_alloc(layout.align(), len) };
	if ptr == null_mut() {
		let ec = unsafe { libc::__errno_location().read() };
		match ec {
			libc::ENOMEM => return None,
			libc::EINVAL | _ => unreachable!(),
		}
	}
	return Some(ptr.cast())
}

/// its okay to spin on this
pub fn try_get_block(source:&RootAllocator) -> Option<*mut ()> {
	let inner = unsafe { &mut*source.0.get() };
	let got_alloc_limit = inner.hyperblock_max_count != 0;
	if got_alloc_limit {
		let current_hyper_count = inner.hypers_taken_count.load(Ordering::Relaxed);
		if current_hyper_count >= inner.hyperblock_max_count {
			// have have exhausted the resource.
			// cap the count so that we dont runaway to overflow
			inner.hypers_taken_count.store(inner.hyperblock_max_count, Ordering::Relaxed);
			return None
		}
	}
	let old = inner.subblock_index.fetch_add(1 << 1, Ordering::AcqRel);
	let is_locked = old & 1 != 0;
	if is_locked { 
		// some thread is refilling this
		return None
	}
	let free_slab_index = old >> 1;
	let overrun = free_slab_index >= inner.slab_index_limit;
	if overrun {
		// entire hyperblock is consumed by this point.
		// lock for mem refill
		let old = inner.subblock_index.swap(1, Ordering::AcqRel);
		let is_already_locked = old & 1 != 0;
		if is_already_locked { 
			// some other thread has locked this object for refill
			return None
		}
		// weve just locked this for refill.
		// so lets try to refill!
		let new_hyper = alloc_hyper(
			unsafe { Layout::from_size_align_unchecked(
								inner.hyperblock_bytesize as usize, 
								inner.slab_alignment as usize) }
		);
		let hb = match new_hyper {
			Some(hb) => hb,
			None => {
				// allocation failed because system got no spare memory at the moment!
				// we store a special index to keep this
				// routine going through this path as long as there is no memory.
				// this guarantees that even in oom,
				// callers of this routine can spin on it as
				// long as they want without disruption
				let guaranteed_overrun = inner.slab_index_limit;
				inner.subblock_index.store(guaranteed_overrun, Ordering::Relaxed);
				return None
			},
		};
		inner.hyperblock_start_addr = hb;
		// we reserve first slab for ourselves
		inner.subblock_index.store(1 << 1, Ordering::Release);
		// bump limit counter
		inner.hypers_taken_count.fetch_add(1, Ordering::Relaxed);
		return Some(hb)
	}
	let offset_to_new_slab = (free_slab_index as usize) * (inner.slab_bytesize as usize);
	let hb_start = inner.hyperblock_start_addr as usize;
	let fresh_block_addr = hb_start + offset_to_new_slab;
	// fresh_block_addr points to a valid unonwned memory location
	return Some(fresh_block_addr as *mut _)
}

