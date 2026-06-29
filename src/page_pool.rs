use crate::commons::{static_assert};
use core::sync::atomic::{AtomicU32, Ordering};
use core::alloc::Layout;
use core::cell::UnsafeCell;

use libc;

pub struct PagePool(UnsafeCell<PagePoolInner>);

struct PagePoolInner {
	hyperblock_start_addr: *mut (),
	subblock_index: AtomicU32,
	slab_bytesize: u32,
	slab_index_limit: u32,
}

unsafe impl Sync for PagePool {}

pub fn try_mk_page_pool<
	const HYPERBLOCK_BYTESIZE: u32,
	const SUBBLOCK_BYTESIZE: u32,
	const ALIGN: u32
>() -> Option<PagePool> {
	const {
		let block_count = HYPERBLOCK_BYTESIZE / SUBBLOCK_BYTESIZE;
		let tess_ok = block_count * SUBBLOCK_BYTESIZE == HYPERBLOCK_BYTESIZE;
		let non_zero = HYPERBLOCK_BYTESIZE != 0 && SUBBLOCK_BYTESIZE != 0;
		let ok = tess_ok && non_zero;
		static_assert!(ok, "Subblocks must tessalate any hyperblock without residue!");
		let align_pow_two = ALIGN.is_power_of_two();
		static_assert!(align_pow_two, "Alignment of subblocks must be a 2^N number");
		let aling_less_than_sub = SUBBLOCK_BYTESIZE >= ALIGN;
		static_assert!(aling_less_than_sub, "Size of subblock must not be less than alignment");
		let spare_bit_patterns_in_index = block_count <= u32::MAX>>1;
		static_assert!(spare_bit_patterns_in_index, "BRUH WHAT ARE THOSE NUMBERS!");
	};

	let new_hyper = alloc_hyper(
		unsafe { Layout::from_size_align_unchecked(
							HYPERBLOCK_BYTESIZE as usize,
							ALIGN as usize) }
	);
	let hb = match new_hyper {
		Some(hb) => hb,
		None => return None,
	};
	let block_count = HYPERBLOCK_BYTESIZE / SUBBLOCK_BYTESIZE;
	Some(PagePool(UnsafeCell::new(PagePoolInner {
		hyperblock_start_addr: hb,
		subblock_index: AtomicU32::new(0),
		slab_bytesize: SUBBLOCK_BYTESIZE,
		slab_index_limit: block_count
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
pub fn try_get_block(source:&PagePool) -> Option<*mut ()> {
	let inner = unsafe { &mut*source.0.get() };
	let free_slab_index = inner.subblock_index.fetch_add(1, Ordering::AcqRel);
	let overrun = free_slab_index >= inner.slab_index_limit;
	if overrun {
		// we dont reallocate memory once the pool was exhausted
		inner.subblock_index.store(inner.slab_index_limit, Ordering::Relaxed);
		return None;
	}
	let offset_to_new_slab = (free_slab_index as usize) * (inner.slab_bytesize as usize);
	let hb_start = inner.hyperblock_start_addr as usize;
	let fresh_block_addr = hb_start + offset_to_new_slab;
	// fresh_block_addr points to a valid unonwned memory location
	return Some(fresh_block_addr as *mut _)
}


