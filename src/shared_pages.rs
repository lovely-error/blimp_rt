
use core::sync::atomic::{AtomicUsize, Ordering};
use core::mem::MaybeUninit;

use crate::commons::static_assert;

#[repr(C)]
#[repr(align(4096))]
pub struct FreePage {
	pub next_page: *mut FreePage,
	_filler: MaybeUninit<[u8; 4096-size_of::<*mut FreePage>()]>
}
static_assert!(@ size_of::<FreePage>() == 4096, "Invalid page size");

pub struct SharedPageStore(AtomicUsize);

impl SharedPageStore {
	fn new() -> Self {
		// 
		todo!()
	}
	const Locked: usize = usize::MAX;
	fn try_get_free_page(&self) -> Option<*mut FreePage> {
		
	}
	fn put_one(&self, page_ptr:*mut FreePage) {
		let smth = self.0.load(Ordering::Acquire);
		if smth == 0 { return }
		
	}
}