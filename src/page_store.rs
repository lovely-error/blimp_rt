use core::mem::MaybeUninit;
use core::cell::UnsafeCell;
use crate::commons::static_assert;
use crate::root_allocator::BLOCK_SIZE;
use core::ptr::null_mut;

// A free page is one block from the root allocator, so its size and alignment must match
// BLOCK_SIZE exactly. `repr(align)` needs a literal, so the 4096 below cannot be written
// in terms of the constant -- the static_asserts are what keep the two in step.
#[repr(C)]
#[repr(align(4096))]
pub struct FreePage {
	pub next_page: *mut FreePage,
	_padding: MaybeUninit<[u8; BLOCK_SIZE - size_of::<*mut FreePage>()]>
}
static_assert!(@ size_of::<FreePage>() == BLOCK_SIZE, "FreePage must be exactly one block");
static_assert!(@ align_of::<FreePage>() == BLOCK_SIZE, "FreePage must be block-aligned");

pub struct PageBank(UnsafeCell<PageBankInner>);
struct PageBankInner {
	head: *mut FreePage
}
impl PageBank {
	pub fn mk_empty() -> Self {
		Self(UnsafeCell::new(PageBankInner { head: null_mut() }))
	}
	fn inner(&self) -> &mut PageBankInner {
		unsafe { &mut*self.0.get() }
	}
	pub fn put(&self, page_ptr:*mut FreePage) {
		let inner = self.inner();
		unsafe{(&mut*page_ptr).next_page = inner.head};
		inner.head = page_ptr;
	}
	pub fn try_get(&self) -> Option<(*mut FreePage, impl FnOnce())> {
		let inner = self.inner();
		if inner.head.is_null() { return None }
		let current = inner.head;
		let new_head = unsafe{(&*inner.head).next_page};
		let detach = move || { inner.head = new_head; };
		return Some((current, detach))
	}
}