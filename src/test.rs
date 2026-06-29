
use std::alloc::Layout;
use std::ptr::copy_nonoverlapping;
use std::task::{Context, Poll};
use std::mem::MaybeUninit;
use std::hint::black_box;
use core::mem::transmute;
use core::mem::forget;

fn main() {	
	__();
}

fn __() {
	#[repr(C)]
	#[repr(align(8))]
	struct Align8<T>(u8, T);
	type OpaquePoll<R> = fn (*mut (), &mut Context) -> Poll<R>;
	fn poll<R, F:Future<Output=R>>(_:&F) -> OpaquePoll<R> {
		unsafe { transmute(F::poll as *mut ()) }
	}
	fn outer<F>(fu:F) -> impl Future<Output=(*mut (), OpaquePoll<()>)> where F:Future<Output=()> {
		let poll = poll(&fu);
		let fu = Align8(0, fu);
		let mut d = MaybeUninit::new(fu);
		core::future::poll_fn(move |_| {
			let l = Layout::for_value(&d);
			let mem = unsafe { std::alloc::alloc(l) };
			unsafe { copy_nonoverlapping(d.as_mut_ptr().cast::<u8>(), mem, l.size()) };
			return Poll::Ready((mem.cast(), poll))
		})
	}

	let v = outer(async {
		let a = [0u8;7];
		async{}.await;
		black_box(a);
		println!("I greet thee");
	});
	let size = size_of_val(&v);
	let align = align_of_val(&v);
	let poll = poll(&v);
	let mem = unsafe { std::alloc::alloc(std::alloc::Layout::from_size_align(size, align).unwrap()) };
	unsafe { copy_nonoverlapping((&raw const v).cast::<u8>(), mem, size) };
	forget(v);
	
	
	let mut ctx = std::task::Context::from_waker(std::task::Waker::noop());
	let k = poll(mem.cast(), &mut ctx);
	let Poll::Ready((ptr, poll)) = k else { panic!() };
	
	let k = poll(ptr, &mut ctx);
	match k {
		Poll::Ready(_) => (),
		Poll::Pending => panic!(),
	}
}