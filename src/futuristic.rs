use core::task::{Poll, Context};
use core::pin::Pin;
use core::mem::ManuallyDrop;

pub trait Futura<R, Ctx>: Future<Output = R> {
	/// Use must guarantee that your invocation hierarachy does
	/// not contain any uses of core::task::Context.
	/// Your code will explode otherwise!
	unsafe fn poll(self:Pin<&mut Self>, ctx: Ctx) -> Poll<R> {
		const { assert!(size_of::<Ctx>() <= size_of::<&mut Context>(), "Invalid size of context") }
		#[repr(C)]
		union Cast<A, B> {
			view_1: ManuallyDrop<A>,
			view_2: ManuallyDrop<B>
		}
		let caster = Cast::<Ctx, &mut Context> { view_1: ManuallyDrop::new(ctx) };
		let projection = unsafe { caster.view_2 };
		let projection = ManuallyDrop::into_inner(projection);
		let outcome = <Self as Future>::poll(self, projection);
		return outcome
	}
}
// this is done only to enable async/await syntax
impl <R, Ctx, T:Future<Output=R>> Futura<R, Ctx> for T {}

#[test]
#[ignore]
fn __() {
	fn test() -> impl Futura<(), ()> {
		async {
			println!("Safe & sound!");
		}
	}
	let thing = test();
	let ptr = core::pin::pin!(thing);
	// this is totaly reasonable, because
	// nothing "down there" in `test` future uses Context crap
	let _ = unsafe { Futura::poll(ptr, ()) };
	
	let thing = async {
		// DONT DO THIS!
		core::future::poll_fn(|cx| {
			println!("Setting your computer on fire... Please, wait");
			cx.waker().wake_by_ref();
			Poll::<()>::Pending
		})
		.await;
	};
	let ptr = core::pin::pin!(thing);
	// uncomment to set your computer on fire.
	// let _ = unsafe { Futura::poll(ptr, ()) };
}