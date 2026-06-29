#![feature(decl_macro)]
#![feature(iter_from_coroutine)]
#![feature(coroutines)]
#![feature(likely_unlikely)]
#![feature(coroutine_trait)]
#![feature(local_waker)]
#![feature(context_ext)]
#![feature(impl_trait_in_bindings)]
#![feature(const_trait_impl)]

mod root_allocator;
mod commons;
mod rt;
// mod shared_pages;
// mod page_pool;
mod page_store;
// mod futuristic;
// mod test;

pub use rt::{
	RtRef, RtCreationFailure,
	mk_configured_runtime,
	RtConfig, ThreadLimit, MemoryConsumptionMode, MemoryConsumptionLimit,
	poll_coro,
	launch_detached,
	check_memory_pressure,
	yield_now,
	launch_deferred
};