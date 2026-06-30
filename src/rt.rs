use core::sync::atomic::{AtomicUsize, AtomicU32, Ordering, fence};
use core::mem::{MaybeUninit, transmute, forget, offset_of, ManuallyDrop as ManualDrop};
use core::ptr::{null_mut, copy_nonoverlapping};
use core::fmt::Debug;
use core::task::{Poll, Context, Waker, ContextBuilder};
use core::ops::{Coroutine, CoroutineState};
use std::alloc::Layout;
use libc;
use crate::root_allocator::{RootAllocator, try_mk_block_source, try_get_block};
use crate::commons::{PageSource, static_assert};
use core::pin::Pin;
use core::cell::UnsafeCell;
use core::hint::{unlikely, cold_path};
use crate::page_store::{FreePage, PageBank};
use std::time::Instant;


const fn check_layout_for_frame<T>() {
	let frame_size = size_of::<InlineTask<T>>();
	let frame_align = align_of::<InlineTask<T>>();
	let align_ok = frame_align <= 64;
	static_assert!(align_ok, "Forbidden alignment of a task");
	
	let size = size_of::<TaskPageMetadata>()
		.next_multiple_of(frame_align)
		+ frame_size;
	let size_ok = size <= size_of::<TaskPage>();
	static_assert!(size_ok, "Forbiden size of a task");
}

type OpaquePollFun = fn (*mut (), &mut Context) -> Poll<()>;
fn mk_poll_fun<F>() -> OpaquePollFun where F:Future<Output = ()> {
	unsafe { transmute::<_, OpaquePollFun>(F::poll as *mut ()) }
}

#[repr(C)]
#[repr(align(8))]
struct InlineTask<T>(TaskHeader, T);

pub struct RtRef(*mut Shared);
impl RtRef {
	fn inner(&self) -> Pin<&mut Shared> {
		unsafe {
			Pin::new(&mut*self.0)
		}
	}
	/// Creates another reference to the runtime. Internally increments 
	/// a reference counter. Paired with the `release` procedure.
	pub fn retain(&self) -> Self {
		let inner = self.inner();
		inner.ref_count.fetch_add(1, Ordering::AcqRel);
		Self(self.0)
	}
	fn release_inner(&self) {
		let inner = self.inner();
		let old = inner.ref_count.fetch_sub(1, Ordering::Release);
		let terminate = old == 1;
		if !terminate { return }
		for worker in inner.workers_slice() {
			worker.wait_retired();
		}
		fence(Ordering::Acquire);
		unsafe { libc::free(self.0.cast()) };
		return;
	}
	/// Disposes of this runtime reference.
	/// Mind that last user of the runtime will have to await completion of all active task 
	/// if there are any
	pub fn release(self) {
		self.release_inner();
		forget(self);
	}
	/// Schedules given task for execution.
	/// This procedure pauses the hosting thread until the submitted task completes.
	pub fn run_to_completion<F, R>(&self, task: F) -> R where F: Future<Output = R> {
		check_layout_for_frame::<F>();
		let mut result = MaybeUninit::<R>::uninit();
		let task = async {
			let val = task.await;
			result.write(val);
		};
		fn mk_thread_resuming_task<F:Future<Output = ()>>(
			task: F,
			thread_resume_token: *const AtomicU32,
		) -> InlineTask<F> {
			InlineTask(
				TaskHeader {
					resume_token_ptr: thread_resume_token,
					offset_to_frame: offset_of!(InlineTask<F>, 1) as _,
					resume_type: ThreadResumeType::OnCompletion,
					task_size: size_of::<InlineTask<F>>() as _,
					poll_fun: mk_poll_fun::<F>()
				},
				task
			)
		}
		let resume_token = AtomicU32::new(0);
		let task = mk_thread_resuming_task(task, &resume_token);
		let mut fu = ManualDrop::new(task);
		let msg = MsgItem::mk_from(&mut fu, MsgType::TaskFromThread);
		let sh = self.inner();
		let range = sh.workers_slice();
		'send_loop: loop {
			for worker in range {
				let ok = worker.msg_sink.try_send(msg);
				if ok { break 'send_loop }
			}
		}
		'wait_loop:loop {
			futex_wait(&raw const resume_token as _, 0);
			let val = resume_token.load(Ordering::Relaxed);
			if val == u32::MAX { break 'wait_loop }
		}
		fence(Ordering::AcqRel);
		return unsafe { result.assume_init() }
	}
	/// Schedules given task for eventual execution.
	/// This procedure completes as soon as possible, without waiting for 
	/// the completion of the submited task.
	pub fn submit_for_completion<F>(&self, task: F) where F: Future<Output = ()> + 'static {
		check_layout_for_frame::<F>();
		fn mk_thread_resuming_task<F:Future<Output = ()>>(
			task: F,
			thread_resume_token: *const AtomicU32,
		) -> InlineTask<F> {
			InlineTask(
				TaskHeader {
					resume_token_ptr: thread_resume_token,
					offset_to_frame: offset_of!(InlineTask<F>, 1) as _,
					resume_type: ThreadResumeType::OnAccept,
					task_size: size_of::<InlineTask<F>>() as _,
					poll_fun: mk_poll_fun::<F>()
				},
				task
			)
		}
		let thread_resume_token = AtomicU32::new(0);
		let fu = mk_thread_resuming_task(task, &thread_resume_token);
		let mut fu = ManualDrop::new(fu);
		let msg = MsgItem::mk_from(&mut fu, MsgType::TaskFromThread);
		let sh = self.inner();
		let range = sh.workers_slice();
		'send_loop: loop {
			for worker in range {
				let ok = worker.msg_sink.try_send(msg);
				if ok { break 'send_loop }
			}
		}
		loop {
			// its okay to spin on this cause its likely
			// that thread adoption will happen rather sooner
			let val = thread_resume_token.load(Ordering::Acquire);
			if val == u32::MAX { break }
			core::hint::spin_loop();
		}
		return ()
	}
}

impl Drop for RtRef {
	fn drop(&mut self) {
		self.release_inner();
	}
}

#[derive(Debug, Clone, Copy)]
pub enum RtCreationFailure {
	NotEnoughMemory,
	NoAffinityPermission,
	CouldntCreateThreads
}

#[derive(Debug, Clone, Copy)]
pub enum MemoryConsumptionLimit {
	GiB(u32),
	MiB(u32)
}
#[derive(Debug, Clone, Copy)]
pub enum MemoryConsumptionMode {
	Unbounded,
	Limited(MemoryConsumptionLimit)
}
#[derive(Debug, Clone, Copy)]
pub enum ThreadLimit {
	Unbounded,
	Limited(u32)
}
#[derive(Debug, Clone, Copy)]
pub struct RtConfig {
	thread_limit: ThreadLimit,
	memory_consumption_mode: MemoryConsumptionMode
}
impl RtConfig {
	pub fn mk_for_machine_with_abundant_resources() -> Self {
		RtConfig { 
			thread_limit: ThreadLimit::Unbounded,
			memory_consumption_mode: MemoryConsumptionMode::Unbounded
		}
	}
}

pub fn mk_configured_runtime(
	config: RtConfig
) -> Result<RtRef, RtCreationFailure> {
	let (core_count, mut index_iter) = match mk_core_index_iter() {
		Ok(k) => k,
		Err(err) => return Err(err),
	};
	let bc = match config.memory_consumption_mode {
		MemoryConsumptionMode::Unbounded => 0,
		MemoryConsumptionMode::Limited(mode) => match mode {
			MemoryConsumptionLimit::GiB(n) => {
				assert!(n > 0);
				n*1024*1024*1024 / (1*1024*1024)
			},
			MemoryConsumptionLimit::MiB(n) => {
				assert!(n > 0);
				n*1024*1024 / (1*1024*1024)
			},
		},
	};
	let bs = match try_mk_block_source(1*1024*1024, 4096, 4096, bc) {
		Some(k) => k,
		None => return Err(RtCreationFailure::NotEnoughMemory),
	};
	let mut allocation_size = size_of::<Shared>();
	allocation_size = allocation_size.next_multiple_of(align_of::<Worker>());
	allocation_size += size_of::<Worker>() * core_count;
	let rt_alloc_addr = unsafe { libc::aligned_alloc(4096, allocation_size) };
	let share_ptr = rt_alloc_addr.cast::<Shared>();
	let worker_array_start = 
		rt_alloc_addr.map_addr(|i| (i + size_of::<Shared>()).next_multiple_of(align_of::<Worker>()))
			.cast::<Worker>()
	;
	debug_assert!(worker_array_start.is_aligned());
	unsafe { share_ptr.write(Shared {
			workers: worker_array_start,
			workers_count: core_count as _,
			ref_count: AtomicU32::new(1),
			rt_allocation_size: allocation_size,
			root_allocator: bs
		}) };
	fence(Ordering::SeqCst);
	let mut ws_ptr = worker_array_start;
	let end_ptr = unsafe { rt_alloc_addr.byte_add(allocation_size) };
	let mut thread_creation_failed = false;
	let mut ix = 0;
	let mut wsr_inited = 0;
	let thread_limit = match config.thread_limit {
		ThreadLimit::Unbounded => u32::MAX,
		ThreadLimit::Limited(n) => {
			assert!(n > 0);
			n
		},
	};
	loop {
		if ws_ptr == end_ptr as _ { break }
		let core_ix = index_iter.next();
		let core_ix = match core_ix {
			Some(core_ix) => core_ix,
			None => { thread_creation_failed = true; break },
		};
		let w = Worker::new(
			ws_ptr, 
			share_ptr, 
			ws_ptr, 
			core_ix,
		);
		match w {
			Ok(_) => (),
			Err(_) => { thread_creation_failed = true; break },
		};
		let ok = unsafe { (&*ws_ptr).wait_init_done() };
		if !ok {
			thread_creation_failed = true; break
		}
		unsafe {
			ws_ptr = ws_ptr.add(1);
		}
		ix += 1;
		wsr_inited += 1;
		if wsr_inited == thread_limit { break }
	}
	if unlikely(thread_creation_failed) {
		let mut ix2 = 0;
		loop {
			if ix2 == ix { break  }
			unsafe {
				let ptr = worker_array_start.add(ix2).as_mut_unchecked();
				libc::pthread_kill(ptr.thread, libc::SIGKILL);
			}
			ix2 += 1;
		}
		unsafe { libc::free(rt_alloc_addr) };
		return Err(RtCreationFailure::CouldntCreateThreads)
	}
	let sh = rt_alloc_addr.cast::<Shared>();
	return Ok(RtRef(sh))
}

#[repr(C)]
struct Shared {
	workers: *mut Worker,
	workers_count: u32,
	ref_count: AtomicU32,
	rt_allocation_size: usize,
	root_allocator: RootAllocator
}
impl Shared {
	fn workers_slice(&self) -> &[Worker] {
		unsafe { 
			core::slice::from_raw_parts(self.workers, self.workers_count as usize)
		}
	}
}

#[repr(C)]
#[repr(align(64))]
struct Worker {
	shared_data: *mut Shared,
	thread: libc::pthread_t,
	core_ix: usize,
	init_code: AtomicU32,
	msg_sink: MsgSink,
	task_set: TaskSet,
	free_pages: PageBank,
}
impl Worker {
	fn new(
		ptr: *mut Worker,
		shared:*mut Shared,
		worker_ptr:*mut Worker,
		core_ix:usize,
	) -> Result<(), ()> {
		unsafe { ptr.write(Worker {
					shared_data: shared,
					thread: null_mut(),
					core_ix,
					init_code: AtomicU32::new(WorkerInitCode::Uninit as _),
					msg_sink: MsgSink::mk_empty(),
					task_set: TaskSet::mk_empty(),
					free_pages: PageBank::mk_empty()
				}) };
		fence(Ordering::SeqCst);
		let mut thread = MaybeUninit::<libc::pthread_t>::uninit();
		let mut attrs = MaybeUninit::<libc::pthread_attr_t>::zeroed();
		unsafe {
			let _ = libc::pthread_attr_init(attrs.as_mut_ptr());
			let ss = 1 * 1024 * 1024;
			libc::pthread_attr_setstacksize(attrs.as_mut_ptr(), ss);
			let rc = libc::pthread_create(
				thread.as_mut_ptr(),
				attrs.as_ptr(),
				worker_start_fun,
				worker_ptr.cast());
			let _ = libc::pthread_attr_destroy(attrs.as_mut_ptr());
			if rc != 0 {
				return Err(())
			}
		}
		let thread = unsafe { thread.assume_init() };
		unsafe{(&mut*ptr).thread = thread};
		
		return Ok(())
	}
	fn try_adopt_task(
		&self,
		task_ptr:*mut TaskHeader
	) -> bool {
		self.task_set.try_adopt_one(task_ptr, self)
	}
	fn wait_retired(&self) {
		loop {
			self.msg_sink.ping();
			if self.msg_sink.is_closed() { break }
			unsafe { libc::sched_yield() };
		}
	}
	fn wait_init_done(&self) -> bool {
		loop {
			let sc = self.init_code.load(Ordering::Relaxed);
			let sc = unsafe { transmute::<_, WorkerInitCode>(sc) };
			match sc {
				WorkerInitCode::Uninit => continue,
				WorkerInitCode::Ok => return true,
				WorkerInitCode::CantBindToCore => return false,
			}
		}
	}
	fn get_root_allocator_ref(&self) -> &RootAllocator {
		unsafe { &(&*self.shared_data).root_allocator }
	}
	fn try_find_spare_page(
		&self
	) -> Option<*mut TaskPage> {
		// lets check if we've recieved memory from some other worker
		if let Some(mem) = self.msg_sink.try_recieve_mem() {
			self.free_pages.put(mem);
		}
		// then we check our free pages
		let val = self.free_pages.try_get()
			.map(|(ptr, detach)| { detach(); ptr.cast() });
		if val.is_some() { return val }
		
		// and lastly, the root allocator
		let val = try_get_block(self.get_root_allocator_ref());
		if val.is_some() { return val.map(|v| v.cast()) }
		
		return None
	}
	fn broadcast_need_memory(&self) {
		let workers = unsafe { (&*self.shared_data).workers_slice() };
		'this:for other_worker in workers {
			if (self as *const Worker).addr() == (&raw const *other_worker).addr() { 
				// dont send this msg to self
				continue 'this 
			}
			let worker_ptr = (self as *const Worker).cast_mut();
			let msg = MsgItem::mk_from(worker_ptr, MsgType::NeedMem);
			let _ = other_worker.msg_sink.try_send(msg);
		}
	}
}

impl PageSource for Worker {
	fn try_get_page(&self) -> Option<*mut ()> {
		self.try_find_spare_page().map(|i|i.cast())
	}
}

extern "C" fn worker_start_fun(data:*mut libc::c_void) -> *mut libc::c_void {
	let ptr = data.cast::<Worker>();
	let worker_ref = unsafe { &mut*ptr };
	let mut sc = WorkerInitCode::Ok;
	match bind_to_core(worker_ref.core_ix) {
		Ok(_) => (),
		Err(_) => {
			sc = WorkerInitCode::CantBindToCore;
		},
	};
	worker_ref.init_code.store(sc as _, Ordering::Relaxed);
	if !matches!(sc, WorkerInitCode::Ok) {
		return null_mut()
	}
	worker_routine(worker_ref);
	// release resources here if got any
	return null_mut()
}

#[repr(u32)]
#[derive(Debug, Clone, Copy)]
enum WorkerInitCode {
	Uninit,
	Ok,
	CantBindToCore
}

fn mk_core_index_iter() -> Result<(usize, impl Iterator<Item=usize>), RtCreationFailure> {
	let mut cpuset = MaybeUninit::<libc::cpu_set_t>::zeroed();
	unsafe {
		let pid = libc::getpid();
		let size = libc::CPU_SETSIZE;
		let rc = libc::sched_getaffinity(pid, size as _, cpuset.as_mut_ptr());
		if rc == -1 {
			let err = match libc::__errno_location().read() {
				libc::EPERM => RtCreationFailure::NoAffinityPermission,
				_ => RtCreationFailure::CouldntCreateThreads,
			};
			return Err(err)
		}
	};
	let cpuset = unsafe { cpuset.assume_init() };
	let core_count = unsafe { libc::CPU_COUNT(&cpuset) } as usize;
	fn inner(cpuset:libc::cpu_set_t, limit: usize) -> impl Iterator<Item=usize> {
		core::iter::from_coroutine(#[coroutine] move || {
			let mut ix = 0;
			loop {
				if ix == limit { return }
				let is_set = unsafe { libc::CPU_ISSET(ix, &cpuset) };
				if is_set { yield ix }
				ix += 1;
			}
		})
	}
	let limit = libc::CPU_SETSIZE as usize;
	let iter = inner(cpuset, limit);
	return Result::Ok((core_count, iter))
}
fn bind_to_core(index:usize) -> Result<(), ()> {
	let mut cpuset = MaybeUninit::<libc::cpu_set_t>::zeroed();
	unsafe {
		let size = libc::CPU_SETSIZE;
		libc::CPU_SET(index, cpuset.assume_init_mut());
		let rc = libc::sched_setaffinity(0, size as _, cpuset.as_ptr());
		if rc == -1 {
			return Err(())
		}
		return Ok(())
	}
}

#[repr(u8)]
#[derive(Clone, Copy, Debug)]
enum MsgType {
	TaskFromThread,
	PageWithTasks,
	NeedMem
}

#[derive(Clone, Copy)]
struct MsgItem(usize);
impl MsgItem {
	fn mk_from<T>(ptr: *mut T, item_type:MsgType) -> Self {
		const {
			let has_free_low_bits = align_of::<T>() >= 8;
			static_assert!(has_free_low_bits, "Ptr to value is not properly aligned");
		}
		let addr = ptr as usize;
		let addr = addr | item_type as usize;
		return Self(addr);
	}
	fn unpack(self) -> (*mut (), MsgType) {
		let dt = self.0;
		let ptr = (dt & !0b111) as *mut ();
		let ty = unsafe { transmute::<_, MsgType>((dt as u8) & 0b111) };
		return (ptr, ty)
	}
}
impl Debug for MsgItem {
	fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
		let (ptr, ty) = self.unpack();
		f.debug_struct("MsgItem")
			.field("ptr", &ptr)
			.field("type", &ty)
			.finish()
	}
}
#[repr(align(64))]
struct MsgSink {
	msgs: AtomicUsize,
	mem_sink: AtomicUsize,
}
impl MsgSink {
	const NOTHING: usize = 0;
	const TERMINATED: usize = usize::MAX;
	const MEM_NEEDED: usize = usize::MAX;
	const MEM_NOT_NEEDED: usize = usize::MAX-1;
	fn mk_empty() -> Self {
		Self {
			msgs: AtomicUsize::new(Self::NOTHING),
			mem_sink: AtomicUsize::new(Self::MEM_NOT_NEEDED),
		}
	}
	#[must_use]
	fn try_send(&self, item:MsgItem) -> bool {
		let outcome = self.msgs.compare_exchange(
			Self::NOTHING,
			item.0,
			Ordering::Release,
			Ordering::Relaxed);
		let ok = outcome.is_ok();
		if ok {
			self.ping();
		}
		return ok;
	}
	fn peek(&self) -> Option<MsgItem> {
		let smth = self.msgs.load(Ordering::Acquire);
		if smth == Self::NOTHING { return None }
		let val = unsafe { transmute::<_, MsgItem>(smth) };
		return Some(val)
	}
	fn drop(&self) {
		self.msgs.store(Self::NOTHING, Ordering::Release);
	}
	fn await_msg(&self) {
		futex_wait((&raw const self.msgs).cast(), Self::NOTHING as u32);
	}
	#[must_use]
	fn try_close(&self) -> bool {
		let outcome = self.msgs.compare_exchange(
			Self::NOTHING, Self::TERMINATED, Ordering::Relaxed, Ordering::Relaxed);
		outcome.is_ok()
	}
	#[must_use]
	fn is_closed(&self) -> bool {
		self.msgs.load(Ordering::Relaxed) == Self::TERMINATED
	}
	fn ping(&self) {
		let ptr = &raw const self.msgs;
		futex_wake(ptr.cast());
	}
	fn try_recieve_mem(&self) -> Option<*mut FreePage> {
		let smth = self.mem_sink.load(Ordering::Acquire);
		let not_mem = smth == Self::MEM_NOT_NEEDED || smth == Self::MEM_NEEDED;
		if not_mem { return None }
		self.mem_sink.store(Self::MEM_NOT_NEEDED, Ordering::Relaxed);
		return Some(smth as _)
	}
	#[must_use]
	fn try_send_mem(&self, page_ptr:*mut FreePage) -> bool {
		self.mem_sink.compare_exchange(Self::MEM_NEEDED, page_ptr as _, Ordering::Release, Ordering::Relaxed).is_ok()
	}
	fn needs_mem(&self) -> bool {
		self.mem_sink.load(Ordering::Relaxed) == Self::MEM_NEEDED
	}
	fn mark_needs_mem(&self) {
		let _ = self.mem_sink.compare_exchange(
			Self::MEM_NOT_NEEDED, 
			Self::MEM_NEEDED, 
			Ordering::AcqRel,
			Ordering::Relaxed);
	}
}

fn futex_wait(addr:*const (), expected: u32) {
	unsafe {
		libc::syscall(
			libc::SYS_futex,
			addr,
			libc::FUTEX_PRIVATE_FLAG | libc::FUTEX_WAIT,
			expected,
			0,
			0,
			0
		);
	}
}
fn futex_wake(addr:*const ()) {
	unsafe {
		libc::syscall(
			libc::SYS_futex,
			addr,
			libc::FUTEX_PRIVATE_FLAG | libc::FUTEX_WAKE,
			1,
			0,
			0,
			0
		);
	}
}

#[repr(align(64))]
struct Cell(#[allow(dead_code)] [u8;64]);
static_assert!(@ size_of::<Cell>() == 64);

#[repr(C)]
#[repr(align(4096))]
struct TaskPage {
	metadata: TaskPageMetadata,
	cells: MaybeUninit<[
		Cell; 
		(4096/size_of::<Cell>())-
		(size_of::<TaskPageMetadata>()+(size_of::<TaskPageMetadata>()-1))/size_of::<Cell>()
	]>
}
static_assert!(@ size_of::<TaskPage>() == 4096);

#[repr(C)]
#[repr(align(64))]
struct TaskPageMetadata {
	occupation_map: u64,
	header_index_map: u64,
	next_block: *mut TaskPage,
}
static_assert!(@ size_of::<TaskPageMetadata>() == 64);
impl TaskPageMetadata {
	fn new() -> Self {
		TaskPageMetadata { 
			occupation_map: 1,
			header_index_map: 0,
			next_block: null_mut(),
		}
	}
}

struct TaskSet(UnsafeCell<TaskSetInner>);
struct TaskSetInner {
	first_block: *mut TaskPage,
	last_block: *mut TaskPage,
	weight: AtomicU32,
	marker_point: *mut TaskPage,
	last_timestamp: Option<Instant>,
}
impl TaskSet {
	fn mk_empty() -> Self {
		TaskSet(UnsafeCell::new(TaskSetInner {
			first_block: null_mut(),
			last_block: null_mut(),
			weight: AtomicU32::new(0),
			marker_point: null_mut(),
			last_timestamp: None,
		}))
	}
	fn inner(&self) -> &mut TaskSetInner {
		unsafe { &mut*self.0.get() }
	}
	fn setup_new_page(page_ptr:*mut TaskPage) {
		let mtd = unsafe{&mut(&mut*page_ptr).metadata};
		*mtd = TaskPageMetadata::new();
	}
	fn try_adopt_one(
		&self,
		task_ptr:*mut TaskHeader,
		block_source: &dyn PageSource
	) -> bool {
		let ok = self.try_adopt_one_fast(task_ptr, block_source);
		if ok { return true }
		self.try_adopt_one_slow(task_ptr)
	}
	/// this attepts to traverse entire block chain 
	/// to find space for the task
	#[cold]
	fn try_adopt_one_slow(
		&self,
		task_ptr:*mut TaskHeader
	) -> bool {
		let inner = self.inner();
		let mut current_page = inner.first_block;
		loop {
			let got_adopted = Self::try_put_in_page(current_page, task_ptr);
			if got_adopted { return true }
			let mtd = &unsafe{&*current_page}.metadata;
			let next = mtd.next_block;
			if next.is_null() { return false }
			current_page  = next;
		}
	}
	fn try_put_in_page(
		page_ptr:*mut TaskPage,
		task_ptr:*mut TaskHeader
	) -> bool {
		let current_block = unsafe{&mut*page_ptr};
		let header = &mut current_block.metadata;
		let unoccupied_ixs = !header.occupation_map;
		let spans = find_one_spans(unoccupied_ixs);
		let task_header = unsafe{&*task_ptr};
		let task_size = task_header.task_size;
		let best = find_best_fit(spans, task_size as u32);
		match best {
			Some(best) => {
				// we have just found a spot on this page
				// so adoption is successfull
				let span = best.end - best.start;
				let mask = (1 << span) - 1;
				let filler = mask << best.start;
				header.occupation_map |= filler;
				let presense_marker = 1 << best.start;
				header.header_index_map |= presense_marker;
				let dst_ptr = 
					page_ptr.map_addr(|addr| addr + (size_of::<Cell>() * (best.start as usize)))
						.cast::<u8>();
				let src_ptr = task_ptr.cast::<u8>();
				unsafe { copy_nonoverlapping(src_ptr, dst_ptr, task_size as usize) };
				return true
			},
			None => {
				return false
			},
		}
	}
	fn guard_uninit(&self, block_source: &dyn PageSource) -> bool {
		let inner = self.inner();
		if !inner.first_block.is_null() { return true };
		let Some(ptr) = block_source.try_get_page() else { return false };
		let ptr = ptr.cast();
		Self::setup_new_page(ptr);
		inner.first_block = ptr;
		inner.last_block = ptr;
		inner.marker_point = ptr;
		return true
	}
	/// this attempts to put the task at the end of the last block
	/// and returns false if it has failed to do so
	fn try_adopt_one_fast(
		&self,
		task_ptr:*mut TaskHeader,
		block_source: &dyn PageSource
	) -> bool {
		let ok = self.guard_uninit(block_source);
		if !ok { return false }
		let inner = self.inner();
		let mut current_block_ptr = inner.last_block;
		loop {
			let got_adopted = Self::try_put_in_page(current_block_ptr, task_ptr);
			if got_adopted { return true }
			// current page has not enough space.
			// there may be not enough space just for this task,
			// but plenty otherwise
			let fresh_page = match block_source.try_get_page() {
				Some(page) => page.cast::<TaskPage>(),
				None => return false, // adoption has failed cus no mem
			};
			// we got free page, put the task there
			Self::setup_new_page(fresh_page);
			unsafe{
				(&mut*inner.last_block).metadata.next_block = fresh_page;
			};
			inner.last_block = fresh_page;
			current_block_ptr = fresh_page;
			continue;
		}
	}
	fn reclaim_memory_slot(task:TaskRef) {
		let TaskRef(task_ptr) = task;
		let page_mtd_ptr = task_ptr.map_addr(|addr| addr & !((1<<12)-1)).cast::<TaskPageMetadata>();
		let index = ((task_ptr as usize) - (page_mtd_ptr as usize)) / 64;
		let page_mtd_ref = unsafe { &mut*page_mtd_ptr };
		let task_mtd_ref = unsafe{ &*task_ptr.cast::<TaskHeader>() };
		let block_span = (task_mtd_ref.task_size + 63) / 64;
		let occupation_release_mask = ((1u64 << block_span)-1)<<index;
		page_mtd_ref.occupation_map ^= occupation_release_mask;
		// debug_assert!(page_mtd_ref.occupation_map != 0);
		page_mtd_ref.header_index_map ^= 1 << index;
	}
	fn append_page(&self, page_ptr:*mut TaskPage) {
		let inner = self.inner();
		unsafe{
			(&mut*page_ptr).metadata.next_block = null_mut();
			if inner.last_block.is_null() {
				inner.first_block = page_ptr;
				inner.last_block = page_ptr;
				inner.marker_point = page_ptr;
			} else {
				debug_assert!(page_ptr != inner.last_block);
				let inner_last_mtd = &mut(&mut*inner.last_block).metadata;
				inner_last_mtd.next_block = page_ptr;
				inner.last_block = page_ptr;
				let task_count = (&mut*page_ptr).metadata.header_index_map.count_ones();
				debug_assert!(task_count != 0);
			}
		};
	}
	fn peek_first(&self) -> Option<*mut TaskPage> {
		let inner = self.inner();
		let first_block = inner.first_block;
		if first_block.is_null() {
			return None
		}
		return Some(first_block.cast())
	}
	fn rotate_chain_by_one(&self) -> (Option<*mut TaskPage>, bool) {
		let inner = self.inner();
		let first_block = inner.first_block;
		if first_block.is_null() {
			return (None, false)
		}
		let just_one_block = first_block == inner.last_block;
		let fb_mtd = unsafe{ &mut(&mut*first_block).metadata };
		let empty = fb_mtd.header_index_map.count_ones() == 0;
		
		if just_one_block {
			if empty {
				// The only block is empty; remove it completely
				inner.first_block = null_mut();
				inner.last_block = null_mut();
				inner.marker_point = null_mut();
				return (Some(first_block), true);
			} else {
				// Only block is not empty; do nothing
				return (None, false);
			}
		}
		
		// here we assume that we have a chain of blocks of length at least two
		
		let block_after_first = fb_mtd.next_block;
		fb_mtd.next_block = null_mut();
		inner.first_block = block_after_first;
		if empty {
			// if empty we dont rewire the block to the end.
			// we return it as free page
		} else {
			// when block has tasks we put it at the end of the chain
			unsafe { (&mut*inner.last_block).metadata.next_block = first_block };
			inner.last_block = first_block;
		}
		
		let first_is_marker = first_block == inner.marker_point;
		if first_is_marker {
			let now = Instant::now();
			match inner.last_timestamp.take() {
				Some(last) => {
					let delta = now.duration_since(last).as_nanos();
					let weight = delta.ilog2();
					inner.weight.store(weight, Ordering::Relaxed);
				},
				None => {},
			};
			inner.last_timestamp = Some(now);
			if empty {
				// we are about to remove the block that we consider as cycle marker.
				// we need another one to serve this role
				inner.marker_point = block_after_first;
			}
		}
		let went_full_circle = first_is_marker;
		if empty {
			// empty pages are rare and valuable if we encounter one
			// put it in empty page store.
			return (Some(first_block), went_full_circle)
		} else {
			return (None, went_full_circle)
		}
	}
	fn weight(&self) -> u32 {
		let inner = self.inner();
		return inner.weight.load(Ordering::Relaxed)
	}
	fn try_detach_page(&self) -> Option<*mut TaskPage> {
		let inner = self.inner();
		let first_block = inner.first_block;
		if first_block.is_null() {
			return None
		}
		let just_one_block = inner.first_block == inner.last_block;
		if just_one_block {
			// we dont detach lone block
			return None;
		}
		let fb_mtd = unsafe{ &mut(&mut*first_block).metadata };
		let block_after_first = fb_mtd.next_block;
		inner.first_block = block_after_first;
		fb_mtd.next_block = null_mut();
		
		let detaching_marker = first_block == inner.marker_point;
		if detaching_marker {
			inner.marker_point = block_after_first;
		}
		return Some(first_block)
	}
}

fn traverse_task_page(page_ptr:*mut TaskPage) -> impl Iterator<Item=TaskRef> {
	core::iter::from_coroutine(#[coroutine] move || {
		let current_block = page_ptr;
		loop {
			let current_metadata = unsafe{&(&*current_block).metadata};
			let mut hix_map = current_metadata.header_index_map;
			loop {
				let entire_page_empty = hix_map == 0;
				if entire_page_empty {
					return
				}
				let index = hix_map.trailing_zeros() as u64;
				let ptr = current_block.map_addr(|addr| addr + (size_of::<Cell>() * index as usize)).cast();
				yield TaskRef(ptr);
				hix_map ^= 1u64 << index;
			}
		}
	})
}

fn find_best_fit(
	mut spans:impl Iterator<Item = Span>,
	size: u32
) -> Option<Span> {
	let required_span = (size + 63) / 64;
	let mut best = None;
	loop {
		match (best, spans.next()) {
			(_, None) => break,
			(None, Some(span)) => {
				let fits = (span.end+1 - span.start) >= required_span;
				if fits { best = Some(span) }
			}
			(Some(current), Some(new)) => {
				let fits = (new.end+1 - new.start) >= required_span;
				let better = (new.end - new.start) < (current.end - current.start);
				if fits && better { best = Some(new) }
			}
		}
	}
	best = best.map(|i|Span{ start: i.start, end: i.start+required_span });
	return best
}

#[derive(Debug, Clone, Copy)]
struct Span {
	pub start: u32,
	pub end: u32,
}

fn lowest_set_bit_as_mask(x:u64) -> u64 {
	x & (!x + 1)
}

/// Find all runs of consecutive 1s in a u64
fn find_one_spans(x: u64) -> impl Iterator<Item=Span> {
	core::iter::from_coroutine(#[coroutine] move || {
		if x == 0 { return }
		// all 0->1 transitions
		let mut zero_to_ones = x & !(x << 1);
		// all 1->0 transitions
		let mut one_to_zeroes = x & !(x >> 1);
		loop {
			if zero_to_ones == 0 { return }
			let s_idx = zero_to_ones.trailing_zeros();
			let e_idx = one_to_zeroes.trailing_zeros();
			zero_to_ones ^= lowest_set_bit_as_mask(zero_to_ones);
			one_to_zeroes ^= lowest_set_bit_as_mask(one_to_zeroes);
			yield Span { start: s_idx, end: e_idx }
		}
	})
}

#[derive(Clone, Copy)]
#[repr(u8)]
enum ThreadResumeType {
	None,
	OnAccept,
	OnCompletion
}
#[repr(C)]
#[derive(Clone, Copy)]
struct TaskHeader {
	poll_fun: OpaquePollFun,
	resume_token_ptr: *const AtomicU32,
	task_size: u16,
	offset_to_frame: u16,
	resume_type: ThreadResumeType,
}
struct TaskRef(*mut TaskHeader);
impl TaskRef {
	fn get_header_ref(&self) -> &mut TaskHeader {
		unsafe{&mut*self.0.cast::<TaskHeader>()}
	}
	fn get_frame_ptr(&self) -> *mut () {
		let header = self.get_header_ref();
		let ptr = self.0.cast::<()>().map_addr(|addr| addr + header.offset_to_frame as usize);
		return ptr
	}
}

fn worker_routine(
	worker_ptr: *mut Worker
) {
	let mut fut_ctx = ContextBuilder::from_waker(&Waker::noop()).ext(unsafe{&mut*worker_ptr}).build();
	let worker = unsafe{Pin::new_unchecked(&mut*worker_ptr)};
	'main:loop {
		handle_any_messages(unsafe { &*worker_ptr });
		let task_page = match worker.task_set.peek_first() {
			Some(ptr) => ptr,
			None => {
				// our task set is empty!
				cold_path();
				let terminate = resolve_case_of_no_work(unsafe { &*worker_ptr });
				if terminate { return }
				else { continue 'main }
			},
		};
		// we gotta handle our work
		poll_task_page(task_page, &mut fut_ctx);
		let (maybe_block, has_completed_one_cycle) = worker.task_set.rotate_chain_by_one();
		if let Some(free_block) = maybe_block {
			worker.free_pages.put(free_block.cast());
		}
		// then lets try sharing work
		if has_completed_one_cycle {
			try_share_work(worker_ptr);
		}
		continue 'main;
	}
}

fn resolve_case_of_no_work(
	worker: &Worker
) -> bool {
	let shared = unsafe { &*worker.shared_data };
	let no_external_refs = shared.ref_count.load(Ordering::Relaxed) == 0;
	if no_external_refs {
		// there are no external users of the runtime
		let closed = worker.msg_sink.try_close();
		if closed {
			// and we have no pending messages.
			// this concludes the routine
			return true
		} else {
			// we still should finish remaining work that is internal to the runtime
			return false
		}
	} else {
		// there are users still!
		// but we dont have work to do.
		// lets hibernate!
		worker.msg_sink.await_msg();
		return false;
	}
}

fn handle_any_messages(
	 worker: &Worker
) {
	let Some(msg) = worker.msg_sink.peek() else { return };
	let (ptr, ty) = msg.unpack();
	match ty {
		MsgType::TaskFromThread => {
			// external thread (not a worker!) sent us a task!
			let got_adopted = worker.try_adopt_task(ptr.cast());
			if got_adopted {
				let mtd = unsafe{&*ptr.cast::<TaskHeader>()};
				if matches!(mtd.resume_type, ThreadResumeType::OnAccept) {
					unsafe { (&*mtd.resume_token_ptr).store(u32::MAX, Ordering::Release) };
				}
				worker.msg_sink.drop();
			} else {
				// if it gotnt adopted then we ran out of mem
				worker.msg_sink.mark_needs_mem();
				worker.broadcast_need_memory();
			}
		},
		MsgType::PageWithTasks => {
			// some busy worker sent us tasks to do!
			worker.task_set.append_page(ptr.cast());
			worker.msg_sink.drop();
		},
		MsgType::NeedMem => {
			// some worker asks for memory
			if let Some((page, detach)) = worker.free_pages.try_get() {
				let dst = unsafe{&mut*ptr.cast::<Worker>()};
				let ok = dst.msg_sink.try_send_mem(page);
				if ok { detach() }
			}
			worker.msg_sink.drop();
		}
	}
}

fn try_share_work(
	worker_ptr: *mut Worker,
) {
	let worker = unsafe{Pin::new_unchecked(&mut*worker_ptr)};
	let task_set = &worker.task_set;
	let this_weight = worker.task_set.weight();
	let shared = unsafe {&*worker.shared_data};
	let workers = shared.workers_slice();
	let mut orphan_page = None;
	for another_worker in workers {
		let target_self = (&raw const *another_worker).addr() == worker_ptr.addr();
		if target_self {
			// we mustnt offload to self
			continue
		}
		let other_is_busier = this_weight < another_worker.task_set.weight();
		if other_is_busier { continue }
		
		// now we can try to transfer one task page to a less busy worker
		let page = match orphan_page.take() {
			Some(prior) => prior,
			None => {
				// lets try to detach page from our taskset
				match task_set.try_detach_page() {
					Some(page) => page,
					None => {
						// we have no more pages to share
						return
					}
				}
			},
		};
		
		let msg = MsgItem::mk_from(page, MsgType::PageWithTasks);
		let ok = another_worker.msg_sink.try_send(msg);
		if !ok {
			// havent send the page keep it!
			orphan_page = Some(page);
		}
	}
	if let Some(orphan) = orphan_page {
		// we failed to give the page to a worker
		task_set.append_page(orphan);
	}
}

fn poll_task_page(
	task_page: *mut TaskPage,
	fut_ctx: &mut Context
) {
	let mut task_iter = traverse_task_page(task_page);
	'page_traverse:loop {
		let task = match task_iter.next() {
			Some(task) => task,
			None => return,
		};
		let header = task.get_header_ref();
		let frame_ptr = task.get_frame_ptr();
		let outcome = (header.poll_fun)(frame_ptr, fut_ctx);
		match outcome {
			Poll::Ready(()) => {
				if matches!(header.resume_type, ThreadResumeType::OnCompletion) {
					let resume = header.resume_token_ptr;
					unsafe { (&*resume).store(u32::MAX, Ordering::Release); }
					futex_wake(resume.cast());
				}
				TaskSet::reclaim_memory_slot(task);
				continue 'page_traverse;
			},
			Poll::Pending => {
				continue 'page_traverse;
			},
		}
	}
}

struct PollCoro<F>(F);
impl <F, T> Future for PollCoro<F> where F:Coroutine<(), Return=T, Yield=()> {
	type Output = T;
	fn poll(self: Pin<&mut Self>, _utter_crap: &mut Context<'_>) -> Poll<Self::Output> {
		let ptr = unsafe { self.map_unchecked_mut(|i| &mut i.0) };
		match ptr.resume(()) {
			CoroutineState::Yielded(()) => Poll::Pending,
			CoroutineState::Complete(val) => Poll::Ready(val),
		}
	}
}

pub fn poll_coro<F, R>(coro:F) -> impl Future<Output=R> where F:Coroutine<(), Yield=(), Return=R> {
	PollCoro(coro)
}

pub fn launch_detached<F>(
	task: F
) -> impl Future<Output=()> where F:Future<Output=()> + 'static {
	const { check_layout_for_frame::<F>() };
	let fu = InlineTask(
		TaskHeader { 
			poll_fun: mk_poll_fun::<F>(),
			resume_token_ptr: null_mut(),
			task_size: size_of::<InlineTask<F>>() as _,
			offset_to_frame: offset_of!(InlineTask<F>, 1) as _,
			resume_type: ThreadResumeType::None
		},
		task
	);
	let mut fu = MaybeUninit::new(fu);
	core::future::poll_fn(move |ctx| {
		let Some(ctx) = ctx.ext().downcast_mut::<Worker>() else {
			panic!("launch_detached invoked in unexpected environment")
		};
		let task_ptr = fu.as_mut_ptr().cast::<TaskHeader>();
		let ok = ctx.try_adopt_task(task_ptr);
		if !ok {
			// this can only fail if we have no memory
			ctx.msg_sink.mark_needs_mem();
			ctx.broadcast_need_memory();
			return Poll::Pending
		}
		return Poll::Ready(())
	})
}

pub fn check_memory_pressure() -> impl Future<Output=bool> {
	core::future::poll_fn(|ctx| {
		let Some(ctx) = ctx.ext().downcast_mut::<Worker>() else {
			panic!("procedure invoked in unexpected environment")
		};
		let pressured = ctx.msg_sink.needs_mem();
		return Poll::Ready(pressured)
	})
}

/// lets worker running this task to switch to another one
pub fn yield_now() -> impl Future<Output=()> {
	let mut first = true;
	core::future::poll_fn(move |_| {
		if first {
			first = false;
			return Poll::Pending
		} else {
			return Poll::Ready(())
		}
	})
}

pub enum AsyncBoxMaterialisationResult<T> {
	Value(T),
	Retry(AsyncBox<T>)
}
struct AsyncBoxInner<T>(MaybeUninit<T>, AtomicU32);
impl <T> AsyncBoxInner<T> {
	fn alloc_uninit() -> *mut Self {
		let mem_ptr = unsafe { std::alloc::alloc(Layout::new::<AsyncBoxInner<T>>()) };
		let mem_ptr = mem_ptr.cast::<AsyncBoxInner<T>>();
		unsafe { mem_ptr.write(AsyncBoxInner(MaybeUninit::uninit(), AtomicU32::new(0))) };
		return mem_ptr
	}
}
pub struct AsyncBox<T>(*mut AsyncBoxInner<T>);
#[allow(non_upper_case_globals)]
const AsyncBox_UNINIT: u32 = 0;
#[allow(non_upper_case_globals)]
const AsyncBox_RECIEVER_DIED: u32 = 1;
#[allow(non_upper_case_globals)]
const AsyncBox_READY: u32 = 2;
impl <T> AsyncBox<T> {
	fn inner(&self) -> &mut AsyncBoxInner<T> {
		unsafe { &mut *self.0 }
	}
	fn result_ptr(&self) -> *mut T {
		self.0.cast::<T>()
	}
	pub fn try_materialise(self) -> AsyncBoxMaterialisationResult<T> {
		let inner = self.inner();
		let value_ready = inner.1.load(Ordering::Acquire) == AsyncBox_READY;
		if value_ready {
			let val = unsafe { self.result_ptr().read() };
			return AsyncBoxMaterialisationResult::Value(val)
		} else {
			return AsyncBoxMaterialisationResult::Retry(self)
		}
	}
	pub fn try_materialise_ref(&self) -> Option<&T> {
		let inner = self.inner();
		let value_ready = inner.1.load(Ordering::Acquire) == AsyncBox_READY;
		if value_ready {
			let val = unsafe { &*self.result_ptr() };
			return Some(val)
		} else {
			return None
		}
	}
	pub fn try_materialise_mut(&self) -> Option<&mut T> {
		let inner = self.inner();
		let value_ready = inner.1.load(Ordering::Acquire) == AsyncBox_READY;
		if value_ready {
			let val = unsafe { &mut *self.result_ptr() };
			return Some(val)
		} else {
			return None
		}
	}
	pub async fn await_materialisation(self) -> T {
		let mut val = self;
		loop {
			match val.try_materialise() {
				AsyncBoxMaterialisationResult::Value(val) => return val,
				AsyncBoxMaterialisationResult::Retry(async_box) => {
					val = async_box;
					yield_now().await;
				},
			}
		}
	}
}
impl <T> Drop for AsyncBox<T> {
	fn drop(&mut self) {
		let inner = self.inner();
		let outcome = inner.1.compare_exchange(AsyncBox_UNINIT, AsyncBox_RECIEVER_DIED, Ordering::Relaxed, Ordering::Acquire);
		if let Err(real) = outcome {
			debug_assert!(real == AsyncBox_READY);
			// the value was already delivered we need to drop it
			unsafe { inner.0.assume_init_drop() };
		}
		unsafe { std::alloc::dealloc(self.0.cast(), Layout::new::<AsyncBoxInner<T>>()) };
	}
}

/// Produces a box that will eventually be filled with the result of the task
pub fn launch_deferred<F, R>(task: F) -> impl Future<Output=AsyncBox<R>> where F:Future<Output=R> + 'static, R:'static {
	async move {
		let bx = AsyncBoxInner::<R>::alloc_uninit();
		let task = async move {
			let result = task.await;
			let mut result = MaybeUninit::new(result);
			let inner = unsafe { &mut *bx };
			unsafe { inner.0.write(result.assume_init_read()) };
			let outcome = inner.1.compare_exchange(AsyncBox_UNINIT, AsyncBox_READY, Ordering::Release, Ordering::Relaxed);
			if let Err(real) = outcome { // reciever died
				debug_assert!(real == AsyncBox_RECIEVER_DIED);
				unsafe { result.assume_init_drop() };
			}
		};
		launch_detached(task).await;
		return AsyncBox(bx)
	}
}

#[test]
fn basic() {
	static SH_VAL: AtomicU32 = AtomicU32::new(0);
	const MAX: u32 = 1024*1024*8;
	let conf = RtConfig::mk_for_machine_with_abundant_resources();
	// let conf = RtConfig {
	// 	thread_limit: ThreadLimit::Unbounded,
	// 	memory_consumption_mode: MemoryConsumptionMode::Limited(MemoryConsumptionLimit::MiB(1))
	// };
	let rt = mk_configured_runtime(conf).unwrap();
	async fn _test() {
		for _ in 0 .. MAX {
			launch_detached(async {
				let _v = SH_VAL.fetch_add(1, Ordering::Relaxed);
				// println!("{}", _v);
			}).await;
		}
	}
	rt.run_to_completion(_test());
	drop(rt);
	let val = loop {
		let val = SH_VAL.load(Ordering::Relaxed);
		if val == MAX { break val }
	};
	assert!(val == MAX);
	println!("{}", val);
}

#[test]
fn test_async_box() {
	// let conf = RtConfig::mk_for_machine_with_abundant_resources();
	let conf = RtConfig {
		thread_limit: ThreadLimit::Unbounded,
		memory_consumption_mode: MemoryConsumptionMode::Limited(MemoryConsumptionLimit::MiB(1))
	};
	let rt = mk_configured_runtime(conf).unwrap();
	async fn _test() {
		let mut items = Vec::new();
		let limit = 1024usize * 1024;
		for i in 0 .. limit {
			let bx = launch_deferred(async move {
				return i;
			}).await;
			items.push(bx);
		}
		let mut items2 = Vec::new();
		for i in items {
			let val = i.await_materialisation().await;
			items2.push(val);
		}
		items2.sort();
		for i in 0 .. limit {
			let item = items2[i];
			assert!(item == i);
		}
	}
	rt.run_to_completion(_test());
	drop(rt);
}
