use core::fmt;
use core::ops::{BitOr, BitOrAssign};
use core::ptr::{null, null_mut};
use core::sync::atomic::{AtomicU32, Ordering};
use std::os::fd::RawFd;

const IORING_OFF_SQ_RING: u64 = 0;
const IORING_OFF_CQ_RING: u64 = 0x8000000;
const IORING_OFF_SQES: u64 = 0x10000000;

const IORING_FEAT_SINGLE_MMAP: u32 = 1 << 0;

const IORING_ENTER_GETEVENTS: u32 = 1 << 0;
const IORING_ENTER_SQ_WAKEUP: u32 = 1 << 1;

pub const IORING_SETUP_IOPOLL: u32 = 1 << 0;
pub const IORING_SETUP_SQPOLL: u32 = 1 << 1;
pub const IORING_SETUP_SQ_AFF: u32 = 1 << 2;
pub const IORING_SETUP_CQSIZE: u32 = 1 << 3;
pub const IORING_SETUP_CLAMP: u32 = 1 << 4;
pub const IORING_SETUP_ATTACH_WQ: u32 = 1 << 5;
pub const IORING_SETUP_R_DISABLED: u32 = 1 << 6;
pub const IORING_SETUP_SUBMIT_ALL: u32 = 1 << 7;
pub const IORING_SETUP_COOP_TASKRUN: u32 = 1 << 8;
pub const IORING_SETUP_TASKRUN_FLAG: u32 = 1 << 9;
pub const IORING_SETUP_SQE128: u32 = 1 << 10;
pub const IORING_SETUP_CQE32: u32 = 1 << 11;
pub const IORING_SETUP_SINGLE_ISSUER: u32 = 1 << 12;
pub const IORING_SETUP_DEFER_TASKRUN: u32 = 1 << 13;

const IORING_SQ_NEED_WAKEUP: u32 = 1 << 0;

pub const IORING_OP_NOP: u8 = 0;
pub const IORING_OP_READV: u8 = 1;
pub const IORING_OP_WRITEV: u8 = 2;
pub const IORING_OP_POLL_ADD: u8 = 6;
pub const IORING_OP_POLL_REMOVE: u8 = 7;
pub const IORING_OP_ACCEPT: u8 = 13;
pub const IORING_OP_ASYNC_CANCEL: u8 = 14;
pub const IORING_OP_READ: u8 = 22;
pub const IORING_OP_WRITE: u8 = 23;

#[repr(C)]
#[derive(Debug, Clone, Copy)]
pub struct IoUringSqe {
	pub opcode: u8,
	pub flags: u8,
	pub ioprio: u16,
	pub fd: i32,
	pub off: u64,
	pub addr: u64,
	pub len: u32,
	pub rw_flags: u32,
	pub user_data: u64,
	pub buf_index: u16,
	pub personality: u16,
	pub splice_fd_in: i32,
	pub pad2: [u64; 2],
}

#[repr(C)]
#[derive(Debug, Clone, Copy)]
pub struct IoUringCqe {
	pub user_data: u64,
	pub res: i32,
	pub flags: u32,
}

#[repr(C)]
#[derive(Debug, Clone, Copy)]
pub struct IoSqringOffsets {
	pub head: u32,
	pub tail: u32,
	pub ring_mask: u32,
	pub ring_entries: u32,
	pub flags: u32,
	pub dropped: u32,
	pub array: u32,
	pub resv1: u32,
	pub resv2: u64,
}

#[repr(C)]
#[derive(Debug, Clone, Copy)]
pub struct IoCqringOffsets {
	pub head: u32,
	pub tail: u32,
	pub ring_mask: u32,
	pub ring_entries: u32,
	pub overflow: u32,
	pub cqes: u32,
	pub flags: u32,
	pub resv1: u32,
	pub resv2: u64,
}

#[repr(C)]
#[derive(Debug, Clone, Copy)]
pub struct IoUringParams {
	pub sq_entries: u32,
	pub cq_entries: u32,
	pub flags: u32,
	pub sq_thread_cpu: u32,
	pub sq_thread_idle: u32,
	pub features: u32,
	pub wq_fd: u32,
	pub resv: [u32; 3],
	pub sq_off: IoSqringOffsets,
	pub cq_off: IoCqringOffsets,
}

#[repr(transparent)]
#[derive(Debug, Clone, Copy)]
pub struct Sqe(pub IoUringSqe);

impl Sqe {
	pub fn nop(user_data: u64) -> Self {
		let mut sqe = Self::zeroed();
		sqe.0.opcode = IORING_OP_NOP;
		sqe.0.user_data = user_data;
		sqe
	}

	/// Builds a read SQE.
	///
	/// The caller must keep the buffer alive and writable until a matching completion is consumed.
	pub unsafe fn read(fd: RawFd, buf: *mut u8, len: usize, offset: u64, user_data: u64) -> Self {
		assert!(len <= u32::MAX as usize);
		let mut sqe = Self::zeroed();
		sqe.0.opcode = IORING_OP_READ;
		sqe.0.fd = fd;
		sqe.0.off = offset;
		sqe.0.addr = buf as u64;
		sqe.0.len = len as u32;
		sqe.0.user_data = user_data;
		sqe
	}

	/// Builds a write SQE.
	///
	/// The caller must keep the buffer alive and immutable until a matching completion is consumed.
	pub unsafe fn write(fd: RawFd, buf: *const u8, len: usize, offset: u64, user_data: u64) -> Self {
		assert!(len <= u32::MAX as usize);
		let mut sqe = Self::zeroed();
		sqe.0.opcode = IORING_OP_WRITE;
		sqe.0.fd = fd;
		sqe.0.off = offset;
		sqe.0.addr = buf as u64;
		sqe.0.len = len as u32;
		sqe.0.user_data = user_data;
		sqe
	}

	/// Builds an accept SQE.
	pub unsafe fn accept(
		fd: RawFd,
		addr: *mut libc::sockaddr,
		addrlen: *mut libc::socklen_t,
		flags: libc::c_int,
		user_data: u64,
	) -> Self {
		let mut sqe = Self::zeroed();
		sqe.0.opcode = IORING_OP_ACCEPT;
		sqe.0.fd = fd;
		sqe.0.addr = addr as u64;
		sqe.0.off = addrlen as u64;
		sqe.0.rw_flags = flags as u32;
		sqe.0.user_data = user_data;
		sqe
	}

	/// Builds a `poll_add` SQE for readiness notifications.
	pub fn poll_add(fd: RawFd, events: PollEvents, user_data: u64) -> Self {
		let mut sqe = Self::zeroed();
		sqe.0.opcode = IORING_OP_POLL_ADD;
		sqe.0.fd = fd;
		sqe.0.rw_flags = events.0;
		sqe.0.user_data = user_data;
		sqe
	}

	pub fn poll_remove(target_user_data: u64, user_data: u64) -> Self {
		let mut sqe = Self::zeroed();
		sqe.0.opcode = IORING_OP_POLL_REMOVE;
		sqe.0.addr = target_user_data;
		sqe.0.user_data = user_data;
		sqe
	}

	pub fn cancel(target_user_data: u64, user_data: u64) -> Self {
		let mut sqe = Self::zeroed();
		sqe.0.opcode = IORING_OP_ASYNC_CANCEL;
		sqe.0.addr = target_user_data;
		sqe.0.user_data = user_data;
		sqe
	}

	pub fn raw(&self) -> &IoUringSqe {
		&self.0
	}

	fn zeroed() -> Self {
		unsafe { core::mem::zeroed() }
	}
}

#[repr(transparent)]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PollEvents(pub u32);

impl PollEvents {
	pub const READ: Self = Self(libc::POLLIN as u32);
	pub const WRITE: Self = Self(libc::POLLOUT as u32);
	pub const PRIORITY: Self = Self(libc::POLLPRI as u32);
	pub const ERROR: Self = Self(libc::POLLERR as u32);
	pub const HANGUP: Self = Self(libc::POLLHUP as u32);
	pub const READ_HANGUP: Self = Self(libc::POLLRDHUP as u32);

	pub const fn bits(self) -> u32 {
		self.0
	}
}

impl BitOr for PollEvents {
	type Output = Self;

	fn bitor(self, rhs: Self) -> Self::Output {
		Self(self.0 | rhs.0)
	}
}

impl BitOrAssign for PollEvents {
	fn bitor_assign(&mut self, rhs: Self) {
		self.0 |= rhs.0;
	}
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Completion {
	pub user_data: u64,
	pub result: i32,
	pub flags: u32,
}

impl Completion {
	pub fn is_ok(self) -> bool {
		self.result >= 0
	}

	pub fn errno(self) -> Option<i32> {
		(self.result < 0).then_some(-self.result)
	}

	pub fn result_u32(self) -> Result<u32, i32> {
		if self.result >= 0 {
			Ok(self.result as u32)
		} else {
			Err(-self.result)
		}
	}
}

impl From<IoUringCqe> for Completion {
	fn from(cqe: IoUringCqe) -> Self {
		Self {
			user_data: cqe.user_data,
			result: cqe.res,
			flags: cqe.flags,
		}
	}
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum UringError {
	Syscall { call: &'static str, errno: i32 },
	QueueFull,
}

impl fmt::Display for UringError {
	fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
		match *self {
			Self::Syscall { call, errno } => write!(f, "{call} failed with errno {errno}"),
			Self::QueueFull => f.write_str("io_uring submission queue is full"),
		}
	}
}

impl std::error::Error for UringError {}

pub struct Uring {
	fd: RawFd,
	sq_ring_ptr: *mut libc::c_void,
	sq_ring_size: usize,
	cq_ring_ptr: *mut libc::c_void,
	cq_ring_size: usize,
	sqes_ptr: *mut IoUringSqe,
	sqes_size: usize,

	sq_head_ptr: *const AtomicU32,
	sq_tail_ptr: *const AtomicU32,
	sq_ring_mask: u32,
	sq_ring_entries: u32,
	sq_array_ptr: *mut u32,
	sq_flags_ptr: *const AtomicU32,

	cq_head_ptr: *const AtomicU32,
	cq_tail_ptr: *const AtomicU32,
	cq_ring_mask: u32,
	cqes_ptr: *mut IoUringCqe,

	setup_flags: u32,
	features: u32,
}

unsafe impl Send for Uring {}

impl Uring {
	pub fn new(entries: u32) -> Result<Self, UringError> {
		Self::new_with_flags(entries, 0)
	}

	pub fn new_with_flags(entries: u32, setup_flags: u32) -> Result<Self, UringError> {
		let mut params: IoUringParams = unsafe { core::mem::zeroed() };
		params.flags = setup_flags;

		let fd = unsafe {
			libc::syscall(
				libc::SYS_io_uring_setup,
				entries as libc::c_uint,
				&mut params as *mut IoUringParams,
			)
		} as RawFd;

		if fd < 0 {
			return Err(syscall_error("io_uring_setup"));
		}

		match unsafe { Self::from_fd_and_params(fd, params) } {
			Ok(ring) => Ok(ring),
			Err(err) => {
				unsafe {
					libc::close(fd);
				}
				Err(err)
			}
		}
	}

	unsafe fn from_fd_and_params(fd: RawFd, params: IoUringParams) -> Result<Self, UringError> {
		let mut sq_ring_size =
			params.sq_off.array as usize + params.sq_entries as usize * size_of::<u32>();
		let cq_ring_size =
			params.cq_off.cqes as usize + params.cq_entries as usize * size_of::<IoUringCqe>();
		let sqes_size = params.sq_entries as usize * size_of::<IoUringSqe>();

		let has_single_mmap = (params.features & IORING_FEAT_SINGLE_MMAP) != 0;
		if has_single_mmap {
			sq_ring_size = sq_ring_size.max(cq_ring_size);
		}

		let sq_ring_ptr = unsafe {
			libc::mmap(
				null_mut(),
				sq_ring_size,
				libc::PROT_READ | libc::PROT_WRITE,
				libc::MAP_SHARED | libc::MAP_POPULATE,
				fd,
				IORING_OFF_SQ_RING as libc::off_t,
			)
		};
		if sq_ring_ptr == libc::MAP_FAILED {
			return Err(syscall_error("mmap(SQ ring)"));
		}

		let cq_ring_ptr = if has_single_mmap {
			sq_ring_ptr
		} else {
			let ptr = unsafe {
				libc::mmap(
					null_mut(),
					cq_ring_size,
					libc::PROT_READ | libc::PROT_WRITE,
					libc::MAP_SHARED | libc::MAP_POPULATE,
					fd,
					IORING_OFF_CQ_RING as libc::off_t,
				)
			};
			if ptr == libc::MAP_FAILED {
				let err = syscall_error("mmap(CQ ring)");
				unsafe {
					libc::munmap(sq_ring_ptr, sq_ring_size);
				}
				return Err(err);
			}
			ptr
		};

		let sqes_ptr = unsafe {
			libc::mmap(
				null_mut(),
				sqes_size,
				libc::PROT_READ | libc::PROT_WRITE,
				libc::MAP_SHARED | libc::MAP_POPULATE,
				fd,
				IORING_OFF_SQES as libc::off_t,
			)
		} as *mut IoUringSqe;
		if sqes_ptr == libc::MAP_FAILED as *mut IoUringSqe {
			let err = syscall_error("mmap(SQEs)");
			unsafe {
				if cq_ring_ptr != sq_ring_ptr {
					libc::munmap(cq_ring_ptr, cq_ring_size);
				}
				libc::munmap(sq_ring_ptr, sq_ring_size);
			}
			return Err(err);
		}

		let sq_head_ptr =
			unsafe { sq_ring_ptr.byte_add(params.sq_off.head as usize) as *const AtomicU32 };
		let sq_tail_ptr =
			unsafe { sq_ring_ptr.byte_add(params.sq_off.tail as usize) as *const AtomicU32 };
		let sq_ring_mask =
			unsafe { *(sq_ring_ptr.byte_add(params.sq_off.ring_mask as usize) as *const u32) };
		let sq_ring_entries =
			unsafe { *(sq_ring_ptr.byte_add(params.sq_off.ring_entries as usize) as *const u32) };
		let sq_array_ptr =
			unsafe { sq_ring_ptr.byte_add(params.sq_off.array as usize) as *mut u32 };
		let sq_flags_ptr =
			unsafe { sq_ring_ptr.byte_add(params.sq_off.flags as usize) as *const AtomicU32 };

		let cq_head_ptr =
			unsafe { cq_ring_ptr.byte_add(params.cq_off.head as usize) as *const AtomicU32 };
		let cq_tail_ptr =
			unsafe { cq_ring_ptr.byte_add(params.cq_off.tail as usize) as *const AtomicU32 };
		let cq_ring_mask =
			unsafe { *(cq_ring_ptr.byte_add(params.cq_off.ring_mask as usize) as *const u32) };
		let cqes_ptr =
			unsafe { cq_ring_ptr.byte_add(params.cq_off.cqes as usize) as *mut IoUringCqe };

		Ok(Self {
			fd,
			sq_ring_ptr,
			sq_ring_size,
			cq_ring_ptr,
			cq_ring_size,
			sqes_ptr,
			sqes_size,
			sq_head_ptr,
			sq_tail_ptr,
			sq_ring_mask,
			sq_ring_entries,
			sq_array_ptr,
			sq_flags_ptr,
			cq_head_ptr,
			cq_tail_ptr,
			cq_ring_mask,
			cqes_ptr,
			setup_flags: params.flags,
			features: params.features,
		})
	}

	pub fn fd(&self) -> RawFd {
		self.fd
	}

	pub fn setup_flags(&self) -> u32 {
		self.setup_flags
	}

	pub fn features(&self) -> u32 {
		self.features
	}

	pub fn submission_capacity(&self) -> u32 {
		self.sq_ring_entries
	}

	pub fn pending_submissions(&self) -> u32 {
		let head = unsafe { (*self.sq_head_ptr).load(Ordering::Acquire) };
		let tail = unsafe { (*self.sq_tail_ptr).load(Ordering::Relaxed) };
		tail.wrapping_sub(head)
	}

	pub fn try_enqueue_item(&mut self, sqe: Sqe) -> Result<(), UringError> {
		let tail = unsafe { (*self.sq_tail_ptr).load(Ordering::Relaxed) };
		let head = unsafe { (*self.sq_head_ptr).load(Ordering::Acquire) };
		if tail.wrapping_sub(head) >= self.sq_ring_entries {
			return Err(UringError::QueueFull);
		}

		let ring_index = tail & self.sq_ring_mask;
		unsafe {
			self.sqes_ptr.add(ring_index as usize).write(sqe.0);
			self.sq_array_ptr.add(ring_index as usize).write(ring_index);
			(*self.sq_tail_ptr).store(tail.wrapping_add(1), Ordering::Release);
		}
		Ok(())
	}

	pub fn submit(&mut self) -> Result<u32, UringError> {
		self.submit_enqueue_entries_and_wait(0)
	}

	pub fn submit_enqueue_entries_and_wait(&mut self, min_complete: u32) -> Result<u32, UringError> {
		let is_sqpoll = (self.setup_flags & IORING_SETUP_SQPOLL) != 0;
		let mut enter_flags = 0;
		let mut to_submit = 0;

		if is_sqpoll {
			let sq_flags = unsafe { (*self.sq_flags_ptr).load(Ordering::Acquire) };
			if (sq_flags & IORING_SQ_NEED_WAKEUP) != 0 {
				enter_flags |= IORING_ENTER_SQ_WAKEUP;
			}
		} else {
			to_submit = self.pending_submissions();
		}

		if min_complete > 0 {
			enter_flags |= IORING_ENTER_GETEVENTS;
		}

		if to_submit == 0 && enter_flags == 0 {
			return Ok(0);
		}

		loop {
			let rc = unsafe {
				libc::syscall(
					libc::SYS_io_uring_enter,
					self.fd,
					to_submit,
					min_complete,
					enter_flags,
					null::<libc::sigset_t>(),
					0,
				)
			} as i32;

			if rc >= 0 {
				return Ok(rc as u32);
			}

			let err = errno();
			if err == libc::EINTR {
				continue;
			}
			return Err(UringError::Syscall {
				call: "io_uring_enter",
				errno: err,
			});
		}
	}

	pub fn try_get_response(&mut self) -> Option<Completion> {
		let head = unsafe { (*self.cq_head_ptr).load(Ordering::Relaxed) };
		let tail = unsafe { (*self.cq_tail_ptr).load(Ordering::Acquire) };
		if head == tail {
			return None;
		}

		let ring_index = head & self.cq_ring_mask;
		let cqe = unsafe { self.cqes_ptr.add(ring_index as usize).read() };
		unsafe {
			(*self.cq_head_ptr).store(head.wrapping_add(1), Ordering::Release);
		}
		Some(cqe.into())
	}
}

impl Drop for Uring {
	fn drop(&mut self) {
		unsafe {
			if self.sqes_ptr != libc::MAP_FAILED as *mut IoUringSqe {
				libc::munmap(self.sqes_ptr.cast(), self.sqes_size);
			}
			if self.cq_ring_ptr != self.sq_ring_ptr && self.cq_ring_ptr != libc::MAP_FAILED {
				libc::munmap(self.cq_ring_ptr, self.cq_ring_size);
			}
			if self.sq_ring_ptr != libc::MAP_FAILED {
				libc::munmap(self.sq_ring_ptr, self.sq_ring_size);
			}
			if self.fd >= 0 {
				libc::close(self.fd);
			}
		}
	}
}

fn syscall_error(call: &'static str) -> UringError {
	UringError::Syscall {
		call,
		errno: errno(),
	}
}

fn errno() -> i32 {
	std::io::Error::last_os_error()
		.raw_os_error()
		.unwrap_or(libc::EINVAL)
}

#[cfg(test)]
mod tests {
	use super::*;

	#[test]
	fn sqe_builders_set_expected_fields() {
		let sqe = Sqe::nop(7);
		assert_eq!(sqe.0.opcode, IORING_OP_NOP);
		assert_eq!(sqe.0.user_data, 7);

		let sqe = Sqe::poll_add(3, PollEvents::READ | PollEvents::WRITE, 9);
		assert_eq!(sqe.0.opcode, IORING_OP_POLL_ADD);
		assert_eq!(sqe.0.fd, 3);
		assert_eq!(sqe.0.rw_flags, (libc::POLLIN | libc::POLLOUT) as u32);
		assert_eq!(sqe.0.user_data, 9);
	}

	#[test]
	fn test_queue_full_error() {
		let mut ring = Uring::new(16).unwrap();
		for i in 0..16 {
			ring.try_enqueue_item(Sqe::nop(i)).unwrap();
		}
		// The 17th item should fail with QueueFull
		let err = ring.try_enqueue_item(Sqe::nop(16)).unwrap_err();
		assert_eq!(err, UringError::QueueFull);

		// Now submit and wait for them all to complete
		ring.submit_enqueue_entries_and_wait(16).unwrap();

		// Drain completions
		let mut completions = 0;
		while let Some(completion) = ring.try_get_response() {
			assert!(completion.is_ok());
			completions += 1;
		}
		assert_eq!(completions, 16);
	}

	#[test]
	fn test_stress_queue_dequeue() {
		let total_items = 100_000;
		let mut ring = Uring::new(128).unwrap();
		let mut completed = vec![false; total_items];
		let mut enqueued_count = 0;
		let mut dequeued_count = 0;

		while dequeued_count < total_items {
			let mut enqueued_any = false;
			// Enqueue as many as we can
			while enqueued_count < total_items {
				let sqe = Sqe::nop(enqueued_count as u64);
				match ring.try_enqueue_item(sqe) {
					Ok(()) => {
						enqueued_count += 1;
						enqueued_any = true;
					}
					Err(UringError::QueueFull) => {
						break;
					}
					Err(e) => panic!("Unexpected error: {:?}", e),
				}
			}

			if enqueued_any {
				ring.submit().unwrap();
			}

			let mut dequeued_any = false;
			while let Some(completion) = ring.try_get_response() {
				let idx = completion.user_data as usize;
				assert!(idx < total_items);
				assert!(!completed[idx], "Duplicate completion for index {}", idx);
				completed[idx] = true;
				dequeued_count += 1;
				dequeued_any = true;
			}

			if !enqueued_any && !dequeued_any && dequeued_count < total_items {
				ring.submit_enqueue_entries_and_wait(1).unwrap();
			}
		}

		assert_eq!(dequeued_count, total_items);
		assert!(completed.iter().all(|&c| c));
	}
	
}
