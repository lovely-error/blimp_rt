use std::net::{TcpListener, TcpStream};
use std::os::fd::{AsRawFd, RawFd};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use blimp_rt::{
	mk_configured_runtime, RtConfig, launch_detached,
	async_read, async_write, async_accept, yield_now,
};

const NUM_CLIENTS: usize = 1000;
const MSGS_PER_CLIENT: usize = 1000;
const MSG: &[u8] = b"Stress testing async read and write operations in blimp_rt. Sending multiple messages.";

async fn server_worker(fd: RawFd, count: Arc<AtomicUsize>) {
	let mut buffer = [0; 1024];
	let msg_len = MSG.len();
	for _ in 0..MSGS_PER_CLIENT {
		let mut bytes_read = 0;
		while bytes_read < msg_len {
			match async_read(fd, buffer[bytes_read..].as_mut_ptr(), msg_len - bytes_read).await {
				Ok(0) => {
					count.fetch_add(1, Ordering::SeqCst);
					return;
				}
				Ok(n) => bytes_read += n,
				Err(err) => panic!("Server read error: {}", err),
			}
		}
		
		let mut bytes_written = 0;
		while bytes_written < msg_len {
			match async_write(fd, buffer[bytes_written..].as_ptr(), msg_len - bytes_written).await {
				Ok(n) => bytes_written += n,
				Err(err) => panic!("Server write error: {}", err),
			}
		}
	}
	count.fetch_add(1, Ordering::SeqCst);
}

async fn server_main(listener_fd: RawFd, count: Arc<AtomicUsize>) {
	for _ in 0..NUM_CLIENTS {
		match async_accept(listener_fd).await {
			Ok(client_fd) => {
				let count_clone = count.clone();
				launch_detached(async move {
					server_worker(client_fd, count_clone).await;
					unsafe { libc::close(client_fd as libc::c_int); }
				}).await;
			}
			Err(e) => panic!("Accept error: {}", e),
		}
	}
}

async fn client_worker(fd: RawFd) {
	let mut buffer = [0; 1024];
	let msg_len = MSG.len();
	for _ in 0..MSGS_PER_CLIENT {
		let mut bytes_written = 0;
		while bytes_written < msg_len {
			match async_write(fd, MSG[bytes_written..].as_ptr(), msg_len - bytes_written).await {
				Ok(n) => bytes_written += n,
				Err(e) => panic!("Client write error: {}", e),
			}
		}
		
		let mut bytes_read = 0;
		while bytes_read < msg_len {
			match async_read(fd, buffer[bytes_read..].as_mut_ptr(), msg_len - bytes_read).await {
				Ok(0) => return,
				Ok(n) => bytes_read += n,
				Err(e) => panic!("Client read error: {}", e),
			}
		}
		assert_eq!(&buffer[..msg_len], MSG);
	}
	unsafe { libc::close(fd as libc::c_int); }
}

#[test]
fn test_async_io_stress() {
	let config = RtConfig::mk_for_machine_with_abundant_resources();
	let runtime = mk_configured_runtime(config).expect("Failed to initialize blimp_rt");
	
	let host = "127.0.0.1:9092";
	let listener = TcpListener::bind(host).expect("Failed to bind");
	let listener_fd = listener.as_raw_fd();
	
	let server_completed_clients = Arc::new(AtomicUsize::new(0));
	
	runtime.run_to_completion(async {
		let count_clone = server_completed_clients.clone();
		launch_detached(async move {
			server_main(listener_fd, count_clone).await;
		}).await;
		
		launch_detached(async move {
			let host_string = "127.0.0.1:9092";
			for _ in 0..NUM_CLIENTS {
				let stream;
				// let mut retries = 0;
				loop {
					match TcpStream::connect(&host_string) {
						Ok(s) => { stream = s; break; }
						Err(_) => {
							yield_now().await;
						}
					}
				}
				stream.set_nonblocking(true).unwrap(); 
				let fd = stream.as_raw_fd();
				std::mem::forget(stream);
				
				launch_detached(async move {
					client_worker(fd).await;
				}).await;
				yield_now().await;
			}
		}).await;
		
		while server_completed_clients.load(Ordering::SeqCst) < NUM_CLIENTS {
			yield_now().await;
		}
	});
}
