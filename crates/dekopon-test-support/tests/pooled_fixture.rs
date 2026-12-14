#![allow(clippy::unwrap_used)]

use std::{
    io::{Read as _, Write as _},
    net::TcpStream,
    time::{Duration, Instant},
};

use dekopon_test_support::LoopbackServer;

const RESPONSE: &[u8] = b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\nok";

const PROMPTLY: Duration = Duration::from_secs(2);

fn exchange(stream: &mut TcpStream, path: &str) {
    write!(stream, "GET {path} HTTP/1.1\r\nHost: fixture\r\n\r\n").expect("write fixture request");
    stream.flush().expect("flush fixture request");
    let mut buffer = [0_u8; RESPONSE.len()];
    stream
        .read_exact(&mut buffer)
        .expect("read fixture response");
    assert_eq!(buffer, RESPONSE);
}

#[test]
fn answers_a_reused_connection() {
    let server = LoopbackServer::pooled(RESPONSE, 2);
    let started = Instant::now();
    let mut connection = TcpStream::connect(server.authority()).expect("connect");
    exchange(&mut connection, "/one");
    exchange(&mut connection, "/two");
    let elapsed = started.elapsed();
    server.join();
    assert!(elapsed < PROMPTLY, "a reused connection waited {elapsed:?}");
}

#[test]
fn answers_a_second_connection_without_waiting_out_the_first() {
    let server = LoopbackServer::pooled(RESPONSE, 2);
    let started = Instant::now();
    let mut first = TcpStream::connect(server.authority()).expect("connect first");
    exchange(&mut first, "/one");
    let mut second = TcpStream::connect(server.authority()).expect("connect second");
    exchange(&mut second, "/two");
    let elapsed = started.elapsed();
    server.join();
    assert!(elapsed < PROMPTLY, "a second connection waited {elapsed:?}");
}

#[test]
fn answers_either_connection_after_accepting_both() {
    let server = LoopbackServer::pooled(RESPONSE, 4);
    let mut first = TcpStream::connect(server.authority()).expect("connect first");
    exchange(&mut first, "/prime-first");
    let mut second = TcpStream::connect(server.authority()).expect("connect second");
    exchange(&mut second, "/prime-second");

    exchange(&mut first, "/one");
    exchange(&mut second, "/two");
    server.join();
}
