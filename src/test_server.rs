//! A small HTTP server for the tests. It runs in the test process, so PostgreSQL backends
//! never start threads for it.

use std::io::{BufRead, BufReader, Read, Write};
use std::net::{TcpListener, TcpStream};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Mutex, Once};
use std::thread;
use std::time::Duration;

/// The default of http_rust.max_body_mb, in bytes.
const DEFAULT_LIMIT: usize = 10 * 1024 * 1024;

pub fn start() {
    static START: Once = Once::new();
    START.call_once(|| {
        let listener = TcpListener::bind("127.0.0.1:18099").expect("port 18099 must be free");
        thread::spawn(move || {
            for stream in listener.incoming().flatten() {
                thread::spawn(move || serve(stream));
            }
        });
    });
}

struct Request {
    method: String,
    path: String,
    headers: String,
    body: Vec<u8>,
}

fn read_request(reader: &mut BufReader<TcpStream>) -> Option<Request> {
    let mut line = String::new();
    if reader.read_line(&mut line).ok()? == 0 {
        return None;
    }
    let mut words = line.split_whitespace();
    let method = words.next()?.to_owned();
    let path = words.next()?.to_owned();

    let mut headers = String::new();
    let mut length = 0;
    loop {
        let mut line = String::new();
        reader.read_line(&mut line).ok()?;
        let Some((name, value)) = line.trim_end().split_once(':') else {
            break;
        };
        let (name, value) = (name.to_ascii_lowercase(), value.trim());
        if name == "content-length" {
            length = value.parse().ok()?;
        }
        headers.push_str(&format!("{name}: {value}\n"));
    }
    let mut body = vec![0; length];
    reader.read_exact(&mut body).ok()?;
    Some(Request {
        method,
        path,
        headers,
        body,
    })
}

/// Answers requests on one connection. Paths under `/keep` leave it open for the next request.
fn serve(stream: TcpStream) {
    static CONNECTIONS: AtomicUsize = AtomicUsize::new(0);
    let connection = CONNECTIONS.fetch_add(1, Ordering::Relaxed);
    let mut reader = BufReader::new(stream);
    while let Some(request) = read_request(&mut reader) {
        if !respond(&request, connection, reader.get_mut()) {
            break;
        }
    }
}

/// Answers one request. Returns whether the connection stays open.
fn respond(request: &Request, connection: usize, stream: &mut TcpStream) -> bool {
    /// The connection number of every request to `/hang-up`.
    static HANG_UPS: Mutex<String> = Mutex::new(String::new());
    /// What happened to the connection after a query was canceled.
    static CANCEL_RESULT: Mutex<&str> = Mutex::new("no request");

    if let Some(pid) = request.path.strip_prefix("/cancel/") {
        let pid = pid.parse().expect("invalid pid");
        thread::sleep(Duration::from_millis(100));
        // SAFETY: kill takes plain integers. The pid is the backend waiting for this request.
        unsafe { libc::kill(pid, libc::SIGINT) };
        stream
            .set_read_timeout(Some(Duration::from_secs(3)))
            .unwrap();
        let closed = matches!(stream.read(&mut [0]), Ok(0));
        *CANCEL_RESULT.lock().unwrap() = if closed { "closed" } else { "open" };
        return false;
    }

    let keep = request.path.starts_with("/keep");
    let mut status = "200 OK";
    let mut content_type = "text/plain";
    let mut extra = "";
    let mut body = Vec::new();
    match request.path.trim_start_matches("/keep") {
        "/echo" => {
            body = format!("{} {}\n{}\n", request.method, request.path, request.headers).into();
            body.extend(&request.body);
        }
        "/missing" => {
            status = "404 Not Found";
            body = b"nothing here".to_vec();
        }
        "/redirect" => {
            status = "302 Found";
            extra = "Location: /echo\r\n";
        }
        "/cookies" => extra = "Set-Cookie: a=1\r\nSet-Cookie: b=2\r\nX-One: 1\r\n",
        "/slow" => thread::sleep(Duration::from_secs(3)),
        "/limit" => body = vec![b'x'; DEFAULT_LIMIT],
        "/over-limit" => body = vec![b'x'; DEFAULT_LIMIT + 1],
        "/binary" => body = vec![0x00, 0xff, 0xfe, b'A', 0x00],
        "/then-close" => {}
        "/hang-up" => {
            HANG_UPS.lock().unwrap().push_str(&format!("{connection};"));
            return false;
        }
        "/latin1" => {
            content_type = "text/plain; charset=ISO-8859-1";
            body = b"caf\xe9".to_vec();
        }
        "/shift-jis" => {
            content_type = "text/plain; Charset=\"shift_jis\"";
            body = b"\x93\xfa\x96\x7b".to_vec();
        }
        "/utf-16" => {
            content_type = "application/xml;charset=utf-16";
            body = b"\xff\xfe\xe5\x65\x2c\x67".to_vec();
        }
        "/bad-shift-jis" => {
            content_type = "text/plain; charset=shift_jis";
            body = b"\x93".to_vec();
        }
        "/unknown-charset" => {
            content_type = "text/plain; charset=nonsense";
            body = "café".into();
        }
        "/cancel-result" => body = CANCEL_RESULT.lock().unwrap().as_bytes().to_vec(),
        "/hang-ups" => body = HANG_UPS.lock().unwrap().clone().into(),
        _ => status = "500 Internal Server Error",
    }

    let mut response = format!(
        "HTTP/1.1 {status}\r\nContent-Type: {content_type}\r\nContent-Length: {}\r\n{extra}X-Connection: {connection}\r\nConnection: {}\r\n\r\n",
        body.len(),
        if keep { "keep-alive" } else { "close" },
    )
    .into_bytes();
    if request.method != "HEAD" {
        response.extend(body);
    }
    // Writing fails if the client has gone away, for example after a timeout.
    stream.write_all(&response).is_ok() && keep && request.path != "/keep/then-close"
}
