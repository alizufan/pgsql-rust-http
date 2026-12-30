//! HTTP client functions for PostgreSQL.
//!
//! The code is split in two layers. The `#[pg_extern]` functions talk to PostgreSQL: they read
//! settings, convert arguments and raise errors. [`send`] is plain Rust and never calls
//! PostgreSQL, because it runs on a helper thread. Meanwhile, the PostgreSQL thread waits in
//! [`perform`] and checks for a query cancel.

use std::cell::RefCell;
use std::ffi::{CStr, CString};
use std::mem::MaybeUninit;
use std::sync::mpsc::{self, RecvTimeoutError};
use std::thread;
use std::time::Duration;

use encoding_rs::{Encoding, UTF_8};
use pgrx::guc::{GucContext, GucFlags, GucRegistry, GucSetting};
use pgrx::prelude::*;
use pgrx::JsonB;
use serde_json::{Map, Value};
use ureq::RequestBuilder;

#[cfg(test)]
mod test_server;

::pgrx::pg_module_magic!(name, version);

/// How often to check for a query cancel during a request.
const INTERRUPT_CHECK_INTERVAL: Duration = Duration::from_millis(50);

const USER_AGENT_DEFAULT: &CStr = match CStr::from_bytes_with_nul(
    concat!("http_rust/", env!("CARGO_PKG_VERSION"), "\0").as_bytes(),
) {
    Ok(value) => value,
    Err(_) => panic!("the default user agent must be a valid C string"),
};

static TIMEOUT_MS: GucSetting<i32> = GucSetting::<i32>::new(5000);
static MAX_BODY_MB: GucSetting<i32> = GucSetting::<i32>::new(10);
static USER_AGENT: GucSetting<Option<CString>> =
    GucSetting::<Option<CString>>::new(Some(USER_AGENT_DEFAULT));

#[pg_guard]
pub extern "C-unwind" fn _PG_init() {
    GucRegistry::define_int_guc(
        c"http_rust.timeout_ms",
        c"Time limit for a whole HTTP request.",
        c"Covers DNS lookup, connecting, redirects, sending the request and reading the response.",
        &TIMEOUT_MS,
        1,
        3_600_000,
        GucContext::Userset,
        GucFlags::UNIT_MS,
    );
    // Only superusers may change this, because each session holds a whole body in memory. The
    // maximum leaves room for PostgreSQL to print a bytea as hex, which must stay below 1 GB.
    GucRegistry::define_int_guc(
        c"http_rust.max_body_mb",
        c"Largest HTTP response body accepted.",
        c"Applies to the body after decompression.",
        &MAX_BODY_MB,
        1,
        500,
        GucContext::Suset,
        GucFlags::UNIT_MB,
    );
    GucRegistry::define_string_guc(
        c"http_rust.user_agent",
        c"User-Agent header sent with HTTP requests.",
        c"An empty string sends no User-Agent header.",
        &USER_AGENT,
        GucContext::Userset,
        GucFlags::default(),
    );
}

thread_local! {
    /// Keeps connections open between requests. A PostgreSQL backend is a process that runs SQL on
    /// one thread, so this makes one agent per backend, created by its first request.
    ///
    /// The agent holds no settings of ours. [`prepare`] applies them to each request, so changing
    /// them takes effect at once and keeps the open connections.
    ///
    /// Its own user agent is turned off, because ureq does not pool connections for a request
    /// whose configured user agent differs from the agent's. We send the header ourselves.
    static AGENT: RefCell<ureq::Agent> = RefCell::new(new_agent());
}

fn new_agent() -> ureq::Agent {
    ureq::Agent::config_builder()
        .user_agent("")
        .build()
        .new_agent()
}

/// Settings for one request, read from PostgreSQL before [`send`] is called.
struct Settings {
    timeout: Duration,
    max_body_mb: u64,
    /// Empty means that no User-Agent header is sent.
    user_agent: String,
}

impl Settings {
    fn current() -> Self {
        Settings {
            timeout: Duration::from_millis(TIMEOUT_MS.get().max(1) as u64),
            max_body_mb: MAX_BODY_MB.get().max(1) as u64,
            user_agent: USER_AGENT
                .get()
                .map(|value| value.to_string_lossy().into_owned())
                .unwrap_or_default(),
        }
    }
}

struct HttpRequest {
    method: String,
    uri: String,
    headers: Vec<(String, String)>,
    body: Option<String>,
}

struct HttpResponse {
    status: u16,
    content_type: Option<String>,
    headers: Vec<(String, String)>,
    body: Vec<u8>,
}

/// Performs one HTTP request. Plain Rust: must not call PostgreSQL.
///
/// A request is never sent twice: if a reused connection fails, the caller gets an error.
fn send(
    agent: &ureq::Agent,
    request: &HttpRequest,
    settings: &Settings,
) -> Result<HttpResponse, String> {
    // Checked here so that the error message names the setting.
    if ureq::http::HeaderValue::from_str(&settings.user_agent).is_err() {
        return Err("http_rust.user_agent contains characters not allowed in a header".into());
    }

    let uri = request.uri.as_str();

    let result = match request.method.to_ascii_uppercase().as_str() {
        "GET" => send_bodyless(agent.get(uri), request, settings),
        "HEAD" => send_bodyless(agent.head(uri), request, settings),
        "DELETE" => send_bodyless(agent.delete(uri), request, settings),
        "OPTIONS" => send_bodyless(agent.options(uri), request, settings),
        "POST" => send_with_body(agent.post(uri), request, settings),
        "PUT" => send_with_body(agent.put(uri), request, settings),
        "PATCH" => send_with_body(agent.patch(uri), request, settings),
        other => return Err(format!("unsupported HTTP method: {other}")),
    };
    let mut response = result.map_err(|e| e.to_string())?;

    let headers: Vec<(String, String)> = response
        .headers()
        .iter()
        .map(|(name, value)| {
            let value = String::from_utf8_lossy(value.as_bytes()).into_owned();
            (name.as_str().to_owned(), value)
        })
        .collect();
    let content_type = headers
        .iter()
        .find(|(name, _)| name == "content-type")
        .map(|(_, value)| value.clone());
    let body = response
        .body_mut()
        .with_config()
        .limit(settings.max_body_mb * 1024 * 1024)
        .read_to_vec()
        .map_err(|e| match e {
            ureq::Error::BodyExceedsLimit(_) => {
                format!(
                    "response body is larger than http_rust.max_body_mb ({} MB)",
                    settings.max_body_mb
                )
            }
            e => e.to_string(),
        })?;

    Ok(HttpResponse {
        status: response.status().as_u16(),
        content_type,
        headers,
        body,
    })
}

type UreqResult = Result<ureq::http::Response<ureq::Body>, ureq::Error>;

/// Sends a method that normally has no body, such as GET. A body is still sent if one was given.
fn send_bodyless(
    builder: RequestBuilder<ureq::typestate::WithoutBody>,
    request: &HttpRequest,
    settings: &Settings,
) -> UreqResult {
    let builder = prepare(builder, request, settings);
    match &request.body {
        Some(body) => builder.force_send_body().send(body),
        None => builder.call(),
    }
}

fn send_with_body(
    builder: RequestBuilder<ureq::typestate::WithBody>,
    request: &HttpRequest,
    settings: &Settings,
) -> UreqResult {
    prepare(builder, request, settings).send(request.body.as_deref().unwrap_or_default())
}

fn prepare<B>(
    builder: RequestBuilder<B>,
    request: &HttpRequest,
    settings: &Settings,
) -> RequestBuilder<B> {
    let builder = builder
        .config()
        .http_status_as_error(false)
        .timeout_global(Some(settings.timeout))
        .build();
    let has_user_agent = request
        .headers
        .iter()
        .any(|(name, _)| name.eq_ignore_ascii_case("user-agent"));
    let builder = if has_user_agent || settings.user_agent.is_empty() {
        builder
    } else {
        builder.header("user-agent", &settings.user_agent)
    };
    request
        .headers
        .iter()
        .fold(builder, |b, (name, value)| b.header(name, value))
}

/// Runs `f` with signals blocked on this thread.
///
/// Threads inherit the signal mask of the thread that starts them. Blocking signals here keeps
/// PostgreSQL's signal handlers from ever running on the request thread, or on a DNS thread that
/// ureq starts from it. A signal that arrives meanwhile is handled when `f` returns.
fn with_signals_blocked<T>(f: impl FnOnce() -> T) -> T {
    /// Restores the previous mask, also when `f` panics.
    struct Restore(libc::sigset_t);
    impl Drop for Restore {
        fn drop(&mut self) {
            // SAFETY: self.0 is the valid mask that pthread_sigmask stored below.
            unsafe { libc::pthread_sigmask(libc::SIG_SETMASK, &self.0, std::ptr::null_mut()) };
        }
    }

    let mut blocked = MaybeUninit::<libc::sigset_t>::uninit();
    let mut previous = MaybeUninit::<libc::sigset_t>::uninit();
    // SAFETY: both pointers refer to live, writable sigset_t values. sigfillset initializes
    // `blocked` before it is used, and `previous` is only read if pthread_sigmask succeeded.
    // Signals raised by a crash stay unblocked, since blocking those is undefined behavior.
    let restore = unsafe {
        libc::sigfillset(blocked.as_mut_ptr());
        for signal in [
            libc::SIGSEGV,
            libc::SIGBUS,
            libc::SIGFPE,
            libc::SIGILL,
            libc::SIGABRT,
            libc::SIGTRAP,
        ] {
            libc::sigdelset(blocked.as_mut_ptr(), signal);
        }
        let rc = libc::pthread_sigmask(libc::SIG_BLOCK, blocked.as_ptr(), previous.as_mut_ptr());
        assert_eq!(rc, 0, "pthread_sigmask failed");
        Restore(previous.assume_init())
    };
    let result = f();
    drop(restore);
    result
}

/// Closes this backend's connections when dropped, including one that is in use.
struct CloseConnections;

impl Drop for CloseConnections {
    fn drop(&mut self) {
        // An agent that was shut down refuses new requests, so replace it.
        AGENT.replace(new_agent()).shutdown();
    }
}

/// Reads settings, sends the request and raises a PostgreSQL error if it fails.
///
/// The request runs on a helper thread, so that this thread can respond to a query cancel, a
/// statement timeout or a shutdown. Only this thread calls PostgreSQL.
fn perform(request: HttpRequest) -> HttpResponse {
    let settings = Settings::current();
    // Clones share one connection pool.
    let agent = AGENT.with_borrow(ureq::Agent::clone);
    let (sender, receiver) = mpsc::channel();

    // The thread starts with signals blocked and keeps them blocked. This thread must receive
    // them while it waits, or it would not notice a cancel.
    let spawned = with_signals_blocked(|| {
        thread::Builder::new()
            .name("http_rust".into())
            .spawn(move || {
                // Fails only if the query was canceled and nobody waits for the result.
                let _ = sender.send(send(&agent, &request, &settings));
            })
    });
    let request_thread = match spawned {
        Ok(handle) => handle,
        Err(e) => error!("could not start a thread for the HTTP request: {e}"),
    };

    // check_for_interrupts raises an error by unwinding, which drops this and ends the request.
    let close_on_cancel = CloseConnections;
    let result = loop {
        match receiver.recv_timeout(INTERRUPT_CHECK_INTERVAL) {
            Ok(result) => break result,
            Err(RecvTimeoutError::Timeout) => check_for_interrupts(),
            Err(RecvTimeoutError::Disconnected) => break Err("the request thread failed".into()),
        }
    };
    std::mem::forget(close_on_cancel);
    // The thread is finishing. Any panic in it was already reported as Disconnected.
    let _ = request_thread.join();

    match result {
        Ok(response) => response,
        Err(message) => error!("HTTP request failed: {message}"),
    }
}

/// Converts the headers argument, a JSON object with string values.
fn request_headers(headers: Option<JsonB>, content_type: Option<&str>) -> Vec<(String, String)> {
    let mut result = Vec::new();
    match headers.map(|h| h.0) {
        None | Some(Value::Null) => {}
        Some(Value::Object(map)) => {
            for (name, value) in map {
                match value {
                    // The content_type argument replaces a Content-Type header.
                    _ if content_type.is_some() && name.eq_ignore_ascii_case("content-type") => {}
                    Value::String(value) => result.push((name, value)),
                    _ => error!("value of HTTP header \"{name}\" must be a JSON string"),
                }
            }
        }
        Some(_) => error!("headers must be a JSON object"),
    }
    if let Some(content_type) = content_type {
        result.push(("content-type".to_owned(), content_type.to_owned()));
    }
    result
}

/// Converts response headers to a JSON object. A header sent more than once becomes an array.
fn response_headers(headers: Vec<(String, String)>) -> JsonB {
    let mut map = Map::new();
    for (name, value) in headers {
        let value = Value::String(value);
        match map.get_mut(&name) {
            None => {
                map.insert(name, value);
            }
            Some(Value::Array(values)) => values.push(value),
            Some(first) => *first = Value::Array(vec![first.take(), value]),
        }
    }
    JsonB(Value::Object(map))
}

/// Converts a body to text, using the charset in the Content-Type header if there is one.
///
/// PostgreSQL text cannot hold invalid UTF-8 or zero bytes. ureq has a charset feature, but it
/// would also convert the bytes that `http_get_bytea` must return unchanged.
fn text_content(body: Vec<u8>, content_type: Option<&str>) -> String {
    let encoding = content_type.and_then(charset).unwrap_or(UTF_8);
    let text = if encoding == UTF_8 {
        String::from_utf8(body).ok()
    } else {
        let (text, had_errors) = encoding.decode_with_bom_removal(&body);
        (!had_errors).then(|| text.into_owned())
    };
    match text {
        Some(text) if !text.contains('\0') => text,
        _ => error!(
            "response body is not valid {} text; for binary data use http_get_bytea",
            encoding.name()
        ),
    }
}

/// Finds the encoding named in a Content-Type header, such as `text/html; charset=ISO-8859-1`.
/// Returns None if there is no charset, or an unknown one.
fn charset(content_type: &str) -> Option<&'static Encoding> {
    content_type.split(';').skip(1).find_map(|parameter| {
        let (name, value) = parameter.split_once('=')?;
        if !name.trim().eq_ignore_ascii_case("charset") {
            return None;
        }
        Encoding::for_label(value.trim().trim_matches('"').as_bytes())
    })
}

fn text_row(
    response: HttpResponse,
) -> TableIterator<
    'static,
    (
        name!(status, i32),
        name!(content_type, Option<String>),
        name!(headers, JsonB),
        name!(content, String),
    ),
> {
    let content = text_content(response.body, response.content_type.as_deref());
    TableIterator::once((
        response.status.into(),
        response.content_type,
        response_headers(response.headers),
        content,
    ))
}

#[pg_extern]
fn http(
    method: &str,
    uri: &str,
    headers: default!(Option<JsonB>, "NULL"),
    content: default!(Option<&str>, "NULL"),
    content_type: default!(Option<&str>, "NULL"),
) -> TableIterator<
    'static,
    (
        name!(status, i32),
        name!(content_type, Option<String>),
        name!(headers, JsonB),
        name!(content, String),
    ),
> {
    text_row(perform(HttpRequest {
        method: method.to_owned(),
        uri: uri.to_owned(),
        headers: request_headers(headers, content_type),
        body: content.map(str::to_owned),
    }))
}

#[pg_extern]
fn http_get(
    uri: &str,
) -> TableIterator<
    'static,
    (
        name!(status, i32),
        name!(content_type, Option<String>),
        name!(headers, JsonB),
        name!(content, String),
    ),
> {
    http("GET", uri, None, None, None)
}

#[pg_extern]
fn http_post(
    uri: &str,
    content: Option<&str>,
    content_type: Option<&str>,
) -> TableIterator<
    'static,
    (
        name!(status, i32),
        name!(content_type, Option<String>),
        name!(headers, JsonB),
        name!(content, String),
    ),
> {
    http("POST", uri, None, content, content_type)
}

#[pg_extern]
fn http_put(
    uri: &str,
    content: Option<&str>,
    content_type: Option<&str>,
) -> TableIterator<
    'static,
    (
        name!(status, i32),
        name!(content_type, Option<String>),
        name!(headers, JsonB),
        name!(content, String),
    ),
> {
    http("PUT", uri, None, content, content_type)
}

#[pg_extern]
fn http_patch(
    uri: &str,
    content: Option<&str>,
    content_type: Option<&str>,
) -> TableIterator<
    'static,
    (
        name!(status, i32),
        name!(content_type, Option<String>),
        name!(headers, JsonB),
        name!(content, String),
    ),
> {
    http("PATCH", uri, None, content, content_type)
}

#[pg_extern]
fn http_delete(
    uri: &str,
) -> TableIterator<
    'static,
    (
        name!(status, i32),
        name!(content_type, Option<String>),
        name!(headers, JsonB),
        name!(content, String),
    ),
> {
    http("DELETE", uri, None, None, None)
}

#[pg_extern]
fn http_head(
    uri: &str,
) -> TableIterator<
    'static,
    (
        name!(status, i32),
        name!(content_type, Option<String>),
        name!(headers, JsonB),
        name!(content, String),
    ),
> {
    http("HEAD", uri, None, None, None)
}

/// Like `http_get`, but returns the body unchanged, so it also works for binary files.
#[pg_extern]
fn http_get_bytea(
    uri: &str,
) -> TableIterator<
    'static,
    (
        name!(status, i32),
        name!(content_type, Option<String>),
        name!(headers, JsonB),
        name!(content, Vec<u8>),
    ),
> {
    let response = perform(HttpRequest {
        method: "GET".to_owned(),
        uri: uri.to_owned(),
        headers: Vec::new(),
        body: None,
    });
    TableIterator::once((
        response.status.into(),
        response.content_type,
        response_headers(response.headers),
        response.body,
    ))
}

/// Encodes text for a URL query string or form body. A space becomes `+`.
#[pg_extern(immutable, parallel_safe)]
fn urlencode(string: &str) -> String {
    let mut result = String::with_capacity(string.len());
    for byte in string.bytes() {
        match byte {
            b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'_' | b'.' | b'~' => {
                result.push(byte.into())
            }
            b' ' => result.push('+'),
            _ => result.push_str(&format!("%{byte:02X}")),
        }
    }
    result
}

// HTTP requests are made from the database server, so they can reach its internal network.
// Only the extension owner may call these functions until it grants access to others.
extension_sql!(
    r#"
REVOKE EXECUTE ON FUNCTION
    http(text, text, jsonb, text, text),
    http_get(text),
    http_get_bytea(text),
    http_post(text, text, text),
    http_put(text, text, text),
    http_patch(text, text, text),
    http_delete(text),
    http_head(text)
FROM PUBLIC;
"#,
    name = "revoke_http_functions",
    requires = [
        http,
        http_get,
        http_get_bytea,
        http_post,
        http_put,
        http_patch,
        http_delete,
        http_head
    ],
);

#[cfg(any(test, feature = "pg_test"))]
#[pg_schema]
mod tests {
    use pgrx::prelude::*;

    const BASE: &str = "http://127.0.0.1:18099";

    /// Runs a query that returns one text value.
    fn text(query: &str) -> String {
        Spi::get_one::<String>(&query.replace("$BASE", BASE))
            .expect("query failed")
            .expect("query returned NULL")
    }

    /// Runs a query that must fail, and returns its error message.
    fn error_of(query: &str) -> String {
        Spi::run(
        "CREATE OR REPLACE FUNCTION pg_temp.error_of(query text) RETURNS text LANGUAGE plpgsql AS
         $$ BEGIN EXECUTE query; RETURN 'no error'; EXCEPTION WHEN query_canceled OR OTHERS THEN RETURN SQLERRM; END $$",
    )
    .unwrap();
        let query = query.replace("$BASE", BASE);
        Spi::get_one_with_args::<String>("SELECT pg_temp.error_of($1)", &[query.into()])
            .unwrap()
            .unwrap()
    }

    #[pg_test]
    fn test_methods() {
        for (call, method, body) in [
            ("http_get('$BASE/echo')", "GET", ""),
            ("http_delete('$BASE/echo')", "DELETE", ""),
            (
                "http_post('$BASE/echo', 'héllo', 'text/x-test')",
                "POST",
                "héllo",
            ),
            (
                "http_put('$BASE/echo', 'héllo', 'text/x-test')",
                "PUT",
                "héllo",
            ),
            (
                "http_patch('$BASE/echo', 'héllo', 'text/x-test')",
                "PATCH",
                "héllo",
            ),
            ("http('delete', '$BASE/echo', NULL, 'x')", "DELETE", "x"),
            ("http_post('$BASE/echo', NULL, NULL)", "POST", ""),
        ] {
            let content = text(&format!("SELECT content FROM {call} WHERE status = 200"));
            assert!(
                content.starts_with(&format!("{method} /echo\n")),
                "{call}: {content}"
            );
            assert!(
                content.ends_with(&format!("\n\n{body}")),
                "{call}: {content}"
            );
            if body == "héllo" {
                assert!(
                    content.contains("content-type: text/x-test\n"),
                    "{call}: {content}"
                );
            }
        }
        let head = text("SELECT status || content_type || content FROM http_head('$BASE/echo')");
        assert_eq!(head, "200text/plain");
    }

    #[pg_test]
    fn test_request_headers() {
        let content = text(
            r#"SELECT content FROM http('POST', '$BASE/echo',
           '{"X-Test": "yes", "Content-Type": "replaced"}', 'b', 'text/kept')"#,
        );
        assert!(content.contains("x-test: yes\n"), "{content}");
        assert!(content.contains("content-type: text/kept\n"), "{content}");
        assert!(!content.contains("replaced"), "{content}");

        let error = error_of(r#"SELECT http('GET', '$BASE/echo', '{"X-Test": 1}')"#);
        assert!(error.contains("must be a JSON string"), "{error}");
        let error = error_of(r#"SELECT http('GET', '$BASE/echo', '{"X-Test": "a\r\nX-Evil: b"}')"#);
        assert!(error.starts_with("HTTP request failed"), "{error}");
    }

    #[pg_test]
    fn test_responses() {
        let missing = text("SELECT status || ' ' || content FROM http_get('$BASE/missing')");
        assert_eq!(missing, "404 nothing here");
        let redirected = text("SELECT content FROM http_get('$BASE/redirect') WHERE status = 200");
        assert!(redirected.starts_with("GET /echo\n"), "{redirected}");
        let cookies = text("SELECT (headers->'set-cookie')::text FROM http_get('$BASE/cookies')");
        assert_eq!(cookies, r#"["a=1", "b=2"]"#);
        assert_eq!(
            text("SELECT headers->>'x-one' FROM http_get('$BASE/cookies')"),
            "1"
        );
    }

    #[pg_test]
    fn test_errors_and_limits() {
        let length = text("SELECT length(content)::text FROM http_get('$BASE/limit')");
        assert_eq!(length, "10485760");
        let error = error_of("SELECT http_get('$BASE/over-limit')");
        assert!(
            error.contains("larger than http_rust.max_body_mb (10 MB)"),
            "{error}"
        );
        let error = error_of("SELECT http_get('$BASE/binary')");
        assert!(error.contains("not valid UTF-8 text"), "{error}");
        let error = error_of("SELECT http('BREW', '$BASE/echo')");
        assert!(error.contains("unsupported HTTP method"), "{error}");

        Spi::run("SET http_rust.timeout_ms = 200").unwrap();
        let error = error_of("SELECT http_get('$BASE/slow')");
        assert!(error.contains("timeout"), "{error}");
    }

    #[pg_test]
    fn test_user_agent() {
        let sent = || {
            text("SELECT coalesce(substring(content from 'user-agent: ([^\n]*)'), 'none') FROM http_get('$BASE/echo')")
        };
        let default = concat!("http_rust/", env!("CARGO_PKG_VERSION"));
        assert_eq!(sent(), default);
        assert_eq!(text("SHOW http_rust.user_agent"), default);

        Spi::run("SET http_rust.user_agent = 'my-app/2.0 (test)'").unwrap();
        assert_eq!(sent(), "my-app/2.0 (test)");
        let redirected = text("SELECT content FROM http_get('$BASE/redirect')");
        assert!(
            redirected.contains("user-agent: my-app/2.0 (test)\n"),
            "{redirected}"
        );
        // A header given for one request wins over the setting.
        let content =
            text(r#"SELECT content FROM http('GET', '$BASE/echo', '{"User-Agent": "one-off"}')"#);
        assert!(content.contains("user-agent: one-off\n"), "{content}");
        assert!(!content.contains("my-app"), "{content}");

        Spi::run("SET http_rust.user_agent = ''").unwrap();
        assert_eq!(sent(), "none");
        Spi::run("RESET http_rust.user_agent").unwrap();
        assert_eq!(sent(), default);

        Spi::run(r"SET http_rust.user_agent = E'a\r\nX-Evil: b'").unwrap();
        let error = error_of("SELECT http_get('$BASE/echo')");
        assert!(error.contains("http_rust.user_agent contains"), "{error}");
    }

    /// The test server numbers its connections. Returns the number this request used.
    fn connection(path: &str) -> String {
        text(&format!(
            "SELECT headers->>'x-connection' FROM http_get('$BASE{path}') WHERE status = 200"
        ))
    }

    #[pg_test]
    fn test_connection_is_reused() {
        let first = connection("/keep/echo");
        assert_eq!(connection("/keep/echo"), first);

        // New settings apply to the next request, on the same connection.
        Spi::run("SET http_rust.user_agent = 'changed'").unwrap();
        let row = text(
            "SELECT (headers->>'x-connection') || ' ' || content FROM http_get('$BASE/keep/echo')",
        );
        assert!(row.starts_with(&format!("{first} GET")), "{row}");
        assert!(row.contains("user-agent: changed\n"), "{row}");

        Spi::run("SET http_rust.timeout_ms = 200").unwrap();
        let error = error_of("SELECT http_get('$BASE/keep/slow')");
        assert!(error.contains("timeout"), "{error}");

        // The connection that timed out must not be used again.
        Spi::run("RESET http_rust.timeout_ms").unwrap();
        assert_ne!(connection("/keep/echo"), first);
    }

    #[pg_test]
    fn test_connection_closed_by_server() {
        // The server says "Connection: close".
        assert_ne!(connection("/echo"), connection("/echo"));

        // The server closes an idle connection without saying so.
        let first = connection("/keep/then-close");
        std::thread::sleep(std::time::Duration::from_millis(200));
        assert_ne!(connection("/keep/echo"), first);
    }

    #[pg_test]
    fn test_failed_post_is_not_sent_again() {
        let reused = connection("/keep/echo");
        // The server reads this POST on the reused connection, then hangs up without answering.
        let error = error_of("SELECT http_post('$BASE/keep/hang-up', 'x', 'text/plain')");
        assert!(error.starts_with("HTTP request failed"), "{error}");
        // One POST arrived, and it used the first connection.
        let hang_ups = text("SELECT content FROM http_get('$BASE/hang-ups')");
        assert_eq!(hang_ups, format!("{reused};"));
    }

    #[pg_test]
    fn test_get_bytea() {
        // A zero byte and invalid UTF-8.
        let row = text(
            "SELECT status || ' ' || content_type || ' ' || (headers->>'content-length') || ' ' ||
             encode(content, 'hex') FROM http_get_bytea('$BASE/binary')",
        );
        assert_eq!(row, "200 text/plain 5 00fffe4100");

        let length = text("SELECT length(content)::text FROM http_get_bytea('$BASE/limit')");
        assert_eq!(length, "10485760");
        let error = error_of("SELECT http_get_bytea('$BASE/over-limit')");
        assert!(
            error.contains("larger than http_rust.max_body_mb (10 MB)"),
            "{error}"
        );
    }

    #[pg_test]
    fn test_max_body_setting() {
        let length = "SELECT length(content)::text FROM http_get_bytea('$BASE/over-limit')";
        assert_eq!(text("SHOW http_rust.max_body_mb"), "10MB");
        Spi::run("SET http_rust.max_body_mb = 11").unwrap();
        assert_eq!(text(length), "10485761");
        Spi::run("SET http_rust.max_body_mb = 1").unwrap();
        let error = error_of(length);
        assert!(error.contains("(1 MB)"), "{error}");

        // Ordinary users cannot change it, but can change the other settings.
        Spi::run("CREATE ROLE http_rust_test_user").unwrap();
        let as_user = |setting| error_of(&format!("SET ROLE http_rust_test_user; SET {setting}"));
        let error = as_user("http_rust.max_body_mb = 100");
        assert!(error.contains("permission denied"), "{error}");
        assert_eq!(as_user("http_rust.timeout_ms = 100"), "no error");
    }

    #[pg_test]
    fn test_charsets() {
        for path in ["latin1", "shift-jis", "utf-16"] {
            let expected = if path == "latin1" { "café" } else { "日本" };
            let content = text(&format!("SELECT content FROM http_get('$BASE/{path}')"));
            assert_eq!(content, expected, "{path}");
        }
        // http_get_bytea does not convert.
        let bytes = text("SELECT encode(content, 'hex') FROM http_get_bytea('$BASE/latin1')");
        assert_eq!(bytes, "636166e9");
        // Bytes that are invalid in the given charset, and an unknown charset.
        let error = error_of("SELECT http_get('$BASE/bad-shift-jis')");
        assert!(error.contains("not valid Shift_JIS text"), "{error}");
        assert_eq!(
            text("SELECT content FROM http_get('$BASE/unknown-charset')"),
            "café"
        );
    }

    #[pg_test]
    fn test_cancel_during_request() {
        let before = connection("/keep/echo");

        // The server sends this backend the signal that pg_cancel_backend() uses, and never
        // answers the request.
        let start = std::time::Instant::now();
        let query = format!("SELECT http_get('$BASE/cancel/{}')", std::process::id());
        assert_eq!(error_of(&query), "canceling statement due to user request");
        assert!(start.elapsed().as_millis() < 1000, "{:?}", start.elapsed());

        // The connection was closed, and new requests work.
        std::thread::sleep(std::time::Duration::from_millis(200));
        assert_eq!(
            text("SELECT content FROM http_get('$BASE/cancel-result')"),
            "closed"
        );
        let after = connection("/keep/echo");
        assert_ne!(after, before);
        assert_eq!(connection("/keep/echo"), after);
    }

    #[pg_test]
    fn test_signal_mask_is_restored() {
        fn mask() -> String {
            std::fs::read_to_string("/proc/thread-self/status")
                .unwrap()
                .lines()
                .find(|line| line.starts_with("SigBlk"))
                .unwrap()
                .to_owned()
        }
        let before = mask();
        assert_ne!(before, crate::with_signals_blocked(mask));
        assert_eq!(before, mask());
        let result = std::panic::catch_unwind(|| crate::with_signals_blocked(|| panic!("test")));
        assert!(result.is_err());
        assert_eq!(before, mask());
    }

    #[pg_test]
    fn test_urlencode() {
        let encoded = text("SELECT urlencode('my string''s & thíngs?-_.~')");
        assert_eq!(encoded, "my+string%27s+%26+th%C3%ADngs%3F-_.~");
    }

    /// Finds HTTP functions missing from the REVOKE list, including ones added later.
    #[pg_test]
    fn test_public_cannot_make_requests() {
        let callable = text(
        "SELECT count(*) || ':' || count(*) FILTER (WHERE has_function_privilege('public', oid, 'EXECUTE'))
         FROM pg_proc WHERE proname ~ '^http' AND probin LIKE '%http_rust%'",
    );
        let (total, public) = callable.split_once(':').unwrap();
        assert!(total.parse::<i32>().unwrap() >= 8, "{callable}");
        assert_eq!(public, "0");
    }
}

/// Required by `cargo pgrx test`. Runs in the test process, not inside PostgreSQL.
#[cfg(test)]
pub mod pg_test {
    pub fn setup(_options: Vec<&str>) {
        crate::test_server::start();
    }

    #[must_use]
    pub fn postgresql_conf_options() -> Vec<&'static str> {
        vec![]
    }
}
