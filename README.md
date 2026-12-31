# pgsql-rust-http

**Make HTTP requests from SQL.** pgsql-rust-http is a PostgreSQL extension, installed under the
name `http_rust`, that lets a query call a web API, send a webhook or download a file, without a
separate application in between.

It is written in Rust with [pgrx](https://github.com/pgcentralfoundation/pgrx) and
[ureq](https://github.com/algesten/ureq), and inspired by
[pgsql-http](https://github.com/pramsey/pgsql-http), which is written in C on top of libcurl. It
is a separate implementation with its own function signatures, not a drop-in replacement.

```sql
CREATE EXTENSION http_rust;

SELECT status, content FROM http_get('https://example.com/');
```

## Features

- GET, POST, PUT, PATCH, DELETE and HEAD functions, plus a general `http` function that takes
  custom headers and also supports OPTIONS
- Response headers as `jsonb`, ready to query
- Binary downloads as `bytea`
- Connections reused within a database session, so repeated requests to a server are faster
- HTTPS with certificate checks that cannot be turned off
- Requests that stop when you cancel the query
- A time limit on every request and a size limit on every response, 10 MB by default
- No access for ordinary users until you grant it

## When to use it

It suits small, occasional requests: looking up a value from an API, notifying another service,
or loading a modest file into a table.

It is a poor fit for slow services, large downloads or many requests in one query. Each request
runs inside your transaction, one at a time, and the session waits for the answer. Rolling back
the transaction does not undo a request that was already sent. For that kind of work, write jobs
to a table and let a separate worker make the requests.

## Installation

### In a Dockerfile

Each [release](https://github.com/alizufan/pgsql-rust-http/releases) has packages for PostgreSQL
16 to 19 on amd64 and arm64. They work with the official Debian-based `postgres` images, but not
with the `alpine` ones.

```dockerfile
FROM postgres:19

ARG TARGETARCH
ARG HTTP_RUST_VERSION=0.1.0
ADD https://github.com/alizufan/pgsql-rust-http/releases/download/v${HTTP_RUST_VERSION}/http_rust-${HTTP_RUST_VERSION}-pg${PG_MAJOR}-linux-${TARGETARCH}.tar.gz /tmp/http_rust.tar.gz
RUN tar -xzf /tmp/http_rust.tar.gz -C / && rm /tmp/http_rust.tar.gz
```

Then run `CREATE EXTENSION http_rust;` as a superuser in each database that needs it. To do that
automatically in a new database cluster, add this line:

```dockerfile
RUN echo 'CREATE EXTENSION http_rust;' > /docker-entrypoint-initdb.d/http_rust.sql
```

`SHA256SUMS` in each release lists the checksums, for use with `ADD --checksum=sha256:...`.

### From source

You need Rust, a C compiler, libclang, and PostgreSQL 16 to 19 with its server headers.

```sh
cargo install cargo-pgrx --version 0.20.1 --locked
cargo pgrx init --pg19 "$(which pg_config)"
cargo pgrx install --release
```

The last command needs write access to PostgreSQL's extension directories. For another version,
change `--pg19`, and add for example `--no-default-features --features pg16` to the install
command. Then, as a superuser, run `CREATE EXTENSION http_rust;` in each database that needs it.

## Functions

| Function | Notes |
| --- | --- |
| `http(method, uri, headers jsonb, content, content_type)` | The last three arguments are optional. |
| `http_get(uri)` | |
| `http_get_bytea(uri)` | Returns `content` as `bytea`, for binary files. |
| `http_post(uri, content, content_type)` | |
| `http_put(uri, content, content_type)` | |
| `http_patch(uri, content, content_type)` | |
| `http_delete(uri)` | |
| `http_head(uri)` | |
| `urlencode(string)` | Encodes text for a query string or form body. A space becomes `+`. |

Arguments are `text` unless shown otherwise. Every `http` function returns one row:

| Column | Type | Notes |
| --- | --- | --- |
| `status` | `integer` | Statuses such as 404 and 500 are returned, not raised as errors. |
| `content_type` | `text` | NULL if the server sent none. |
| `headers` | `jsonb` | Names are lower case. A repeated header, such as `set-cookie`, becomes an array. |
| `content` | `text` | `bytea` for `http_get_bytea`. |

Request headers are a JSON object with string values. The `content_type` argument replaces a
`Content-Type` header:

```sql
SELECT status, content::jsonb
FROM http('POST', 'https://api.example.com/items',
          '{"Authorization": "Bearer abc"}', '{"name": "test"}', 'application/json');

SELECT * FROM http_get('https://example.com/search?q=' || urlencode('cats & dogs'));
```

## Settings

Change these with `SET`. A change applies to the next request.

| Setting | Default | Meaning |
| --- | --- | --- |
| `http_rust.timeout_ms` | `5000` | Time limit for a whole request, from 1 ms to 1 hour. |
| `http_rust.max_body_mb` | `10MB` | Largest response body accepted, from 1 to 500 MB. Only superusers can change it. |
| `http_rust.user_agent` | `http_rust/<version>` | `User-Agent` header. An empty string sends none. A `User-Agent` in the `headers` argument wins over this setting. |

```sql
SET http_rust.user_agent = 'my-app/2.0';
```

`http_rust.max_body_mb` is limited to superusers because a session holds the whole body in memory,
so a high value lets one query use a lot of it. A superuser can raise it for one role:

```sql
ALTER ROLE my_role SET http_rust.max_body_mb = '50MB';
```

Until the extension's library is loaded, `SHOW` reports the settings as unknown. The first call
to one of its functions loads it, as does `LOAD 'http_rust'`.

## Connection reuse

Each database session keeps its HTTP connections open and reuses them, which saves a TCP and TLS
handshake on repeated requests to the same server. A session keeps up to 10 idle connections, 3
per server, and does not reuse one that has been idle for more than 15 seconds. Sessions do not
share connections.

A request is never sent twice. If the server closes a connection just as a request goes out, the
function raises an error instead of retrying, because the server may already have acted on it.

## Canceling a request

Canceling a query, with Ctrl+C in `psql` or `pg_cancel_backend()`, stops a request in progress
within about 50 ms. So do `statement_timeout` and `pg_terminate_backend()`. This closes all of the
session's open HTTP connections. The next request opens a new one.

A cancel cannot undo a request that the server has already received.

## Limits

- A response body can be at most `http_rust.max_body_mb`, measured after decompression.
- The functions that return `text` raise an error if the body is not UTF-8 or contains a zero
  byte. Use `http_get_bytea` for such data. The database encoding should be UTF-8.
- The transaction stays open during a request. Keep `http_rust.timeout_ms` low.
- Up to 10 redirects are followed.
- Proxy variables such as `HTTPS_PROXY` in the database server's environment are used.

## Security

Requests come from the database server, so they can reach its internal network. After
`CREATE EXTENSION`, only the owner and superusers can call the `http` functions. Grant access to
each role that needs it:

```sql
GRANT EXECUTE ON FUNCTION http_get(text) TO my_role;
```

TLS certificates are always verified, against the root certificates built into the extension.

## Development

After the setup in [Installation](#installation), run the tests with:

```sh
cargo pgrx test pg19
```

Run them as a normal user, with `USER` set and port 18099 free. They start their own temporary
PostgreSQL server and a small HTTP server, so they need no internet access.

| File | Contents |
| --- | --- |
| `src/lib.rs` | The extension and its tests |
| `src/test_server.rs` | The HTTP server used by the tests |
| `http_rust.control` | Extension metadata for PostgreSQL |
| `Dockerfile.package` | Tests and packages the extension for one PostgreSQL version |
| `.github/workflows/release.yml` | Publishes a release |

### Publishing a release

1. Set `version` in `Cargo.toml`, run `cargo check` to update `Cargo.lock`, and commit both.
2. Push a tag with the same version: `git tag v0.1.0 && git push origin v0.1.0`.

GitHub Actions then runs the tests on every supported PostgreSQL version and publishes the
packages. If any of them fails, nothing is published. To try the build without publishing, start
the Release workflow by hand from the Actions tab.

## License

[MIT](LICENSE)
