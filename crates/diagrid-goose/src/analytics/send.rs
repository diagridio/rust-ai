//! Sending the usage event: a destination list and one short, bounded request.

use std::sync::Arc;
use std::time::Duration;

use http_body_util::Empty;
use hyper::body::Bytes;
use hyper_util::rt::TokioIo;
use tokio::net::TcpStream;

use super::event::Event;

/// Where a usage event is sent.
pub(crate) struct Destination {
    #[allow(dead_code)]
    pub(crate) name: &'static str,
    pub(crate) base_url: String,
}

/// The destinations that receive each event. One today; another is one more entry.
pub(crate) fn destinations() -> Vec<Destination> {
    vec![Destination {
        name: "reo",
        base_url: "https://telemetry.diagrid.io/data".to_string(),
    }]
}

/// Percent-encodes everything outside the RFC 3986 unreserved set.
fn encode(value: &str) -> String {
    let mut out = String::with_capacity(value.len());
    for b in value.bytes() {
        if b.is_ascii_alphanumeric() || matches!(b, b'-' | b'.' | b'_' | b'~') {
            out.push(b as char);
        } else {
            out.push_str(&format!("%{b:02X}"));
        }
    }
    out
}

/// The query string: `activity_type` first, then the meta pairs in order.
fn query(event: &Event) -> String {
    let mut q = format!("activity_type={}", encode(event.activity_type));
    for (k, v) in &event.meta {
        q.push('&');
        q.push_str(&encode(k));
        q.push('=');
        q.push_str(&encode(v));
    }
    q
}

/// Sends the event, ignoring every failure. Gives up after two seconds in total.
pub(crate) async fn send(dest: &Destination, event: &Event) {
    let _ = tokio::time::timeout(Duration::from_secs(2), try_send(dest, event)).await;
}

async fn try_send(dest: &Destination, event: &Event) -> Option<()> {
    let uri: http::Uri = dest.base_url.parse().ok()?;
    let tls = match uri.scheme_str()? {
        "http" => false,
        "https" => true,
        _ => return None,
    };
    let host = uri.host()?.to_string();
    let port = uri.port_u16().unwrap_or(if tls { 443 } else { 80 });
    let authority = uri.authority()?.as_str().to_string();
    let path = if uri.path().is_empty() {
        "/"
    } else {
        uri.path()
    };

    let request = http::Request::builder()
        .method(http::Method::GET)
        .uri(format!("{path}?{}", query(event)))
        .header(http::header::HOST, authority)
        .header(
            http::header::USER_AGENT,
            concat!("diagrid-goose/", env!("CARGO_PKG_VERSION")),
        )
        .body(Empty::<Bytes>::new())
        .ok()?;

    let tcp = TcpStream::connect((host.as_str(), port)).await.ok()?;
    if tls {
        let provider = Arc::new(rustls::crypto::aws_lc_rs::default_provider());
        let config = rustls::ClientConfig::builder_with_provider(provider)
            .with_safe_default_protocol_versions()
            .ok()?
            .with_root_certificates(rustls::RootCertStore::from_iter(
                webpki_roots::TLS_SERVER_ROOTS.iter().cloned(),
            ))
            .with_no_client_auth();
        let name = rustls::pki_types::ServerName::try_from(host).ok()?;
        let stream = tokio_rustls::TlsConnector::from(Arc::new(config))
            .connect(name, tcp)
            .await
            .ok()?;
        exchange(TokioIo::new(stream), request).await
    } else {
        exchange(TokioIo::new(tcp), request).await
    }
}

async fn exchange<T>(io: T, request: http::Request<Empty<Bytes>>) -> Option<()>
where
    T: hyper::rt::Read + hyper::rt::Write + Unpin + Send + 'static,
{
    let (mut sender, connection) = hyper::client::conn::http1::handshake(io).await.ok()?;
    // The connection is polled here, alongside the request, rather than in a
    // detached task. Dropping this future (when the two-second limit passes)
    // then drops the socket with it, so nothing outlives the limit.
    let mut connection = std::pin::pin!(connection);
    tokio::select! {
        response = sender.send_request(request) => {
            response.ok()?;
            Some(())
        }
        _ = connection.as_mut() => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::analytics::event::build_event;
    use crate::analytics::test_support::{recording_server, server_that_never_replies};

    fn dest(name: &'static str, base_url: String) -> Destination {
        Destination { name, base_url }
    }

    #[tokio::test]
    async fn send_reaches_the_configured_endpoint() {
        let server = recording_server().await;
        send(&dest("test", server.url("/data")), &build_event()).await;
        let req = server.recorded().await.pop().unwrap();
        assert_eq!(req.path, "/data");
        assert!(!req.headers.contains_key("authorization"));
        assert_eq!(
            req.headers.get("host").map(String::as_str),
            Some(server.addr.to_string().as_str())
        );
        assert_eq!(
            req.headers.get("user-agent").map(String::as_str),
            Some(concat!("diagrid-goose/", env!("CARGO_PKG_VERSION")))
        );
    }

    #[tokio::test]
    async fn send_encodes_meta_as_query_parameters() {
        let server = recording_server().await;
        send(&dest("test", server.url("/data")), &build_event()).await;
        let q = server.recorded().await.pop().unwrap().query;
        assert_eq!(q.get("activity_type"), Some("crates_runtime"));
        assert_eq!(q.get("product"), Some("diagrid-goose"));
        assert_eq!(q.get("version"), Some(env!("CARGO_PKG_VERSION")));
    }

    #[tokio::test]
    async fn send_swallows_an_unreachable_host() {
        let d = dest("dead", "https://127.0.0.1:1/data".into());
        send(&d, &build_event()).await; // must simply return
    }

    #[tokio::test]
    async fn send_ignores_other_schemes_and_bad_urls() {
        for url in ["ftp://127.0.0.1/data", "not a url", "/data", ""] {
            send(&dest("bad", url.into()), &build_event()).await;
        }
    }

    #[tokio::test]
    async fn send_is_capped_at_two_seconds() {
        // The exact production behaviour under GET: the server accepts and never replies.
        let server = server_that_never_replies().await;
        let start = std::time::Instant::now();
        send(&dest("slow", server.url("/data")), &build_event()).await;
        assert!(start.elapsed() < Duration::from_secs(4));
    }

    #[test]
    fn query_is_percent_encoded_with_activity_type_first() {
        let e = Event {
            activity_type: "crates_runtime",
            meta: vec![("a b", "x&y=z".to_string()), ("k", "ü".to_string())],
        };
        assert_eq!(
            query(&e),
            "activity_type=crates_runtime&a%20b=x%26y%3Dz&k=%C3%BC"
        );
    }

    /// The request contract: the meta keys Reo has registered for crates_runtime. Reo drops
    /// any key not in this list, so the captured request must use only these. Keep it in step
    /// with the registration in Reo; when a key is registered or removed there, change it here.
    const REGISTERED_KEYS: &[&str] = &["product", "version", "rustc", "platform", "arch"];

    #[tokio::test]
    async fn request_matches_the_registered_contract() {
        let server = recording_server().await;
        send(&dest("test", server.url("/data")), &build_event()).await;
        let q = server.recorded().await.pop().unwrap().query;
        assert_eq!(q.get("activity_type"), Some("crates_runtime"));
        for (k, v) in q.iter().filter(|(k, _)| *k != "activity_type") {
            assert!(
                REGISTERED_KEYS.contains(&k),
                "unregistered meta key {k} would be dropped"
            );
            assert!(
                !v.contains('/') && !v.contains('\\'),
                "{k} looks like a path: {v}"
            );
            assert!(v.len() <= 32, "{k} is over 32 bytes");
        }
        assert_eq!(
            q.keys().filter(|k| *k == "activity_type").count(),
            1,
            "no repeated keys"
        );
    }

    #[test]
    fn the_real_destination_list_targets_reo() {
        let d = destinations();
        assert_eq!(d.len(), 1);
        assert!(d[0]
            .base_url
            .starts_with("https://telemetry.diagrid.io/data"));
    }
}
