//! HTTP shared by the exchange adapters: one client, errors that say why, and retries of reads.
use anyhow::Context;
use once_cell::sync::Lazy;
use reqwest::{Client, Method, Response, StatusCode};
use std::time::{Duration, Instant};

const MAX_ATTEMPTS: u32 = 3;
/// A longer `Retry-After` is reported instead of waited for: a live run must not stand still.
const MAX_WAIT: Duration = Duration::from_secs(10);
/// No API read starts again later than this. File downloads have no such limit.
const API_BUDGET: Duration = Duration::from_secs(35);
const MAX_BODY_CHARS: usize = 500;

/// Reusing connections saves a TLS handshake per request. The idle limit is far below the
/// keep-alive of the exchanges, so an order does not meet a connection that is just closing.
/// reqwest's own retries are off: only `Retry` repeats a request, and never an order.
static CLIENT: Lazy<Client> = Lazy::new(|| {
    Client::builder()
        .connect_timeout(Duration::from_secs(10))
        .read_timeout(Duration::from_secs(30))
        .pool_idle_timeout(Duration::from_secs(15))
        .retry(reqwest::retry::never())
        .build()
        .expect("HTTP client")
});

/// A reply other than success. Holds no query, header or request body, which carry signatures.
#[derive(Debug, thiserror::Error)]
#[error("HTTP status: {status} from {method} {url}{}: {body}",
    .retry_after.map(|t| format!(" (retry after {} s)", t.as_secs())).unwrap_or_default())]
pub struct HttpError {
    pub status: StatusCode,
    pub method: Method,
    pub url: String,
    pub retry_after: Option<Duration>,
    /// What the exchange answered, shortened.
    pub body: String,
}

fn without_query(url: &str) -> String {
    url.split('?').next().unwrap_or_default().to_string()
}

/// The HTTP status behind `error`, if a server answered.
pub fn http_status(error: &anyhow::Error) -> Option<StatusCode> {
    error.downcast_ref::<HttpError>().map(|e| e.status)
}

/// The exchange asks to stop sending. Going on can lead to a ban.
pub fn is_rate_limited(error: &anyhow::Error) -> bool {
    http_status(error).is_some_and(|s| matches!(s.as_u16(), 418 | 429))
}

/// Seconds, or an HTTP date. A date that has passed means now.
fn parse_retry_after(value: &str) -> Option<Duration> {
    if let Ok(seconds) = value.parse() {
        return Some(Duration::from_secs(seconds));
    }
    let until = chrono::DateTime::parse_from_rfc2822(value).ok()?;
    Some((until.to_utc() - chrono::Utc::now()).to_std().unwrap_or_default())
}

/// Send once. Any status but 200 is an `HttpError`. For files (`any_2xx`) a proxy may answer 203.
async fn send(
    method: Method,
    url: &str,
    headers: &[(&str, &str)],
    body: &str,
    timeout: Option<Duration>,
    any_2xx: bool,
) -> anyhow::Result<Response> {
    let mut request = CLIENT.request(method.clone(), url);
    if let Some(timeout) = timeout {
        request = request.timeout(timeout);
    }
    for (key, value) in headers {
        request = request.header(*key, *value);
    }
    if !body.is_empty() {
        request = request.body(body.to_string());
    }
    let response = request
        .header("User-Agent", "Mozilla/5.0")
        .header("Accept", "text/html")
        .send()
        .await
        .map_err(reqwest::Error::without_url)
        .with_context(|| format!("no response to {method} {}", without_query(url)))?;

    let status = response.status();
    if status == StatusCode::OK || any_2xx && status.is_success() {
        return Ok(response);
    }
    let retry_after = response
        .headers()
        .get("retry-after")
        .and_then(|v| parse_retry_after(v.to_str().ok()?.trim()));
    let body = response.text().await.unwrap_or_default();
    let error = HttpError {
        status,
        method,
        url: without_query(url),
        retry_after,
        body: body.trim().chars().take(MAX_BODY_CHARS).collect(),
    };
    log::warn!("{error}");
    Err(error.into())
}

/// Decides whether to repeat a read. Never use it for a request that changes something.
struct Retry {
    attempt: u32,
    started: Instant,
    budget: Option<Duration>,
}

impl Retry {
    fn new(budget: Option<Duration>) -> Self {
        Self { attempt: 1, started: Instant::now(), budget }
    }

    /// How long to wait before the next attempt. None: give up.
    fn delay(&self, error: &anyhow::Error) -> Option<Duration> {
        if MAX_ATTEMPTS <= self.attempt {
            return None;
        }
        let mut delay = Duration::from_millis(500 << (self.attempt - 1));
        if let Some(e) = error.downcast_ref::<HttpError>() {
            if !(e.status == StatusCode::TOO_MANY_REQUESTS || e.status.is_server_error()) {
                return None;
            }
            delay = delay.max(e.retry_after.unwrap_or_default());
        } else if error.downcast_ref::<reqwest::Error>().is_none_or(|e| e.is_builder()) {
            return None;
        }
        let late = self.budget.is_some_and(|budget| budget < self.started.elapsed() + delay);
        (delay <= MAX_WAIT && !late).then_some(delay)
    }

    /// Wait and return true if the request should be sent again.
    async fn again(&mut self, error: &anyhow::Error) -> bool {
        let Some(delay) = self.delay(error) else { return false };
        log::warn!("try again in {delay:?}: {error:#}");
        tokio::time::sleep(delay).await;
        self.attempt += 1;
        true
    }
}

/// Send exactly once and return the body. For orders and signed requests.
pub async fn do_rest_request(
    method: Method,
    url: &str,
    headers: Vec<(&str, &str)>,
    body: &str,
) -> anyhow::Result<String> {
    request_text(method, url, &headers, body).await
}

async fn request_text(method: Method, url: &str, headers: &[(&str, &str)], body: &str) -> anyhow::Result<String> {
    send(method, url, headers, body, Some(Duration::from_secs(30)), false)
        .await?
        .text()
        .await
        .map_err(reqwest::Error::without_url)
        .with_context(|| format!("response of {} broke off", without_query(url)))
}

/// Like `do_rest_request` for a request that only reads: temporary failures are tried again.
pub async fn do_rest_read(
    method: Method,
    url: &str,
    headers: Vec<(&str, &str)>,
    body: &str,
) -> anyhow::Result<String> {
    let mut retry = Retry::new(Some(API_BUDGET));
    loop {
        match request_text(method.clone(), url, &headers, body).await {
            Err(e) if retry.again(&e).await => continue,
            result => return result,
        }
    }
}

/// Whether the server has the file. Only 404 means no. Anything else is an error, because a
/// busy server says nothing about the file.
pub async fn check_exist(url: &str) -> anyhow::Result<bool> {
    let mut retry = Retry::new(Some(API_BUDGET));
    loop {
        match send(Method::HEAD, url, &[], "", Some(Duration::from_secs(30)), true).await {
            Ok(_) => return Ok(true),
            Err(e) if http_status(&e) == Some(StatusCode::NOT_FOUND) => return Ok(false),
            Err(e) if retry.again(&e).await => continue,
            Err(e) => return Err(e),
        }
    }
}

/// Download a file, from the beginning again after a temporary failure. `progress` gets the
/// bytes so far and the size (0: unknown). A stalled transfer fails after 30 seconds.
pub async fn download_file<F>(
    url: &str,
    dir: &std::path::Path,
    mut progress: F,
) -> anyhow::Result<std::path::PathBuf>
where
    F: FnMut(i64, i64),
{
    let mut retry = Retry::new(None);
    loop {
        match download_once(url, dir, &mut progress).await {
            Err(e) if retry.again(&e).await => continue,
            result => return result,
        }
    }
}

async fn download_once<F>(
    url: &str,
    dir: &std::path::Path,
    progress: &mut F,
) -> anyhow::Result<std::path::PathBuf>
where
    F: FnMut(i64, i64),
{
    use tokio::io::AsyncWriteExt;

    let mut response = send(Method::GET, url, &[], "", None, true).await?;
    let size = response.content_length().unwrap_or_default() as i64;
    let name = response
        .url()
        .path_segments()
        .and_then(|mut segments| segments.next_back())
        .filter(|name| !name.is_empty())
        .unwrap_or("tmp.bin");
    let path = dir.join(name);
    let mut file = tokio::io::BufWriter::with_capacity(8 * 1024 * 1024, tokio::fs::File::create(&path).await?);
    let (mut count, mut shown) = (0, 0);
    while let Some(chunk) = response
        .chunk()
        .await
        .map_err(reqwest::Error::without_url)
        .with_context(|| format!("download of {} broke off", without_query(url)))?
    {
        file.write_all(&chunk).await?;
        count += chunk.len() as i64;
        if size / 100 < count - shown {
            progress(count, size);
            shown = count;
        }
    }
    file.flush().await?;
    Ok(path)
}

/// A local server that gives its answers in order and remembers what it was asked.
#[cfg(test)]
pub(crate) mod mock {
    use std::io::{Read, Write};
    use std::sync::{Arc, Mutex};

    pub struct Server {
        pub url: String,
        pub requests: Arc<Mutex<Vec<String>>>,
    }

    /// Each answer is the whole reply. The last one is repeated. "" never answers.
    pub fn serve(answers: Vec<String>) -> Server {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        let requests = Arc::new(Mutex::new(Vec::new()));
        let seen = requests.clone();
        std::thread::spawn(move || {
            for stream in listener.incoming() {
                let mut stream = stream.unwrap();
                let mut buffer = [0; 4096];
                let n = stream.read(&mut buffer).unwrap_or(0);
                let mut seen = seen.lock().unwrap();
                seen.push(String::from_utf8_lossy(&buffer[..n]).into_owned());
                let _ = stream.write_all(answers[(seen.len() - 1).min(answers.len() - 1)].as_bytes());
            }
        });
        Server { url, requests }
    }

    pub fn reply(status: u16, headers: &str, body: &str) -> String {
        format!("HTTP/1.1 {status} X\r\nContent-Length: {}\r\nConnection: close\r\n{headers}\r\n{body}", body.len())
    }

    impl Server {
        pub fn count(&self) -> usize {
            self.requests.lock().unwrap().len()
        }
    }
}

#[cfg(test)]
mod tests {
    use super::mock::{reply, serve};
    use super::*;
    use crate::net::{rest_delete, rest_get, rest_post, rest_put, rest_query};

    #[tokio::test]
    async fn public_reads_survive_temporary_failures() {
        for bad in [reply(500, "", ""), reply(429, "Retry-After: 0\r\n", ""), String::new(),
            "HTTP/1.1 200 X\r\nContent-Length: 9\r\n\r\nhalf".to_string()] {
            let server = serve(vec![bad.clone(), reply(200, "", "done")]);
            assert_eq!(rest_get(&server.url, "/x", vec![], None, None).await.unwrap(), "done", "{bad}");
            assert_eq!(server.count(), 2);
        }
        let server = serve(vec![reply(503, "", ""), reply(200, "", "done")]);
        assert_eq!(rest_query(&server.url, "/info", vec![], "{}").await.unwrap(), "done");
        let server = serve(vec![reply(502, "", "down")]);
        assert!(rest_get(&server.url, "/x", vec![], None, None).await.is_err());
        assert_eq!(server.count(), MAX_ATTEMPTS as usize);
    }

    #[tokio::test]
    async fn orders_and_signed_reads_are_sent_once() {
        for answer in [reply(500, "", ""), reply(429, "Retry-After: 0\r\n", ""), String::new()] {
            let server = serve(vec![answer]);
            let url = server.url.as_str();
            assert!(rest_post(url, "/order", vec![], "size=1").await.is_err());
            assert!(rest_put(url, "/order", vec![], "size=1").await.is_err());
            assert!(rest_delete(url, "/order", vec![], "id=1").await.is_err());
            // Its signature would be too old for a second attempt.
            assert!(rest_get(url, "/order", vec![("KEY", "k")], Some("id=1"), None).await.is_err());
            assert_eq!(server.count(), 4);
        }
    }

    #[tokio::test]
    async fn errors_tell_the_reason_and_hide_the_request() {
        let server = serve(vec![reply(401, "", r#"{"code":-2015,"msg":"Invalid API-key"}"#)]);
        let get = rest_get(&server.url, "/a", vec![("KEY", "mykey")], Some("q=1&signature=abc"), None).await.unwrap_err();
        let post = rest_post(&server.url, "/a", vec![("KEY", "mykey")], "q=1&signature=abc").await.unwrap_err();
        // Nobody listens here, so there is no answer at all.
        let none = rest_get("http://127.0.0.1:1", "/a", vec![("KEY", "mykey")], Some("signature=abc"), None).await.unwrap_err();
        for error in [&get, &post, &none] {
            for text in [format!("{error:#}"), format!("{error:?}")] {
                assert!(!text.contains("signature") && !text.contains("mykey"), "{text}");
                assert!(text.contains("/a"), "{text}");
            }
        }
        for error in [&get, &post] {
            let text = format!("{error:#}");
            assert!(text.contains("status: 401") && text.contains("Invalid API-key"), "{text}");
        }
        assert_eq!(http_status(&none), None);
    }

    #[tokio::test]
    async fn long_waits_and_bans_are_reported_at_once() {
        for status in [429, 418] {
            let server = serve(vec![reply(status, "Retry-After: 120\r\n", "slow down")]);
            let error = rest_get(&server.url, "/x", vec![], None, None).await.unwrap_err();
            assert!(is_rate_limited(&error) && error.to_string().contains("retry after 120 s"), "{error}");
            assert_eq!(server.count(), 1);
        }
    }

    #[tokio::test]
    async fn retry_after_can_be_a_date() {
        let header = |seconds| {
            let until = chrono::Utc::now() + chrono::Duration::seconds(seconds);
            format!("Retry-After: {}\r\n", until.format("%a, %d %b %Y %H:%M:%S GMT"))
        };
        let server = serve(vec![reply(429, &header(120), "")]);
        let error = rest_get(&server.url, "/x", vec![], None, None).await.unwrap_err();
        let wait = error.downcast_ref::<HttpError>().unwrap().retry_after.unwrap();
        assert!((100..=120).contains(&wait.as_secs()), "{wait:?}");
        assert_eq!(server.count(), 1);
        let server = serve(vec![reply(429, &header(-120), ""), reply(200, "", "done")]);
        assert_eq!(rest_get(&server.url, "/x", vec![], None, None).await.unwrap(), "done");
        assert_eq!(parse_retry_after("soon"), None);
    }

    #[tokio::test]
    async fn only_404_means_the_file_is_missing() {
        let server = serve(vec!["HTTP/1.1 200 X\r\nConnection: close\r\n\r\n".into()]);
        assert!(check_exist(&server.url).await.unwrap());
        let server = serve(vec![reply(404, "", "")]);
        assert!(!check_exist(&server.url).await.unwrap());
        assert_eq!(server.count(), 1);
        let server = serve(vec![reply(503, "", ""), reply(404, "", "")]);
        assert!(!check_exist(&server.url).await.unwrap());
        for status in [403, 500] {
            assert!(check_exist(&serve(vec![reply(status, "", "")]).url).await.is_err());
        }
    }

    #[tokio::test]
    async fn a_broken_download_starts_over() {
        let dir = tempfile::tempdir().unwrap();
        let cut = "HTTP/1.1 200 X\r\nContent-Length: 9\r\nConnection: close\r\n\r\nhalf".to_string();
        let server = serve(vec![cut, reply(203, "", "whole")]);
        let file = download_file(&format!("{}/day.csv", server.url), dir.path(), |_, _| {}).await.unwrap();
        assert_eq!(file.file_name().unwrap(), "day.csv");
        assert_eq!(std::fs::read_to_string(file).unwrap(), "whole");
        let error = download_file(&serve(vec![reply(404, "", "")]).url, dir.path(), |_, _| {}).await.unwrap_err();
        assert_eq!(http_status(&error), Some(StatusCode::NOT_FOUND));
    }
}
