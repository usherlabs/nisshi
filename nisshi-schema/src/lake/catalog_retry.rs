// Copyright (c) Solace Corporation
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//! Retries of the calls to the Iceberg REST catalog that fail for a reason that a later call does not share:
//! a dropped connection, a 5xx status, a 429. The object store writes are retried by opendal's retry layer;
//! the catalog's REST client does not retry.

use std::{collections::HashMap, future::Future, sync::Arc, time::Duration};

use async_trait::async_trait;
use iceberg::{
    Catalog, Error, ErrorKind, Namespace, NamespaceIdent, Result, TableCommit, TableCreation,
    TableIdent, table::Table,
};
use tracing::warn;

/// The calls of one operation: the first and the retries.
const ATTEMPTS: u32 = 4;

/// The wait before the first retry. It doubles for each retry, up to [`CAP`]: 200 ms, 400 ms, 800 ms.
/// A dropped connection is replaced by the next call, so the first retry usually succeeds, and a catalog
/// that is down costs a produce 1.4 s of waiting for each operation instead of a minute.
const INITIAL_WAIT: Duration = Duration::from_millis(200);

const CAP: Duration = Duration::from_secs(2);

/// The text that the REST client gives an error from the HTTP library: a connection that failed,
/// was reset or closed, a timeout, a response that ended early.
const TRANSPORT_ERROR: &str = "Failed to execute http request";

/// The text of a response with a status that the client has no meaning for. The status is in its context.
const UNEXPECTED_STATUS: &str = "Received response with unexpected status code";

/// Whether `error` is a failure of the connection or of the server, which a later call may not have.
///
/// A transport error, a 5xx status, a 429 status, and what the library marks retryable (a commit conflict,
/// a temporary object store error). A commit that the server answered with 500, 502 or 504 says that its
/// state is unknown; it is transient, and the caller must find out whether it was applied before it
/// commits again.
pub(crate) fn is_transient(error: &Error) -> bool {
    if error.retryable() {
        return true;
    }

    if error.kind() != ErrorKind::Unexpected {
        return false;
    }

    let text = error.to_string();

    if error.message() == TRANSPORT_ERROR {
        // A request that could not be built is a fault of the caller, which a second call repeats.
        return !text.contains("builder error");
    }

    if error.message() == UNEXPECTED_STATUS {
        return text.split("status: ").nth(1).is_some_and(|status| {
            status
                .split_whitespace()
                .next()
                .and_then(|code| code.parse::<u16>().ok())
                .is_some_and(|code| code == 429 || (500..600).contains(&code))
        });
    }

    error.message().contains("the commit state is unknown")
}

/// The catalog that the broker calls. It repeats the calls that are safe to repeat, and reports the others.
///
/// - Reads (`namespace_exists`, `get_namespace`, `list_namespaces`, `list_tables`, `table_exists`,
///   `load_table`) change nothing: they are repeated.
/// - `create_namespace` is repeated. If the first call was applied and its response lost, the second answers
///   that the namespace exists, and the broker treats that as it treats a lost race for the namespace: it
///   checks that the namespace exists and goes on.
/// - `create_table` is not repeated (the creation is not cloneable, and a table is created once). A transient
///   failure reaches the client as a retriable error, and its retry creates the table, or finds it.
/// - `update_table`, the commit, is not repeated here, because a failure of unknown outcome must be settled
///   before another commit. The error is marked retryable, which makes the transaction commit again from a
///   fresh load of the table; that load is refused, by the broker's guard, when the table already holds the
///   batch, and the commit's requirement on the table's current snapshot is refused by the catalog when
///   another commit was applied since.
/// - The calls the broker does not make are passed through.
#[derive(Debug)]
pub(crate) struct RetryingCatalog {
    catalog: Arc<dyn Catalog>,
    attempts: u32,
    initial_wait: Duration,
    cap: Duration,
}

impl RetryingCatalog {
    pub(crate) fn new(catalog: Arc<dyn Catalog>) -> Self {
        Self::with_backoff(catalog, ATTEMPTS, INITIAL_WAIT, CAP)
    }

    pub(crate) fn with_backoff(
        catalog: Arc<dyn Catalog>,
        attempts: u32,
        initial_wait: Duration,
        cap: Duration,
    ) -> Self {
        Self {
            catalog,
            attempts,
            initial_wait,
            cap,
        }
    }

    async fn retried<T, F, Fut>(&self, call: &'static str, operation: F) -> Result<T>
    where
        F: Fn() -> Fut,
        Fut: Future<Output = Result<T>>,
    {
        let mut wait = self.initial_wait;
        let mut attempt = 1;

        loop {
            match operation().await {
                Err(error) if attempt < self.attempts && is_transient(&error) => {
                    warn!(call, attempt, wait_ms = wait.as_millis() as u64, %error, "the catalog call failed, trying again");
                    tokio::time::sleep(wait).await;
                    wait = (wait * 2).min(self.cap);
                    attempt += 1;
                }

                result => return result,
            }
        }
    }
}

#[async_trait]
impl Catalog for RetryingCatalog {
    async fn list_namespaces(
        &self,
        parent: Option<&NamespaceIdent>,
    ) -> Result<Vec<NamespaceIdent>> {
        self.retried("list_namespaces", || self.catalog.list_namespaces(parent))
            .await
    }

    async fn create_namespace(
        &self,
        namespace: &NamespaceIdent,
        properties: HashMap<String, String>,
    ) -> Result<Namespace> {
        self.retried("create_namespace", || {
            self.catalog.create_namespace(namespace, properties.clone())
        })
        .await
    }

    async fn get_namespace(&self, namespace: &NamespaceIdent) -> Result<Namespace> {
        self.retried("get_namespace", || self.catalog.get_namespace(namespace))
            .await
    }

    async fn namespace_exists(&self, namespace: &NamespaceIdent) -> Result<bool> {
        self.retried("namespace_exists", || {
            self.catalog.namespace_exists(namespace)
        })
        .await
    }

    async fn update_namespace(
        &self,
        namespace: &NamespaceIdent,
        properties: HashMap<String, String>,
    ) -> Result<()> {
        self.catalog.update_namespace(namespace, properties).await
    }

    async fn drop_namespace(&self, namespace: &NamespaceIdent) -> Result<()> {
        self.catalog.drop_namespace(namespace).await
    }

    async fn list_tables(&self, namespace: &NamespaceIdent) -> Result<Vec<TableIdent>> {
        self.retried("list_tables", || self.catalog.list_tables(namespace))
            .await
    }

    async fn create_table(
        &self,
        namespace: &NamespaceIdent,
        creation: TableCreation,
    ) -> Result<Table> {
        self.catalog.create_table(namespace, creation).await
    }

    async fn load_table(&self, table: &TableIdent) -> Result<Table> {
        self.retried("load_table", || self.catalog.load_table(table))
            .await
    }

    async fn drop_table(&self, table: &TableIdent) -> Result<()> {
        self.catalog.drop_table(table).await
    }

    async fn purge_table(&self, table: &TableIdent) -> Result<()> {
        self.catalog.purge_table(table).await
    }

    async fn table_exists(&self, table: &TableIdent) -> Result<bool> {
        self.retried("table_exists", || self.catalog.table_exists(table))
            .await
    }

    async fn rename_table(&self, src: &TableIdent, dest: &TableIdent) -> Result<()> {
        self.catalog.rename_table(src, dest).await
    }

    async fn register_table(&self, table: &TableIdent, metadata_location: String) -> Result<Table> {
        self.catalog.register_table(table, metadata_location).await
    }

    async fn update_table(&self, commit: TableCommit) -> Result<Table> {
        self.catalog.update_table(commit).await.map_err(|error| {
            if is_transient(&error) {
                warn!(%error, "the catalog commit failed, and whether it was applied is not known");
                error.with_retryable(true)
            } else {
                error
            }
        })
    }
}

#[cfg(test)]
mod tests {
    use std::{
        sync::{
            Mutex,
            atomic::{AtomicUsize, Ordering},
        },
        time::Instant,
    };

    use iceberg::CatalogBuilder as _;
    use iceberg_catalog_rest::{REST_CATALOG_PROP_URI, RestCatalogBuilder};
    use tokio::{
        io::{AsyncReadExt as _, AsyncWriteExt as _},
        net::TcpListener,
    };

    use super::*;

    /// What a catalog server does with one request.
    #[derive(Clone, Copy)]
    enum Reply {
        /// Read the request, and reset the connection.
        Reset,
        /// Read the request, and close the connection without a response.
        Close,
        Status(u16, &'static str),
    }

    /// A catalog server that answers `GET /v1/config` and every other request as `script` says, given the number of
    /// the request among the requests that are not for the config, and its path. Returns the URI, the paths of the
    /// requests with the instant of each, and the number of connections.
    async fn serve(
        script: impl Fn(usize, &str) -> Reply + Send + Sync + 'static,
    ) -> (String, Arc<Mutex<Vec<(String, Instant)>>>) {
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let uri = format!("http://{}", listener.local_addr().expect("address"));
        let requests = Arc::new(Mutex::new(Vec::new()));
        let others = Arc::new(AtomicUsize::new(0));
        let script = Arc::new(script);

        let seen = Arc::clone(&requests);
        _ = tokio::spawn(async move {
            loop {
                let Ok((mut stream, _)) = listener.accept().await else {
                    return;
                };
                let (script, seen, others) =
                    (Arc::clone(&script), Arc::clone(&seen), Arc::clone(&others));

                _ = tokio::spawn(async move {
                    let mut head = vec![0; 8192];
                    let Ok(n) = stream.read(&mut head).await else {
                        return;
                    };
                    let request = String::from_utf8_lossy(&head[..n]).into_owned();
                    let path = request
                        .split_whitespace()
                        .nth(1)
                        .unwrap_or_default()
                        .to_owned();
                    seen.lock()
                        .expect("lock")
                        .push((path.clone(), Instant::now()));

                    let reply = if path == "/v1/config" {
                        Reply::Status(200, r#"{"defaults":{},"overrides":{}}"#)
                    } else {
                        script(others.fetch_add(1, Ordering::SeqCst), &path)
                    };

                    match reply {
                        Reply::Reset => {
                            // A zero linger makes the close send RST, which is what a reset connection is. The
                            // warning is about blocking a thread on drop, which a zero linger does not do.
                            #[allow(deprecated)]
                            let _ = stream.set_linger(Some(Duration::ZERO));
                        }
                        Reply::Close => {}
                        Reply::Status(status, body) => {
                            _ = stream
                                .write_all(
                                    format!(
                                        "HTTP/1.1 {status} X\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                                        body.len()
                                    )
                                    .as_bytes(),
                                )
                                .await;
                        }
                    }
                });
            }
        });

        (uri, requests)
    }

    async fn rest(uri: &str) -> Arc<dyn Catalog> {
        Arc::new(
            RestCatalogBuilder::default()
                .load(
                    "rest",
                    HashMap::from([(REST_CATALOG_PROP_URI.to_owned(), uri.to_owned())]),
                )
                .await
                .expect("catalog"),
        )
    }

    fn retrying(catalog: Arc<dyn Catalog>) -> RetryingCatalog {
        RetryingCatalog::with_backoff(
            catalog,
            4,
            Duration::from_millis(20),
            Duration::from_millis(50),
        )
    }

    fn paths(requests: &Mutex<Vec<(String, Instant)>>, path: &str) -> Vec<Instant> {
        requests
            .lock()
            .expect("lock")
            .iter()
            .filter(|(request, _)| request == path)
            .map(|(_, at)| *at)
            .collect()
    }

    const NAMESPACES: &str = r#"{"namespaces":[["lake"]]}"#;

    #[test]
    fn the_errors_of_the_connection_and_of_the_server_are_transient() {
        let transport = Error::new(ErrorKind::Unexpected, TRANSPORT_ERROR);
        assert!(is_transient(&transport));
        assert!(!is_transient(
            &Error::new(ErrorKind::Unexpected, TRANSPORT_ERROR)
                .with_source(anyhow::anyhow!("builder error"))
        ));

        for status in [
            "429 Too Many Requests",
            "500 Internal Server Error",
            "502 Bad Gateway",
            "503 Service Unavailable",
            "504 Gateway Timeout",
        ] {
            let error =
                Error::new(ErrorKind::Unexpected, UNEXPECTED_STATUS).with_context("status", status);
            assert!(is_transient(&error), "{status}");
        }
        for status in [
            "400 Bad Request",
            "401 Unauthorized",
            "403 Forbidden",
            "404 Not Found",
            "409 Conflict",
            "422 Unprocessable Entity",
        ] {
            let error =
                Error::new(ErrorKind::Unexpected, UNEXPECTED_STATUS).with_context("status", status);
            assert!(!is_transient(&error), "{status}");
        }

        assert!(is_transient(&Error::new(
            ErrorKind::Unexpected,
            "An unknown server-side problem occurred; the commit state is unknown."
        )));
        assert!(is_transient(
            &Error::new(ErrorKind::Unexpected, "x").with_retryable(true)
        ));
        assert!(!is_transient(&Error::new(
            ErrorKind::DataInvalid,
            "bad table"
        )));
        assert!(!is_transient(&Error::new(
            ErrorKind::TableNotFound,
            "no table"
        )));
    }

    /// Errors that the REST client makes of real connections: refused, reset, closed without a response.
    #[tokio::test]
    async fn the_real_errors_of_a_lost_connection_are_transient() {
        let closed = {
            let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
            let uri = format!("http://{}", listener.local_addr().expect("address"));
            drop(listener);
            uri
        };
        let (reset, _) = serve(|_, _| Reply::Reset).await;
        let (closing, _) = serve(|_, _| Reply::Close).await;

        for uri in [closed, reset, closing] {
            let error = rest(&uri)
                .await
                .list_namespaces(None)
                .await
                .expect_err("the call fails");

            assert!(is_transient(&error), "{uri}: {error}");
        }
    }

    #[tokio::test]
    async fn the_statuses_of_the_server_are_transient_and_the_others_are_not() {
        for (status, transient) in [
            (429, true),
            (500, true),
            (502, true),
            (503, true),
            (504, true),
            (400, false),
            (401, false),
            (403, false),
            (409, false),
            (422, false),
        ] {
            let (uri, _) = serve(move |_, _| {
                Reply::Status(status, r#"{"error":{"message":"m","type":"T","code":0}}"#)
            })
            .await;

            let error = rest(&uri)
                .await
                .list_namespaces(None)
                .await
                .expect_err("the call fails");

            assert_eq!(transient, is_transient(&error), "{status}: {error}");
        }
    }

    /// The call is made again, after 20 ms and then 40 ms, and the third call is answered.
    #[tokio::test]
    async fn a_read_is_made_again_until_the_connection_holds() {
        let (uri, requests) = serve(|n, _| {
            if n < 2 {
                Reply::Reset
            } else {
                Reply::Status(200, NAMESPACES)
            }
        })
        .await;

        let namespaces = retrying(rest(&uri).await)
            .list_namespaces(None)
            .await
            .expect("the third call is answered");

        assert_eq!(vec![NamespaceIdent::new("lake".into())], namespaces);

        let at = paths(&requests, "/v1/namespaces");
        assert_eq!(3, at.len());
        assert!(
            at[1] - at[0] >= Duration::from_millis(20),
            "{:?}",
            at[1] - at[0]
        );
        assert!(
            at[2] - at[1] >= Duration::from_millis(40),
            "{:?}",
            at[2] - at[1]
        );
    }

    #[tokio::test]
    async fn a_server_error_and_a_throttled_call_are_made_again() {
        let (uri, requests) = serve(|n, _| match n {
            0 => Reply::Status(503, "{}"),
            1 => Reply::Status(429, "{}"),
            _ => Reply::Status(200, NAMESPACES),
        })
        .await;

        let namespaces = retrying(rest(&uri).await).list_namespaces(None).await;

        assert!(namespaces.is_ok(), "{namespaces:?}");
        assert_eq!(3, paths(&requests, "/v1/namespaces").len());
    }

    /// The attempts are four, and the error that remains is transient, for the client to send the batch again after.
    #[tokio::test]
    async fn a_call_is_made_four_times_at_most_and_the_error_is_transient() {
        let (uri, requests) = serve(|_, _| Reply::Reset).await;

        let error = retrying(rest(&uri).await)
            .list_namespaces(None)
            .await
            .expect_err("every call fails");

        assert!(is_transient(&error), "{error}");
        assert_eq!(4, paths(&requests, "/v1/namespaces").len());
    }

    #[tokio::test]
    async fn an_answer_that_no_second_call_changes_is_not_asked_again() {
        let (uri, requests) = serve(|_, _| {
            Reply::Status(
                404,
                r#"{"error":{"message":"m","type":"NoSuchNamespaceException","code":404}}"#,
            )
        })
        .await;

        let error = retrying(rest(&uri).await)
            .get_namespace(&NamespaceIdent::new("lake".into()))
            .await
            .expect_err("no namespace");

        assert!(!is_transient(&error), "{error}");
        assert_eq!(1, paths(&requests, "/v1/namespaces/lake").len());
    }

    #[tokio::test]
    async fn the_waits_double_up_to_the_cap() {
        let (uri, requests) = serve(|_, _| Reply::Status(503, "{}")).await;

        _ = RetryingCatalog::with_backoff(
            rest(&uri).await,
            5,
            Duration::from_millis(20),
            Duration::from_millis(50),
        )
        .list_namespaces(None)
        .await
        .expect_err("every call fails");

        let at = paths(&requests, "/v1/namespaces");
        let waits = at
            .windows(2)
            .map(|pair| pair[1] - pair[0])
            .collect::<Vec<_>>();
        assert_eq!(4, waits.len());
        for (wait, least) in waits.iter().zip([20, 40, 50, 50]) {
            assert!(*wait >= Duration::from_millis(least), "{waits:?}");
        }
        assert!(waits[3] < Duration::from_millis(500), "{waits:?}");
    }
}
