use std::collections::HashMap;
use std::future::{poll_fn, Future};
use std::pin::{pin, Pin};
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll};
use std::time::Duration;

use bytes::Bytes;
use http::{Request, Response, Uri};
use http_body::{Body as HttpBody, Frame, SizeHint};
use hyper::body::Incoming;
use hyper::client::conn::http2::{Builder, SendRequest};
use hyper_util::client::legacy::connect::{Connected, Connection};
use hyper::rt::Executor;
use hyper_util::rt::TokioTimer;
use tokio::sync::Notify;
use tokio::time::Instant;
use tower::ServiceExt;

use super::Body;
use crate::connect::Connector;
use crate::error::ConnectError;

type H2Sender = SendRequest<UploadBody>;
pub(super) const DEFAULT_CROSSOVER: usize = 32;

#[derive(Clone)]
pub(super) struct Pool {
    inner: Arc<PoolInner>,
}

pub(super) struct Settings {
    pub(super) stream_window: Option<u32>,
    pub(super) connection_window: Option<u32>,
    pub(super) adaptive_window: bool,
    pub(super) max_frame_size: Option<u32>,
    pub(super) max_header_list_size: Option<u32>,
    pub(super) header_table_size: Option<u32>,
    pub(super) max_concurrent_streams: Option<u32>,
    pub(super) keep_alive_interval: Option<Duration>,
    pub(super) keep_alive_timeout: Option<Duration>,
    pub(super) keep_alive_while_idle: bool,
}

impl Settings {
    fn builder(&self, executor: ConnectionExecutor) -> Builder<ConnectionExecutor> {
        let mut builder = Builder::new(executor);
        builder
            .timer(TokioTimer::new())
            // Wait for the peer's initial SETTINGS before reserving streams.
            .initial_max_send_streams(0)
            .initial_stream_window_size(self.stream_window)
            .initial_connection_window_size(self.connection_window)
            .adaptive_window(self.adaptive_window)
            .max_frame_size(self.max_frame_size)
            .header_table_size(self.header_table_size)
            .max_concurrent_streams(self.max_concurrent_streams)
            .keep_alive_interval(self.keep_alive_interval)
            .keep_alive_while_idle(self.keep_alive_while_idle);
        if let Some(size) = self.max_header_list_size {
            builder.max_header_list_size(size);
        }
        if let Some(timeout) = self.keep_alive_timeout {
            builder.keep_alive_timeout(timeout);
        }
        builder
    }
}

// Hyper drives HTTP/2 frames in a separate task. Wake the dispatcher after
// that task runs so it can observe SETTINGS and GOAWAY even without a send.
#[derive(Clone)]
struct ConnectionExecutor(Arc<Notify>);

impl<F> Executor<F> for ConnectionExecutor
where
    F: Future<Output = ()> + Send + 'static,
{
    fn execute(&self, task: F) {
        let wake = self.0.clone();
        tokio::spawn(async move {
            let mut task = pin!(task);
            poll_fn(|cx| {
                let result = task.as_mut().poll(cx);
                wake.notify_one();
                result
            }).await
        });
    }
}

struct PoolInner {
    connector: Connector,
    settings: Settings,
    size: usize,
    crossover: usize,
    idle_timeout: Option<Duration>,
    origins: Mutex<HashMap<Uri, Arc<Origin>>>,
}

#[derive(Default)]
struct Origin {
    state: Mutex<State>,
    changed: Arc<Notify>,
}

#[derive(Default)]
struct State {
    connections: Vec<Entry>,
    connecting: usize,
    last_error: Option<ConnectError>,
}

struct Entry {
    sender: H2Sender,
    info: Arc<Connected>,
    load: Arc<Mutex<Load>>,
}

#[derive(Clone, Copy)]
struct Load {
    active: usize,
    max_streams: usize,
    idle_since: Instant,
}

pub(super) struct Flight {
    load: Arc<Mutex<Load>>,
    changed: Arc<Notify>,
}

impl Drop for Flight {
    fn drop(&mut self) {
        let mut load = self.load.lock().unwrap();
        load.active -= 1;
        if load.active == 0 {
            load.idle_since = Instant::now();
        }
        let has_capacity = load.active < load.max_streams;
        drop(load);
        if has_capacity {
            self.changed.notify_waiters();
        }
    }
}

fn select_connection(loads: impl Iterator<Item = Load>, crossover: usize) -> Option<usize> {
    let mut usable = 0;
    let mut busiest: Option<(usize, usize, Instant)> = None;
    let mut least_busy: Option<(usize, usize, Instant)> = None;

    for (index, load) in loads.enumerate() {
        if load.max_streams == 0 {
            continue;
        }
        usable += 1;
        if load.active >= load.max_streams {
            continue;
        }

        let candidate = (index, load.active, load.idle_since);
        if busiest.is_none_or(|(_, active, idle_since)| {
            (load.active, load.idle_since) > (active, idle_since)
        }) {
            busiest = Some(candidate);
        }
        if least_busy.is_none_or(|(_, active, idle_since)| {
            (load.active, load.idle_since) < (active, idle_since)
        }) {
            least_busy = Some(candidate);
        }
    }

    let selected = if usable <= crossover {
        busiest
    } else {
        least_busy
    };
    selected.map(|(index, _, _)| index)
}

impl Pool {
    pub(super) fn new(
        connector: Connector,
        settings: Settings,
        size: usize,
        crossover: usize,
        idle_timeout: Option<Duration>,
    ) -> Self {
        Self {
            inner: Arc::new(PoolInner {
                connector,
                settings,
                size,
                crossover,
                idle_timeout,
                origins: Mutex::new(HashMap::new()),
            }),
        }
    }

    pub(super) async fn send(
        self,
        mut request: Request<Body>,
    ) -> crate::Result<Response<PoolBody>> {
        let uri = Uri::builder()
            .scheme(request.uri().scheme().expect("absolute request URI").clone())
            .authority(request.uri().authority().expect("request authority").clone())
            .path_and_query("/")
            .build()
            .expect("valid origin");
        let origin = self
            .inner
            .origins
            .lock()
            .unwrap()
            .entry(uri.clone())
            .or_default()
            .clone();

        // An unsent request can move to another connection even with a streaming body.
        for attempt in 0..2 {
            let (mut sender, info, flight) = match self.checkout(&uri, &origin).await {
                Ok(connection) => connection,
                Err(error) => {
                    self.inner.remove_empty_origin(&uri, &origin);
                    return Err(error);
                }
            };
            let outgoing = request.map(|body| UploadBody {
                body,
                _flight: flight.clone(),
            });
            match sender.try_send_request(outgoing).await {
                Ok(mut response) => {
                    info.get_extras(response.extensions_mut());
                    if response.extensions().get::<hyper::upgrade::OnUpgrade>().is_some() {
                        response.extensions_mut().insert(flight);
                        return Ok(response.map(PoolBody::untracked));
                    }
                    return Ok(response.map(|body| PoolBody::tracked(body, flight)));
                }
                Err(mut error) if attempt == 0 && error.message().is_some() => {
                    request = error
                        .take_message()
                        .expect("checked for an unsent request")
                        .map(|upload| upload.body);
                }
                Err(error) => return Err(crate::error::request(error.into_error())),
            }
        }
        unreachable!("the final send attempt always returns")
    }

    async fn checkout(
        &self,
        uri: &Uri,
        origin: &Arc<Origin>,
    ) -> crate::Result<(H2Sender, Arc<Connected>, Arc<Flight>)> {
        let previous_error = origin.state.lock().unwrap().last_error.clone();
        loop {
            let changed = origin.changed.notified();
            {
                let mut state = origin.state.lock().unwrap();
                state.connections.retain(|entry| !entry.sender.is_closed());
                let available = state.connections.len();
                if available == 0 {
                    if let Some(error) = &state.last_error {
                        if !previous_error.as_ref().is_some_and(|previous| error.same_as(previous)) {
                            return Err(crate::error::request(error.clone()));
                        }
                    }
                }

                // Open spare connections in the background. A ready connection
                // can serve the request while the other handshakes are in progress.
                if state.connecting == 0 {
                    let needed = self.inner.size - available;
                    state.connecting = needed;
                    for _ in 0..needed {
                        let inner = self.inner.clone();
                        let uri = uri.clone();
                        let origin = origin.clone();
                        tokio::spawn(async move { inner.connect(uri, origin).await });
                    }
                }

                let loads = state.connections.iter().map(|entry| *entry.load.lock().unwrap());
                if let Some(index) = select_connection(loads, self.inner.crossover) {
                    let entry = &state.connections[index];
                    let mut load = entry.load.lock().unwrap();
                    // A SETTINGS update can reduce capacity during selection.
                    if load.active >= load.max_streams || entry.sender.is_closed() {
                        continue;
                    }
                    load.active += 1;
                    return Ok((
                        entry.sender.clone(),
                        entry.info.clone(),
                        Arc::new(Flight {
                            load: entry.load.clone(),
                            changed: origin.changed.clone(),
                        }),
                    ));
                }
            }
            changed.await;
        }
    }
}

impl PoolInner {
    async fn connect(self: Arc<Self>, uri: Uri, origin: Arc<Origin>) {
        let activity = Arc::new(Notify::new());
        let result = async {
            let io = self.connector.clone().oneshot(uri.clone()).await?;
            let info = Arc::new(io.connected());
            if info.is_proxied() && !info.is_negotiated_h2() {
                return Err("HTTP/2 connection pooling requires an HTTP/2 transport".into());
            }
            let builder = self.settings.builder(ConnectionExecutor(activity.clone()));
            let (sender, connection) = builder.handshake(io).await?;
            Ok::<_, crate::error::BoxError>((sender, info, connection))
        }
        .await;

        let mut state = origin.state.lock().unwrap();
        state.connecting -= 1;
        match result {
            Ok((sender, info, connection)) => {
                state.last_error = None;
                let mut max_streams = connection.current_max_send_streams();
                let load = Arc::new(Mutex::new(Load {
                    active: 0,
                    max_streams,
                    idle_since: Instant::now(),
                }));
                state.connections.push(Entry {
                    sender,
                    info,
                    load: load.clone(),
                });
                let changed = origin.changed.clone();
                let origin = Arc::downgrade(&origin);
                let pool = Arc::downgrade(&self);
                let idle_timeout = self.idle_timeout;
                let uri = uri.clone();
                tokio::spawn(async move {
                    let idle = async {
                        let Some(timeout) = idle_timeout else {
                            return std::future::pending::<()>().await;
                        };
                        // Wait a full idle interval before the first check.
                        let mut deadline = Instant::now() + timeout;
                        loop {
                            tokio::time::sleep_until(deadline).await;
                            let Some(origin) = origin.upgrade() else {
                                break;
                            };
                            let mut state = origin.state.lock().unwrap();
                            let load_state = load.lock().unwrap();
                            if load_state.active == 0 {
                                deadline = load_state.idle_since + timeout;
                                if Instant::now() >= deadline {
                                    state.connections.retain(|entry| !Arc::ptr_eq(&entry.load, &load));
                                    break;
                                }
                            } else {
                                deadline = Instant::now() + timeout.max(Duration::from_millis(1));
                            }
                        }
                    };
                    tokio::pin!(connection, idle);
                    loop {
                        tokio::select! {
                            biased;
                            result = &mut connection => {
                                if let Err(err) = result {
                                    log::debug!("HTTP/2 pooled connection closed: {err}");
                                }
                                break;
                            },
                            () = &mut idle => break,
                            () = activity.notified() => {
                                let reported_limit = connection.current_max_send_streams();
                                if max_streams != reported_limit {
                                    max_streams = reported_limit;
                                    load.lock().unwrap().max_streams = reported_limit;
                                    changed.notify_waiters();
                                }
                            },
                        }
                    }
                    if let Some(origin) = origin.upgrade() {
                        origin.state.lock().unwrap().connections.retain(|entry| {
                            !Arc::ptr_eq(&entry.load, &load)
                        });
                        origin.changed.notify_waiters();
                        if let Some(pool) = pool.upgrade() {
                            pool.remove_empty_origin(&uri, &origin);
                        }
                    }
                });
            }
            Err(error) if state.connecting == 0 && state.connections.is_empty() => {
                state.last_error = Some(ConnectError::new(error));
            }
            Err(_) => {},
        }
        drop(state);
        origin.changed.notify_waiters();
        self.remove_empty_origin(&uri, &origin);
    }

    fn remove_empty_origin(&self, uri: &Uri, origin: &Arc<Origin>) {
        let mut origins = self.origins.lock().unwrap();
        let state = origin.state.lock().unwrap();
        if Arc::strong_count(origin) == 2
            && state.connections.is_empty()
            && state.connecting == 0
            && origins.get(uri).is_some_and(|entry| Arc::ptr_eq(entry, origin))
        {
            origins.remove(uri);
        }
    }
}

// The HTTP/2 dispatcher owns this body until the upload finishes or is
// cancelled. Keep the reservation even if response headers arrive first.
struct UploadBody {
    body: Body,
    _flight: Arc<Flight>,
}

impl HttpBody for UploadBody {
    type Data = Bytes;
    type Error = <Body as HttpBody>::Error;

    fn poll_frame(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Self::Data>, Self::Error>>> {
        Pin::new(&mut self.body).poll_frame(cx)
    }

    fn is_end_stream(&self) -> bool {
        self.body.is_end_stream()
    }

    fn size_hint(&self) -> SizeHint {
        self.body.size_hint()
    }
}

pub(super) struct PoolBody {
    body: Incoming,
    flight: Option<Arc<Flight>>,
}

impl PoolBody {
    pub(super) fn untracked(body: Incoming) -> Self {
        Self { body, flight: None }
    }

    fn tracked(body: Incoming, flight: Arc<Flight>) -> Self {
        let flight = (!body.is_end_stream()).then_some(flight);
        Self { body, flight }
    }
}

impl HttpBody for PoolBody {
    type Data = Bytes;
    type Error = hyper::Error;

    fn poll_frame(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Self::Data>, Self::Error>>> {
        let frame = Pin::new(&mut self.body).poll_frame(cx);
        if self.body.is_end_stream() || matches!(frame, Poll::Ready(None | Some(Err(_)))) {
            self.flight = None;
        }
        frame
    }

    fn is_end_stream(&self) -> bool {
        self.body.is_end_stream()
    }

    fn size_hint(&self) -> SizeHint {
        self.body.size_hint()
    }
}

#[cfg(test)]
mod tests {
    use super::{select_connection, Instant, Load, DEFAULT_CROSSOVER};

    #[test]
    fn selection_switches_at_33_usable_connections() {
        let load = |active, max_streams| Load {
            active,
            max_streams,
            idle_since: Instant::now(),
        };
        let mut connections = vec![load(4, 4); DEFAULT_CROSSOVER];
        connections[4] = load(1, 4);
        connections[7] = load(3, 4);

        // Full connections count toward the crossover but cannot be selected.
        assert_eq!(select_connection(connections.iter().copied(), DEFAULT_CROSSOVER), Some(7));

        // A connection that has not received SETTINGS or has zero capacity does
        // not count as usable.
        connections.push(load(0, 0));
        assert_eq!(select_connection(connections.iter().copied(), DEFAULT_CROSSOVER), Some(7));

        connections[DEFAULT_CROSSOVER] = load(2, 4);
        assert_eq!(select_connection(connections.iter().copied(), DEFAULT_CROSSOVER), Some(4));
        assert_eq!(select_connection(connections.iter().copied(), 0), Some(4));
        assert_eq!(
            select_connection(connections.iter().copied(), connections.len()),
            Some(7)
        );
    }
}
