#![cfg(all(
    not(target_arch = "wasm32"),
    not(feature = "rustls-no-provider"),
    feature = "http2"
))]

use std::convert::Infallible;
use std::time::Duration;

use hyper::server::conn::http2;
use hyper::service::service_fn;
use hyper_util::rt::{TokioExecutor, TokioIo};
use reqwest::{Body, Client};
use tokio::net::TcpListener;
use tokio::sync::{mpsc, oneshot};

enum Event {
    Accepted {
        connection: usize,
        drain: oneshot::Sender<()>,
    },
    Request {
        connection: usize,
        release: oneshot::Sender<()>,
    },
}

async fn pool_server(max_streams: u32) -> (String, mpsc::UnboundedReceiver<Event>) {
    let listener = TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
    let url = format!("http://{}/", listener.local_addr().unwrap());
    let (events, observed) = mpsc::unbounded_channel();

    tokio::spawn(async move {
        let mut next_connection = 0;
        while let Ok((socket, _)) = listener.accept().await {
            let connection = next_connection;
            next_connection += 1;
            let events = events.clone();
            tokio::spawn(async move {
                let (drain, start_draining) = oneshot::channel();
                if events.send(Event::Accepted { connection, drain }).is_err() {
                    return;
                }
                let service = service_fn(move |_| {
                    let events = events.clone();
                    async move {
                        let (release, wait) = oneshot::channel();
                        let _ = events.send(Event::Request {
                            connection,
                            release,
                        });
                        let _ = wait.await;
                        Ok::<_, Infallible>(http::Response::new(Body::from("ok")))
                    }
                });
                let conn = http2::Builder::new(TokioExecutor::new())
                    .max_concurrent_streams(max_streams)
                    .serve_connection(TokioIo::new(socket), service);
                tokio::pin!(conn);
                tokio::select! {
                    _ = &mut conn => {},
                    Ok(()) = start_draining => {
                        conn.as_mut().graceful_shutdown();
                        let _ = conn.await;
                    }
                }
            });
        }
    });

    (url, observed)
}

fn request(client: &Client, url: &str) -> tokio::task::JoinHandle<reqwest::Result<String>> {
    let request = client.get(url);
    tokio::spawn(async move { request.send().await?.text().await })
}

#[tokio::test]
async fn pooled_http2_uses_multiple_connections_and_drains() {
    tokio::time::timeout(Duration::from_secs(5), async {
        let (url, mut events) = pool_server(1).await;
        let client = Client::builder()
            .no_proxy()
            .http2_prior_knowledge()
            .http2_pool_size(2)
            .build()
            .unwrap();

        let first = request(&client, &url);
        let mut drains = std::collections::HashMap::new();
        let mut first_request = None;
        while drains.len() < 2 || first_request.is_none() {
            match events.recv().await.unwrap() {
                Event::Accepted { connection, drain } => {
                    drains.insert(connection, drain);
                }
                Event::Request {
                    connection,
                    release,
                } => {
                    first_request = Some((connection, release));
                }
            }
        }
        let (first_connection, release_first) = first_request.unwrap();
        let other_connection = *drains
            .keys()
            .find(|&&conn| conn != first_connection)
            .unwrap();
        let mut used_other_connection = false;

        // Allow a newly accepted connection to finish setting up while the first
        // response is still outstanding.
        for _ in 0..32 {
            let second = request(&client, &url);
            let Event::Request {
                connection,
                release,
            } = events.recv().await.unwrap()
            else {
                panic!("pool opened more than two connections");
            };
            release.send(()).unwrap();
            assert_eq!(second.await.unwrap().unwrap(), "ok");
            if connection == other_connection {
                used_other_connection = true;
                break;
            }
        }
        assert!(used_other_connection);
        drains.remove(&first_connection).unwrap().send(()).unwrap();

        let mut replacement = None;
        for _ in 0..32 {
            let next = request(&client, &url);
            loop {
                match events.recv().await.unwrap() {
                    Event::Accepted { connection, drain } => {
                        replacement = Some(connection);
                        drains.insert(connection, drain);
                    }
                    Event::Request {
                        connection,
                        release,
                    } => {
                        assert_ne!(connection, first_connection);
                        release.send(()).unwrap();
                        break;
                    }
                }
            }
            assert_eq!(next.await.unwrap().unwrap(), "ok");
            if replacement.is_some() {
                break;
            }
        }
        assert!(replacement.is_some());
        release_first.send(()).unwrap();
        assert_eq!(first.await.unwrap().unwrap(), "ok");
    })
    .await
    .unwrap();
}

async fn next_request(events: &mut mpsc::UnboundedReceiver<Event>) -> (usize, oneshot::Sender<()>) {
    loop {
        if let Event::Request {
            connection,
            release,
        } = events.recv().await.unwrap()
        {
            return (connection, release);
        }
    }
}

#[tokio::test]
async fn small_pool_fills_the_busiest_connection_and_reuses_released_capacity() {
    tokio::time::timeout(Duration::from_secs(5), async {
        let (url, mut events) = pool_server(2).await;
        let client = Client::builder()
            .no_proxy()
            .http2_prior_knowledge()
            .http2_pool_size(2)
            .build()
            .unwrap();

        let first = request(&client, &url);
        let (a, release_first) = next_request(&mut events).await;
        let second = request(&client, &url);
        let (second_connection, release_second) = next_request(&mut events).await;
        assert_eq!(second_connection, a);

        let third = request(&client, &url);
        let (b, release_third) = next_request(&mut events).await;
        assert_ne!(b, a);
        let fourth = request(&client, &url);
        let (fourth_connection, release_fourth) = next_request(&mut events).await;
        assert_eq!(fourth_connection, b);

        let fifth = request(&client, &url);
        tokio::task::yield_now().await;
        release_first.send(()).unwrap();
        assert_eq!(first.await.unwrap().unwrap(), "ok");
        let (fifth_connection, release_fifth) = next_request(&mut events).await;
        assert_eq!(fifth_connection, a);

        release_second.send(()).unwrap();
        release_third.send(()).unwrap();
        release_fourth.send(()).unwrap();
        release_fifth.send(()).unwrap();
        for request in [second, third, fourth, fifth] {
            assert_eq!(request.await.unwrap().unwrap(), "ok");
        }
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn configured_crossover_selects_the_least_busy_connection() {
    tokio::time::timeout(Duration::from_secs(5), async {
        let (url, mut events) = pool_server(3).await;
        let client = Client::builder()
            .no_proxy()
            .http2_prior_knowledge()
            .http2_pool_size(2)
            .http2_pool_crossover(1)
            .build()
            .unwrap();

        let first = request(&client, &url);
        let (busy_connection, release_first) = next_request(&mut events).await;
        let mut other_requests = Vec::new();
        // Four held requests at three streams per connection require both
        // connections to have received the peer's SETTINGS.
        for _ in 0..3 {
            let pending = request(&client, &url);
            let (_, release) = next_request(&mut events).await;
            other_requests.push((pending, release));
        }
        for (pending, release) in other_requests {
            release.send(()).unwrap();
            assert_eq!(pending.await.unwrap().unwrap(), "ok");
        }

        let probe = request(&client, &url);
        let (selected_connection, release_probe) = next_request(&mut events).await;
        assert_ne!(selected_connection, busy_connection);
        release_probe.send(()).unwrap();
        release_first.send(()).unwrap();
        assert_eq!(probe.await.unwrap().unwrap(), "ok");
        assert_eq!(first.await.unwrap().unwrap(), "ok");
    })
    .await
    .unwrap();
}

#[test]
fn multiple_http2_connections_require_http2_only() {
    let error = Client::builder().http2_pool_size(2).build().unwrap_err();
    assert!(error.is_builder());
}

#[tokio::test]
async fn a_failed_pooled_dial_is_a_connect_error() {
    let listener = TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
    let url = format!("http://{}/", listener.local_addr().unwrap());
    drop(listener);

    let client = Client::builder()
        .no_proxy()
        .http2_prior_knowledge()
        .http2_pool_size(2)
        .timeout(Duration::from_secs(2))
        .build()
        .unwrap();
    let error = client.get(url).send().await.unwrap_err();
    assert!(error.is_connect(), "{error:?}");
}
