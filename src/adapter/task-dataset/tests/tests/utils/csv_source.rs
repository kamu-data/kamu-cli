// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use std::sync::{Arc, Mutex};
use std::time::Duration;

use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::Notify;

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// Serves one CSV file over HTTP, and counts its downloads
pub struct CsvSource {
    url: String,
    script: Arc<CsvSourceScript>,
}

#[derive(Default)]
struct CsvSourceScript {
    body: Mutex<String>,
    maybe_etag: Mutex<Option<String>>,
    hang: Mutex<bool>,
    downloads: Mutex<usize>,
    download_started: Notify,
}

impl CsvSource {
    pub async fn start() -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}/data.csv", listener.local_addr().unwrap());
        let script = Arc::new(CsvSourceScript::default());
        tokio::spawn({
            let script = script.clone();
            async move {
                loop {
                    let (connection, _) = listener.accept().await.unwrap();
                    let script = script.clone();
                    tokio::spawn(async move { script.answer(connection).await });
                }
            }
        });
        Self { url, script }
    }

    pub fn url(&self) -> &str {
        &self.url
    }

    /// Without an `ETag` the ingest records no source state
    pub fn publish(&self, rows: &str, maybe_etag: Option<&str>) {
        *self.script.body.lock().unwrap() = format!("city,population\n{rows}");
        *self.script.maybe_etag.lock().unwrap() = maybe_etag.map(ToString::to_string);
    }

    /// Whether downloads start and never end
    pub fn hang(&self, hang: bool) {
        *self.script.hang.lock().unwrap() = hang;
    }

    pub fn downloads(&self) -> usize {
        *self.script.downloads.lock().unwrap()
    }

    pub async fn wait_download_started(&self) {
        tokio::time::timeout(
            Duration::from_secs(5),
            self.script.download_started.notified(),
        )
        .await
        .expect("The download did not start");
    }
}

impl CsvSourceScript {
    async fn answer(&self, mut connection: TcpStream) {
        let mut request = Vec::new();
        while !request.ends_with(b"\r\n\r\n") {
            if connection.read_buf(&mut request).await.unwrap() == 0 {
                return;
            }
        }

        let body = self.body.lock().unwrap().clone();
        let etag = self.maybe_etag.lock().unwrap().clone();
        let hang = *self.hang.lock().unwrap();

        if let Some(etag) = &etag
            && String::from_utf8(request).unwrap().contains(etag)
        {
            let not_modified = b"HTTP/1.1 304 Not Modified\r\nConnection: close\r\n\r\n";
            connection.write_all(not_modified).await.unwrap();
            return;
        }

        *self.downloads.lock().unwrap() += 1;
        let etag_header = etag.map_or_else(String::new, |etag| format!("ETag: {etag}\r\n"));
        let length = body.len() + usize::from(hang);
        let response = format!(
            "HTTP/1.1 200 OK\r\nConnection: close\r\n{etag_header}Content-Length: \
             {length}\r\n\r\n{body}"
        );
        connection.write_all(response.as_bytes()).await.unwrap();
        if hang {
            self.download_started.notify_one();
            // Ends when the client gives up
            let _ = connection.read_u8().await;
        }
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
