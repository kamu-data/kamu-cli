// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use futures::SinkExt;
use headers::Header;
use http::StatusCode;
use internal_error::{ErrorIntoInternal, ResultIntoInternal};
use kamu_core::*;
use serde::Serialize;
use serde::de::DeserializeOwned;
use tokio::net::TcpStream;
use tokio_stream::StreamExt;
use tokio_tungstenite::tungstenite::client::IntoClientRequest;
use tokio_tungstenite::tungstenite::protocol::CloseFrame;
use tokio_tungstenite::tungstenite::protocol::frame::coding::CloseCode;
use tokio_tungstenite::tungstenite::{Error as TungsteniteError, Message};
use tokio_tungstenite::{MaybeTlsStream, WebSocketStream, connect_async};
use url::Url;

use super::WsSmartTransferProtocolClient;
use crate::OdfSmtpVersion;
use crate::smart_protocol::RemoteRequestAccess;
use crate::smart_protocol::error_close::ErrorReplyClose;
use crate::smart_protocol::errors::{PhaseReadError, PhaseWriteError};
use crate::smart_protocol::messages::*;
use crate::smart_protocol::phases::TransferPhase;
use crate::ws_common::{self, ReadMessageError, WriteMessageError};

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

impl WsSmartTransferProtocolClient {
    /// Opens the protocol's web socket at `flow` ("pull" or "push") of the
    /// dataset endpoint. Its host is checked against the addresses of `access`
    /// before the socket resolves it again to connect
    pub(super) async fn connect(
        http_dataset_url: &Url,
        flow: &str,
        access: &RemoteRequestAccess,
    ) -> Result<TungsteniteStream, SyncError> {
        let ws_url = Self::generate_ws_url(http_dataset_url, flow);
        access.addresses.check_host(&ws_url).await.map_err(|e| {
            odf::dataset::UnsupportedProtocolError::refused_address(http_dataset_url, &e)
        })?;

        tracing::debug!(%ws_url, flow, "Connecting smart protocol web socket");

        let mut request = ws_url.into_client_request().int_err()?;
        request.headers_mut().append(
            OdfSmtpVersion::name(),
            http::HeaderValue::from(SMART_TRANSFER_PROTOCOL_VERSION),
        );
        request.headers_mut().extend(access.headers.clone());

        match connect_async(request).await {
            Ok((ws_stream, _)) => Ok(ws_stream),
            Err(e) => {
                tracing::debug!(error = %e, flow, "Failed to connect the web socket");
                Err(map_tungstenite_error(e, http_dataset_url))
            }
        }
    }

    fn generate_ws_url(http_base_url: &Url, additional_path_segment: &str) -> Url {
        let mut url = http_base_url.join(additional_path_segment).unwrap();
        let new_scheme = if url.scheme() == "https" { "wss" } else { "ws" };

        assert!(url.set_scheme(new_scheme).is_ok());

        url
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

pub(super) type TungsteniteStream = WebSocketStream<MaybeTlsStream<TcpStream>>;

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// Closes the socket normally once a flow has ended, so the server sees the
/// client leave rather than lose the connection. Failing to close fails only
/// a flow that succeeded; a failed flow keeps its own error
pub(super) async fn close_after_flow<T>(
    stream: &mut TungsteniteStream,
    flow_result: Result<T, SyncError>,
) -> Result<T, SyncError> {
    let reason = if flow_result.is_ok() {
        "Client flow succeeded"
    } else {
        "Client flow failed"
    };
    let close_result = stream
        .close(Some(CloseFrame {
            code: CloseCode::Normal,
            reason: reason.into(),
        }))
        .await;

    match flow_result {
        Ok(value) => {
            close_result.int_err()?;
            Ok(value)
        }
        Err(e) => {
            if let Err(close_error) = close_result {
                tracing::debug!(error = %close_error, "Failed to close the socket of a failed flow");
            }
            Err(e)
        }
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

async fn read_payload<TMessagePayload: DeserializeOwned>(
    stream: &mut TungsteniteStream,
) -> Result<TMessagePayload, ReadMessageError> {
    match stream.next().await {
        Some(msg) => match msg {
            Ok(Message::Text(raw_message)) => {
                ws_common::parse_payload::<TMessagePayload>(raw_message.as_str())
            }
            Ok(Message::Close(Some(close_frame))) => {
                ErrorReplyClose::read(u16::from(close_frame.code), &close_frame.reason)
            }
            Ok(Message::Close(None)) => Err(ReadMessageError::ServerDisconnected),
            Ok(_) => Err(ReadMessageError::NonTextMessageReceived),
            Err(e) => Err(ReadMessageError::SocketError(Box::new(e))),
        },
        None => Err(ReadMessageError::ServerDisconnected),
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

async fn write_payload<TMessagePayload: Serialize>(
    socket: &mut TungsteniteStream,
    payload: TMessagePayload,
) -> Result<(), WriteMessageError> {
    let payload_as_json_string = ws_common::payload_to_json::<TMessagePayload>(payload)?;

    let message = Message::Text(payload_as_json_string.into());
    let send_result = socket.send(message).await;
    match send_result {
        Ok(_) => Ok(()),
        Err(e) => Err(WriteMessageError::SocketError(Box::new(e))),
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// Reads the next message of a transfer phase
pub(super) async fn read_phase_payload<TMessagePayload: DeserializeOwned>(
    stream: &mut TungsteniteStream,
    phase: impl Into<TransferPhase>,
) -> Result<TMessagePayload, PhaseReadError> {
    read_payload(stream)
        .await
        .map_err(|e| PhaseReadError::new(e, phase))
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// Writes a message of a transfer phase
pub(super) async fn write_phase_payload<TMessagePayload: Serialize>(
    socket: &mut TungsteniteStream,
    payload: TMessagePayload,
    phase: impl Into<TransferPhase>,
) -> Result<(), PhaseWriteError> {
    write_payload(socket, payload)
        .await
        .map_err(|e| PhaseWriteError::new(e, phase))
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

fn map_tungstenite_error(error: TungsteniteError, dataset_endpoint: &Url) -> SyncError {
    if let TungsteniteError::Http(response) = &error {
        match response.status() {
            StatusCode::FORBIDDEN => {
                return SyncError::Access(odf::AccessError::Unauthorized(Box::new(error)));
            }
            StatusCode::UNAUTHORIZED => {
                return SyncError::Access(odf::AccessError::Unauthenticated(Box::new(error)));
            }
            StatusCode::NOT_FOUND => {
                return DatasetAnyRefUnresolvedError::new(dataset_endpoint).into();
            }
            StatusCode::BAD_REQUEST => {
                if let Some(body) = response.body().as_ref()
                    && let Ok(body_message) = std::str::from_utf8(body)
                {
                    return SyncError::Internal(body_message.int_err());
                }
            }
            _ => {}
        }
    }

    SyncError::Internal(error.int_err())
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
