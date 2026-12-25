use std::fmt;
use std::sync::Arc;

use futures_util::{SinkExt, StreamExt};
use reddb_client::Value as Param;
use reddb_wire::query_with_params::{FEATURE_PARAMS, ParamValue, encode_query_with_params};
use reddb_wire::redwire::{
    AuthOk, Frame, HelloAck, MessageKind, OperationReplyError, REDWIRE_WS_PATH, REDWIRE_WS_SUBPROTOCOL,
    build_auth_response_anonymous_payload, build_auth_response_bearer_payload, build_auth_response_frame,
    build_client_hello_frame, build_query_with_params_frame, decode_error_payload, decode_query_result_payload,
    drain_next_frame, expect_result_or_error, frame_to_bytes, supported_client_preface,
};
use rustls::pki_types::{CertificateDer, PrivateKeyDer, pem::PemObject};
use tokio::net::TcpStream;
use tokio_tungstenite::tungstenite::{Message, client::IntoClientRequest};
use tokio_tungstenite::{Connector, MaybeTlsStream, WebSocketStream};
use url::Url;

use super::{DatabaseError, Response, map_server_error};

type WebSocket = WebSocketStream<MaybeTlsStream<TcpStream>>;

enum Channel {
    WebSocket(Box<WebSocket>, Vec<u8>),
    #[cfg(unix)]
    Unix(tokio::net::UnixStream),
}

/// RedWire sessions for connectors the SDK cannot open with Laravel's WebSocket Origin or socket path.
pub(super) struct ChannelClient {
    channel: Channel,
    sequence: u64,
    healthy: bool,
}

impl ChannelClient {
    pub(super) async fn connect(uri: &str) -> Result<Self, DatabaseError> {
        let uri = uri.strip_prefix("red+").unwrap_or(uri);
        let mut url = Url::parse(uri).map_err(protocol)?;
        let options: std::collections::BTreeMap<_, _> = url.query_pairs().into_owned().collect();
        let token = options
            .get("token")
            .or_else(|| options.get("apiKey"))
            .or_else(|| options.get("api_key"));
        if !url.username().is_empty() || url.password().is_some() {
            return Err(protocol(
                "use a token query parameter for RedDB WebSocket or Unix socket authentication",
            ));
        }
        url.set_query(None);
        url.set_fragment(None);
        let channel = if url.scheme() == "unix" {
            open_unix(&url).await?
        } else {
            open_websocket(url, &options).await?
        };
        let mut client = Self {
            channel,
            sequence: 2,
            healthy: false,
        };
        client.channel.send_bytes(&supported_client_preface()).await?;
        let method = if token.is_some() { "bearer" } else { "anonymous" };
        let hello = build_client_hello_frame(1, [method], 0, Some("laravel-rust")).map_err(protocol)?;
        let ack = client.exchange(hello).await?;
        if ack.kind != MessageKind::HelloAck {
            return Err(protocol(format!(
                "RedDB rejected the WebSocket or socket handshake: {}",
                decode_error_payload(&ack.payload)
            )));
        }
        let hello: HelloAck = HelloAck::from_payload(&ack.payload).map_err(protocol)?;
        let payload = match (hello.auth.as_str(), token) {
            ("anonymous", None) => build_auth_response_anonymous_payload(),
            ("bearer", Some(token)) => build_auth_response_bearer_payload(token),
            _ => return Err(protocol("RedDB selected an unsupported authentication method")),
        };
        let reply = client
            .exchange(build_auth_response_frame(2, payload).map_err(protocol)?)
            .await?;
        if reply.kind != MessageKind::AuthOk {
            return Err(protocol(format!(
                "RedDB authentication failed: {}",
                decode_error_payload(&reply.payload)
            )));
        }
        let auth: AuthOk = AuthOk::from_payload(&reply.payload).map_err(protocol)?;
        if (auth.features | hello.features) & FEATURE_PARAMS == 0 {
            return Err(protocol("RedDB did not advertise parameterized query support"));
        }
        Ok(client)
    }

    pub(super) fn is_closed(&self) -> bool {
        !self.healthy
    }

    pub(super) async fn query(&mut self, sql: &str, params: Vec<Param>) -> Result<Response, DatabaseError> {
        if !self.healthy {
            return Err(network("RedDB session is closed"));
        }
        let params = params.into_iter().map(wire_param).collect::<Vec<_>>();
        let payload = encode_query_with_params(sql, &params).map_err(protocol)?;
        self.sequence = self
            .sequence
            .checked_add(1)
            .ok_or_else(|| protocol("RedDB correlation ID exhausted"))?;
        let request = build_query_with_params_frame(self.sequence, payload).map_err(protocol)?;
        let reply = self.exchange(request).await?;
        let payload = expect_result_or_error(reply.kind, &reply.payload).map_err(|error| match error {
            OperationReplyError::Engine(message) => map_server_error("QUERY_ERROR", message),
            other => protocol(other),
        })?;
        Response::from_json(decode_query_result_payload(payload).map_err(protocol)?)
    }

    async fn exchange(&mut self, request: Frame) -> Result<Frame, DatabaseError> {
        // A cancelled query leaves a reply unread. Returning that connection to the pool would
        // allow the next query to observe the wrong reply.
        self.healthy = false;
        self.channel.send_bytes(&frame_to_bytes(&request)).await?;
        let reply = self.channel.receive_frame().await?;
        if reply.correlation_id != request.correlation_id {
            return Err(protocol("RedDB sent a reply for a different request"));
        }
        self.healthy = true;
        Ok(reply)
    }

    pub(super) async fn close(self) {
        match self.channel {
            Channel::WebSocket(mut transport, _) => {
                let _ = SinkExt::close(&mut *transport).await;
            }
            #[cfg(unix)]
            Channel::Unix(_) => {}
        }
    }
}

impl Channel {
    async fn send_bytes(&mut self, bytes: &[u8]) -> Result<(), DatabaseError> {
        match self {
            Self::WebSocket(transport, _) => transport
                .send(Message::Binary(bytes.to_vec().into()))
                .await
                .map_err(network),
            #[cfg(unix)]
            Self::Unix(transport) => {
                use tokio::io::AsyncWriteExt;
                transport.write_all(bytes).await.map_err(network)
            }
        }
    }

    async fn receive_frame(&mut self) -> Result<Frame, DatabaseError> {
        match self {
            Self::WebSocket(transport, buffer) => loop {
                if let Some(frame) = drain_next_frame(buffer).map_err(protocol)? {
                    return Ok(frame);
                }
                match transport.next().await {
                    Some(Ok(Message::Binary(message))) => buffer.extend_from_slice(&message),
                    Some(Ok(Message::Close(_))) | None => return Err(network("RedDB WebSocket closed")),
                    Some(Err(error)) => return Err(network(error)),
                    Some(Ok(_)) => {}
                }
            },
            #[cfg(unix)]
            Self::Unix(transport) => reddb_wire::redwire::read_frame_async(transport).await.map_err(network),
        }
    }
}

#[cfg(unix)]
async fn open_unix(url: &Url) -> Result<Channel, DatabaseError> {
    if url.host_str().is_some_and(|host| !host.is_empty()) || url.path().is_empty() || url.path() == "/" {
        return Err(protocol("use unix:///absolute/path for a RedDB Unix socket"));
    }
    let path = percent_encoding::percent_decode_str(url.path())
        .decode_utf8()
        .map_err(protocol)?;
    Ok(Channel::Unix(
        tokio::net::UnixStream::connect(&*path).await.map_err(network)?,
    ))
}

#[cfg(not(unix))]
async fn open_unix(_: &Url) -> Result<Channel, DatabaseError> {
    Err(protocol("RedDB Unix sockets require a Unix host"))
}

async fn open_websocket(
    mut url: Url,
    options: &std::collections::BTreeMap<String, String>,
) -> Result<Channel, DatabaseError> {
    let scheme = match url.scheme() {
        "ws" => "ws",
        "wss" => "wss",
        _ => return Err(protocol("invalid RedDB WebSocket scheme")),
    };
    if matches!(url.path(), "" | "/") {
        url.set_path(REDWIRE_WS_PATH);
    }
    let default_origin = format!(
        "{}://{}",
        if scheme == "wss" { "https" } else { "http" },
        &url[url::Position::BeforeHost..url::Position::AfterPort]
    );
    let origin = options.get("origin").unwrap_or(&default_origin);
    let parsed_origin = Url::parse(origin).map_err(protocol)?;
    if parsed_origin.origin().ascii_serialization() != *origin || !matches!(parsed_origin.scheme(), "http" | "https") {
        return Err(protocol("RedDB WebSocket origin must be an HTTP(S) origin"));
    }
    let mut request = url.as_str().into_client_request().map_err(protocol)?;
    request
        .headers_mut()
        .insert("Origin", origin.parse().map_err(protocol)?);
    request.headers_mut().insert(
        "Sec-WebSocket-Protocol",
        REDWIRE_WS_SUBPROTOCOL.parse().map_err(protocol)?,
    );
    let connector = if scheme == "wss" {
        Some(tls_connector(options)?)
    } else {
        None
    };
    let (socket, _) = tokio_tungstenite::connect_async_tls_with_config(request, None, false, connector)
        .await
        .map_err(|error| match error {
            tokio_tungstenite::tungstenite::Error::Http(response) => {
                protocol(format!("RedDB WebSocket upgrade returned {}", response.status()))
            }
            error => network(error),
        })?;
    Ok(Channel::WebSocket(Box::new(socket), Vec::new()))
}

fn tls_connector(options: &std::collections::BTreeMap<String, String>) -> Result<Connector, DatabaseError> {
    let mut roots = rustls::RootCertStore::from_iter(webpki_roots::TLS_SERVER_ROOTS.iter().cloned());
    if let Some(ca) = options.get("ca") {
        for cert in CertificateDer::pem_file_iter(ca).map_err(protocol)? {
            roots.add(cert.map_err(protocol)?).map_err(protocol)?;
        }
    }
    let builder = rustls::ClientConfig::builder_with_provider(Arc::new(rustls::crypto::ring::default_provider()))
        .with_safe_default_protocol_versions()
        .map_err(protocol)?
        .with_root_certificates(roots);
    let config = match (options.get("cert"), options.get("key")) {
        (None, None) => builder.with_no_client_auth(),
        (Some(cert), Some(key)) => {
            let certs = CertificateDer::pem_file_iter(cert)
                .map_err(protocol)?
                .collect::<Result<Vec<_>, _>>()
                .map_err(protocol)?;
            let key = PrivateKeyDer::from_pem_file(key).map_err(protocol)?;
            builder.with_client_auth_cert(certs, key).map_err(protocol)?
        }
        _ => return Err(protocol("RedDB WebSocket mTLS requires both cert and key")),
    };
    Ok(Connector::Rustls(Arc::new(config)))
}

fn wire_param(value: Param) -> ParamValue {
    match value {
        Param::Null => ParamValue::Null,
        Param::Bool(value) => ParamValue::Bool(value),
        Param::Int(value) => ParamValue::Int(value),
        Param::Float(value) => ParamValue::Float(value),
        Param::Text(value) => ParamValue::Text(value),
        Param::Bytes(value) => ParamValue::Bytes(value),
        Param::Vector(value) => ParamValue::Vector(value),
        Param::Json(value) => ParamValue::Json(value.to_json_string().into_bytes()),
        Param::Timestamp(value) => ParamValue::Timestamp(value),
        Param::Uuid(value) => ParamValue::Uuid(value),
    }
}

fn protocol(error: impl fmt::Display) -> DatabaseError {
    DatabaseError::Protocol(error.to_string())
}

fn network(error: impl fmt::Display) -> DatabaseError {
    DatabaseError::Io(std::io::Error::new(
        std::io::ErrorKind::ConnectionAborted,
        error.to_string(),
    ))
}
