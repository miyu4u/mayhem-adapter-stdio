use std::{
    collections::HashSet,
    io::{self, BufRead, Read},
    time::Duration,
};

use futures_util::{StreamExt, stream::FuturesUnordered};
use rmcp::{
    model::{
        ClientJsonRpcMessage, ClientNotification, ClientRequest, ErrorCode, ErrorData, RequestId,
        ServerJsonRpcMessage,
    },
    transport::{
        StreamableHttpClientTransport, Transport,
        streamable_http_client::{StreamableHttpClientTransportConfig, StreamableHttpError},
    },
};
use tokio::{
    io::{AsyncWriteExt, Stdout},
    sync::mpsc,
};

const MAX_LINE: usize = 1024 * 1024;
const MAX_REQUESTS: usize = 16;
type Http = StreamableHttpClientTransport<reqwest::Client>;
type HttpError = StreamableHttpError<reqwest::Error>;
type RelayResult = Result<(), &'static str>;

enum Frame {
    Message(ClientJsonRpcMessage),
    Invalid(Option<RequestId>, ErrorData),
    Failed(&'static str),
}

fn parse(line: &[u8]) -> Frame {
    match serde_json::from_slice(line) {
        Ok(message) => Frame::Message(message),
        Err(_) => match serde_json::from_slice::<serde_json::Value>(line) {
            Ok(mut value) => {
                let id = value
                    .get_mut("id")
                    .and_then(|id| serde_json::from_value(id.take()).ok());
                Frame::Invalid(id, ErrorData::invalid_request("Invalid MCP message", None))
            }
            Err(_) => Frame::Invalid(None, ErrorData::parse_error("Invalid JSON", None)),
        },
    }
}

fn stdin_frames() -> Result<mpsc::Receiver<Frame>, &'static str> {
    let (tx, rx) = mpsc::channel(1);
    // A Tokio stdin read on its blocking pool can keep the runtime alive after
    // a fatal HTTP error until the caller writes again. This thread cannot.
    std::thread::Builder::new()
        .name("stdio-reader".into())
        .spawn(move || {
            let mut stdin = io::stdin().lock();
            let mut line = Vec::new();
            loop {
                line.clear();
                let frame = match (&mut stdin)
                    .take(MAX_LINE as u64 + 1)
                    .read_until(b'\n', &mut line)
                {
                    Ok(0) => break,
                    Ok(n) if n > MAX_LINE => Frame::Failed("STDIO message too large"),
                    Ok(_) if line.iter().all(u8::is_ascii_whitespace) => continue,
                    Ok(_) => parse(&line),
                    Err(_) => Frame::Failed("cannot read STDIO input"),
                };
                let failed = matches!(frame, Frame::Failed(_));
                if tx.blocking_send(frame).is_err() || failed {
                    break;
                }
            }
        })
        .map_err(|_| "cannot start STDIO reader")?;
    Ok(rx)
}

async fn emit(out: &mut Stdout, message: &ServerJsonRpcMessage) -> RelayResult {
    let mut bytes = serde_json::to_vec(message).map_err(|_| "cannot encode MCP message")?;
    bytes.push(b'\n');
    out.write_all(&bytes)
        .await
        .map_err(|_| "cannot write STDIO output")?;
    out.flush().await.map_err(|_| "cannot flush STDIO output")
}

fn transport_error(error: &HttpError) -> ErrorData {
    // Without WWW-Authenticate, rmcp only exposes a status-prefixed diagnostic.
    // Never forward the diagnostic, challenge, URL or reqwest error text.
    let (code, message) = match error {
        HttpError::AuthRequired(_) => (-32001, "Core authentication failed"),
        HttpError::InsufficientScope(_) => (-32003, "Core authorization failed"),
        HttpError::UnexpectedServerResponse(s) if s.starts_with("HTTP 401 ") => {
            (-32001, "Core authentication failed")
        }
        HttpError::UnexpectedServerResponse(s) if s.starts_with("HTTP 403 ") => {
            (-32003, "Core authorization failed")
        }
        _ => (-32000, "Core transport failed"),
    };
    ErrorData::new(ErrorCode(code), message, None)
}

#[derive(Default, PartialEq)]
enum Phase {
    #[default]
    Startup,
    AwaitInitialized,
    Open,
}

async fn pump(http: &mut Http, mut input: mpsc::Receiver<Frame>, phase: &mut Phase) -> RelayResult {
    let mut out = tokio::io::stdout();
    let mut sends = FuturesUnordered::new();
    let mut pending = HashSet::new();
    let mut closed = false;
    loop {
        if closed && sends.is_empty() {
            for id in pending.drain() {
                let error = ErrorData::new(ErrorCode(-32000), "Core transport closed", None);
                emit(&mut out, &ServerJsonRpcMessage::error(error, Some(id))).await?;
            }
            return Err("Core transport closed");
        }
        tokio::select! {
            // Poll newly admitted sends before reading the next input line:
            // initialization/ordinary sends enter rmcp in the caller's order.
            biased;
            Some((id, result)) = sends.next(), if !sends.is_empty() => {
                if let (Some(id), Err(error)) = (id, result)
                    && pending.remove(&id)
                {
                    emit(&mut out, &ServerJsonRpcMessage::error(transport_error(&error), Some(id))).await?;
                }
            }
            incoming = http.receive(), if !closed => {
                let Some(message) = incoming else {
                    // The worker can close concurrently with its initialize
                    // send error. Drain send outcomes to retain the real cause.
                    closed = true;
                    continue;
                };
                let id = match &message {
                    ServerJsonRpcMessage::Response(r) => Some(&r.id),
                    ServerJsonRpcMessage::Error(e) => e.id.as_ref(),
                    _ => None,
                };
                if id.is_none_or(|id| pending.remove(id)) {
                    emit(&mut out, &message).await?;
                }
            }
            frame = input.recv(), if !closed && sends.len() < 2 * MAX_REQUESTS => {
                let message = match frame {
                    None => return Ok(()),
                    Some(Frame::Failed(message)) => return Err(message),
                    Some(Frame::Invalid(id, error)) => {
                        emit(&mut out, &ServerJsonRpcMessage::error(error, id)).await?;
                        continue;
                    }
                    Some(Frame::Message(message)) => message,
                };
                let mut id = None;
                match &message {
                    ClientJsonRpcMessage::Request(request) => {
                        let error = if *phase == Phase::AwaitInitialized {
                            Some(ErrorData::invalid_request("Expected notifications/initialized", None))
                        } else if pending.contains(&request.id) {
                            Some(ErrorData::invalid_request("Duplicate in-flight request ID", None))
                        } else if pending.len() >= MAX_REQUESTS || sends.len() >= MAX_REQUESTS {
                            Some(ErrorData::new(ErrorCode(-32000), "Too many in-flight requests", None))
                        } else {
                            None
                        };
                        if let Some(error) = error {
                            emit(&mut out, &ServerJsonRpcMessage::error(error, Some(request.id.clone()))).await?;
                            continue;
                        }
                        if matches!(request.request, ClientRequest::InitializeRequest(_)) {
                            *phase = Phase::AwaitInitialized;
                        } else if *phase == Phase::Startup {
                            *phase = Phase::Open;
                        }
                        pending.insert(request.id.clone());
                        id = Some(request.id.clone());
                    }
                    ClientJsonRpcMessage::Notification(n) => match &n.notification {
                        ClientNotification::InitializedNotification(_) if *phase == Phase::AwaitInitialized => {
                            *phase = Phase::Open;
                        }
                        _ if *phase != Phase::Open => continue,
                        ClientNotification::CancelledNotification(cancel) => {
                            // Ignore duplicate, late or uncorrelated cancellation.
                            // rmcp's send registers/signals the exact HTTP request
                            // synchronously, even while ordinary POSTs are pending.
                            if !cancel.params.request_id.as_ref().is_some_and(|id| pending.remove(id)) {
                                continue;
                            }
                        }
                        _ if sends.len() >= MAX_REQUESTS => return Err("too many STDIO notifications"),
                        _ => {}
                    },
                    _ if *phase != Phase::Open => continue,
                    _ => {}
                }
                let send = http.send(message);
                sends.push(async move { (id, send.await) });
            }
        }
    }
}

pub(super) async fn run(endpoint: &str, token: &str) -> RelayResult {
    let input = stdin_frames()?;
    let client = reqwest::Client::builder()
        .redirect(reqwest::redirect::Policy::none())
        .retry(reqwest::retry::never())
        .build()
        .map_err(|_| "cannot create Core HTTP client")?;
    let mut config = StreamableHttpClientTransportConfig::with_uri(endpoint)
        .auth_header(token)
        .max_concurrent_requests(MAX_REQUESTS);
    config.allow_stateless = true;
    config.reinit_on_expired_session = false;
    config.max_error_response_size = 0;
    let mut http = Http::with_client(client, config);
    let mut phase = Phase::Startup;
    let result = pump(&mut http, input, &mut phase).await;
    // During bootstrap the rmcp worker waits for input without selecting its
    // cancellation token. Drop its senders on an incomplete handshake; the
    // stateless Core has no session to delete. Otherwise wait for rmcp to
    // close streams and delete only the session it negotiated, if any.
    if phase == Phase::Open {
        tokio::time::timeout(Duration::from_secs(6), http.close())
            .await
            .map_err(|_| "Core transport shutdown timed out")?
            .map_err(|_| "Core transport shutdown failed")?;
    }
    result
}
