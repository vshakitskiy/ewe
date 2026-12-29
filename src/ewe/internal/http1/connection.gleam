import gleam/erlang/process
import gleam/option
import tup
import tup/socket
import websocks

// Connection options ----------------------------------------------------------

pub type Options {
  Options(
    websocket_limits: websocks.Limits,
    max_request_line_bytes: Int,
    max_header_line_bytes: Int,
    max_headers: Int,
    max_chunk_size_line_bytes: Int,
    idle_timeout_ms: Int,
    body_read_timeout_ms: Int,
    auto_drain_limit_bytes: Int,
    auto_drain_chunk_bytes: Int,
  )
}

pub fn default_options() -> Options {
  Options(
    websocket_limits: websocks.default_limits,
    max_request_line_bytes: 8192,
    max_header_line_bytes: 8192,
    max_headers: 100,
    max_chunk_size_line_bytes: 128,
    idle_timeout_ms: 10_000,
    body_read_timeout_ms: 10_000,
    auto_drain_limit_bytes: 1_048_576,
    auto_drain_chunk_bytes: 65_536,
  )
}

// Request body and upgrades ---------------------------------------------------

pub type RequestBodyReader {
  RequestBodyReader(
    transport: socket.Transport,
    socket: socket.Socket,
    peer: tup.Endpoint,
    request_signals: process.Subject(RequestSignal),
    unread_buffer: BitArray,
    framing: RequestBodyFraming,
    bytes_read: Int,
    chunk_bytes_remaining: Int,
    options: Options,
    upgrade: option.Option(Upgrade),
    expect_continue: Bool,
  )
}

pub type RequestBodyFraming {
  Fixed(length: Int)
  Chunked
  NoBody
}

pub type Upgrade {
  WebsocketUpgrade(
    key: option.Option(String),
    version: option.Option(String),
    extensions: option.Option(String),
  )
  OtherUpgrade(name: String)
}

// Request signals and connection reuse ----------------------------------------

pub type RequestSignal {
  BodySignal(BodySignal)
  ResponseStreamFinished(keep_alive: KeepAlive)
}

pub type BodySignal {
  BodyDrained(next_request_bytes: BitArray)
  BodyAbandoned
  BodyProgress(
    unread_buffer: BitArray,
    bytes_read: Int,
    chunk_bytes_remaining: Int,
  )
}

pub type KeepAlive {
  KeepAlive
  CloseAfterResponse
}

pub fn and_keep_alive(left: KeepAlive, right: KeepAlive) -> KeepAlive {
  case left {
    KeepAlive -> right
    CloseAfterResponse -> CloseAfterResponse
  }
}

// Streaming responses ---------------------------------------------------------

pub type StreamFraming {
  ChunkedStream
  CloseDelimitedStream
}

pub type ResponseWriter {
  ResponseWriter(
    transport: socket.Transport,
    socket: socket.Socket,
    request_signals: process.Subject(RequestSignal),
    framing: StreamFraming,
    keep_alive: KeepAlive,
  )
}

pub type SseConnection {
  SseConnection(
    transport: socket.Transport,
    socket: socket.Socket,
    request_signals: process.Subject(RequestSignal),
    framing: StreamFraming,
  )
}

pub type WebsocketConnection {
  WebsocketConnection(
    transport: socket.Transport,
    socket: socket.Socket,
    context: websocks.Context,
  )
}
