//// <script>
//// const docs = [
////   {
////     header: "IP Address",
////     functions: ["ip_address_to_string"]
////   },
////   {
////     header: "Information",
////     functions: [
////       "get_client_info",
////       "get_server_info"
////     ]
////   },
////   {
////     header: "Builder",
////     functions: [
////       "new",
////       "named",
////       "bind",
////       "listening",
////       "listening_random",
////       "force_ipv6",
////       "unix",
////       "buffer_size",
////       "shutdown_timeout",
////       "with_tls",
////       "with_http1",
////       "default_http1_options",
////       "with_http2",
////       "default_http2_options",
////       "with_client_verification",
////       "quiet",
////       "on_start",
////       "on_crash"
////     ]
////   },
////   {
////     header: "Server",
////     functions: [
////       "start",
////       "supervised"
////     ]
////   },
////   {
////     header: "Request",
////     functions: [
////       "read_body",
////       "read_body_chunk"
////     ]
////   },
////   {
////     header: "Response",
////     functions: ["file"]
////   },
////   {
////     header: "Streaming Response",
////     functions: [
////       "stream_response",
////       "send_chunk",
////       "finish_chunk",
////       "finish_response",
////       "finish_with_trailers"
////     ]
////   },
////   {
////     header: "Next",
////     functions: [
////       "continue",
////       "continue_with_selector",
////       "stop",
////       "stop_abnormal"
////     ]
////   },
////   {
////     header: "Websocket",
////     functions: [
////       "websocket",
////       "send_binary_frame",
////       "send_text_frame",
////       "send_close_frame"
////     ]
////   },
////   {
////     header: "Server-Sent Events",
////     functions: [
////       "sse",
////       "event",
////       "comment",
////       "event_name",
////       "event_id",
////       "event_retry",
////       "send_event"
////     ]
////   },
////   {
////     header: "Errors",
////     functions: [
////       "send_error_to_string",
////       "socket_reason_to_string"
////     ]
////   }
//// ]
////
//// const callback = () => {
////   const list = document.querySelector(".sidebar > ul:last-of-type")
////   const sortedLists = document.createDocumentFragment()
////   const sortedMembers = document.createDocumentFragment()
////
////   for (const section of docs) {
////     sortedLists.append((() => {
////       const node = document.createElement("h3")
////       node.append(section.header)
////       return node
////     })())
////     sortedMembers.append((() => {
////       const node = document.createElement("h2")
////       node.append(section.header)
////       return node
////     })())
////
////     const sortedList = document.createElement("ul")
////     sortedLists.append(sortedList)
////
////     const sortedFunctions = [...section.functions].sort()
////
////     for (const funcName of sortedFunctions) {
////       const href = `#${funcName}`
////       const member = document.querySelector(
////         `.member:has(h2 > a[href="${href}"])`
////       )
////       const sidebar = list.querySelector(`li:has(a[href="${href}"])`)
////       if (sidebar) sortedList.append(sidebar)
////       if (member) sortedMembers.append(member)
////     }
////   }
////
////   document.querySelector(".sidebar").insertBefore(sortedLists, list)
////   document
////     .querySelector(".module-members:has(#module-values)")
////     .insertBefore(
////       sortedMembers,
////       document.querySelector("#module-values").nextSibling
////     )
//// }
////
//// document.readyState !== "loading"
////   ? callback()
////   : document.addEventListener(
////     "DOMContentLoaded",
////     callback,
////     { once: true }
////   )
//// </script>

import ewe/internal/body
import ewe/internal/connection
import ewe/internal/file
import ewe/internal/handler
import ewe/internal/http1
import ewe/internal/http1/connection as http1_connection
import ewe/internal/http1/encoder
import ewe/internal/http1/sse as http1_sse
import ewe/internal/http1/websocket as http1_websocket
import ewe/internal/http2/connection as http2_connection
import ewe/internal/http2/sse as http2_sse
import ewe/internal/http2/websocket as http2_websocket
import ewe/internal/http2/worker as http2_worker
import ewe/internal/sse
import ewe/internal/websocket
import gleam/bytes_tree
import gleam/erlang/process
import gleam/http
import gleam/http/request
import gleam/http/response
import gleam/int
import gleam/io
import gleam/list
import gleam/option
import gleam/otp/actor
import gleam/otp/supervision
import gleam/result
import gleam/string
import logging
import tup
import tup/socket
import websocks

/// The connection a request arrived on.
///
/// This is the body of the request given to your handler. Pass it to `read_body`
/// or `read_body_chunk` to read the request body, or to `file` to send a file.
pub type Connection =
  connection.Connection

/// The body of a HTTP response to be sent to the client.
pub type Body {
  /// A body of binary data stored as a `BytesTree`.
  ///
  /// If you have a `BitArray` you can use the `bytes_tree.from_bit_array`
  /// function to convert it.
  Bytes(bytes_tree.BytesTree)
  /// A body of unicode text sent as UTF-8.
  Text(String)
  /// No body.
  Empty
  /// A body of the contents of a file created with the `file` function.
  File(connection.File)
  /// A body written a chunk at a time created with the `stream_response`
  /// function.
  Streaming(connection.Streaming)
  /// A Server-Sent Events stream created with the `sse` function.
  Sse(connection.Sse)
  /// A WebSocket created with the `websocket` function.
  Websocket(connection.Websocket)
}

/// An IP address.
pub type IpAddress {
  /// An IPv4 address, represented as four bytes.
  IpV4(Int, Int, Int, Int)
  /// An IPv6 address, represented as eight groups.
  IpV6(Int, Int, Int, Int, Int, Int, Int, Int)
}

/// Convert an IP address to the string form.
///
/// # Examples
///
/// ```gleam
/// ip_address_to_string(IpV4(127, 0, 0, 1))
/// // -> "127.0.0.1"
///
/// ip_address_to_string(IpV6(0, 0, 0, 0, 0, 0, 0, 1))
/// // -> "::1"
/// ```
pub fn ip_address_to_string(address: IpAddress) -> String {
  to_internal_ip_address(address)
  |> tup.ip_address_to_string
}

fn to_internal_ip_address(address: IpAddress) -> tup.IpAddress {
  case address {
    IpV4(a, b, c, d) -> tup.Ipv4(a, b, c, d)
    IpV6(a, b, c, d, e, f, g, h) -> tup.Ipv6(a, b, c, d, e, f, g, h)
  }
}

fn from_internal_ip_address(address: tup.IpAddress) -> IpAddress {
  case address {
    tup.Ipv4(a, b, c, d) -> IpV4(a, b, c, d)
    tup.Ipv6(a, b, c, d, e, f, g, h) -> IpV6(a, b, c, d, e, f, g, h)
  }
}

/// The address a socket is bound to or the address of a connected peer.
pub type SocketAddress {
  /// An address and port on a TCP socket.
  TcpSocketAddress(ip_address: IpAddress, port: Int)
  /// The path of a Unix domain socket.
  UnixSocketAddress(path: String)
}

fn from_internal_endpoint(endpoint: tup.Endpoint) -> SocketAddress {
  case endpoint {
    tup.TcpEndpoint(ip_address:, port:) ->
      TcpSocketAddress(ip_address: from_internal_ip_address(ip_address), port:)
    tup.UnixEndpoint(path:) -> UnixSocketAddress(path:)
  }
}

/// Get the address of the client at the other end of the connection.
///
/// The address is read once when the client connects.
pub fn get_client_info(connection: Connection) -> SocketAddress {
  let endpoint = case connection {
    connection.Http1(connection) -> connection.peer
    connection.Http2(connection) -> connection.peer
  }

  from_internal_endpoint(endpoint)
}

/// Get the address the server is listening on. This is how you find the port
/// picked by `listening_random`.
///
/// Returns an error when no server runs under the name or when it does not
/// answer within a second. Pass the name given to `named`.
///
/// # Examples
///
/// ```gleam
/// ewe.get_server_info(name)
/// // -> Ok(TcpSocketAddress(IpV4(127, 0, 0, 1), 3000))
/// ```
pub fn get_server_info(
  name: process.Name(tup.Server),
) -> Result(SocketAddress, Nil) {
  tup.listen_endpoint(name, within: 1000)
  |> result.map(from_internal_endpoint)
}

type BindTarget {
  TcpBind(interface: String, port: Int, ipv6: Bool)
  UnixBind(path: String)
}

/// The source of the TLS certificate and key given to `with_tls`.
pub type Tls {
  /// Paths to PEM-encoded certificate and key files on disk.
  Disk(cert: String, key: String)
  /// In-memory PEM-encoded certificate and key.
  Pem(cert: BitArray, key: BitArray)
  /// In-memory DER-encoded certificate and key.
  Der(cert: BitArray, key: BitArray, key_type: TlsKeyType)
}

/// The type of a DER-encoded private key needed by the `Der` variant of `Tls`.
pub type TlsKeyType {
  /// Traditional RSA key.
  RsaPrivateKey
  /// Elliptic curve key.
  EcPrivateKey
  /// DSA key.
  DsaPrivateKey
  /// PKCS#8 key.
  PrivateKeyInfo
}

fn to_internal_key(key_type: TlsKeyType, key: BitArray) -> tup.TlsPrivateKey {
  case key_type {
    RsaPrivateKey -> tup.RsaPrivateKey(key)
    EcPrivateKey -> tup.EcPrivateKey(key)
    DsaPrivateKey -> tup.DsaPrivateKey(key)
    PrivateKeyInfo -> tup.PrivateKeyInfo(key)
  }
}

fn to_internal_tls(
  tls: Tls,
  client_verification: option.Option(ClientVerification),
) -> tup.Tls {
  let certificate = case tls {
    Disk(cert:, key:) -> tup.Disk(cert:, key:)
    Pem(cert:, key:) -> tup.Pem(cert:, key:)
    Der(cert:, key:, key_type:) ->
      tup.Der(chain: [cert], key: to_internal_key(key_type, key))
  }

  let tls =
    tup.tls(certificate)
    |> tup.with_alpn(["h2", "http/1.1"])

  case client_verification {
    option.Some(verification) ->
      tup.verifying_clients(
        tls,
        tup.Required(trusting: to_internal_trust_store(verification)),
      )

    option.None -> tls
  }
}

/// The limits and timeouts applied to every HTTP/1 connection.
///
/// Sizes are in bytes and timeouts in milliseconds. Build the options by
/// updating `default_http1_options`.
///
/// A value outside the range a field accepts is replaced with the default and
/// logged as a warning when the server starts.
///
/// # Examples
///
/// ```gleam
/// Http1Options(..ewe.default_http1_options(), max_headers: 50)
/// ```
pub type Http1Options {
  Http1Options(
    /// The longest request line accepted. A longer request line is refused with
    /// status code 414: URI Too Long.
    max_request_line: Int,
    /// The longest single header line accepted. A longer header line is refused
    /// with status code 431: Request Header Fields Too Large.
    max_header_line: Int,
    /// The maximum amount of header fields a request may carry. More than this
    /// limit is refused with status code 431: Request Header Fields Too Large.
    max_headers: Int,
    /// The longest chunk size line accepted in a chunked body. A longer chunk
    /// line is refused with status code 400: Bad Request.
    max_chunk_size_line: Int,
    /// How long a connection may wait for the next request before it is
    /// closed. The whole request line and headers must arrive within this
    /// time, so a client cannot hold the connection open by sending them a
    /// byte at a time.
    idle_timeout: Int,
    /// How long `read_body` and `read_body_chunk` wait for the client to send
    /// more of the body before they fail.
    body_read_timeout: Int,
    /// The largest request body the server reads and discards when the handler
    /// left it unread, so that the connection can be reused. A larger unread
    /// body closes the connection instead.
    auto_drain_limit: Int,
    /// How many bytes are read at a time while an unread body is discarded.
    auto_drain_chunk_bytes: Int,
    /// Maximum incoming WebSocket frame payload in bytes. Defaults to 16 MiB.
    max_websocket_frame_size: Int,
    /// Maximum bytes accumulated across WebSocket fragments or produced by
    /// decompression. Defaults to 64 MiB.
    max_websocket_message_size: Int,
  )
}

/// Get the default HTTP/1 limits and timeouts.
pub fn default_http1_options() -> Http1Options {
  let defaults = http1_connection.default_options()
  Http1Options(
    max_request_line: defaults.max_request_line_bytes,
    max_header_line: defaults.max_header_line_bytes,
    max_headers: defaults.max_headers,
    max_chunk_size_line: defaults.max_chunk_size_line_bytes,
    idle_timeout: defaults.idle_timeout_ms,
    body_read_timeout: defaults.body_read_timeout_ms,
    auto_drain_limit: defaults.auto_drain_limit_bytes,
    auto_drain_chunk_bytes: defaults.auto_drain_chunk_bytes,
    max_websocket_frame_size: defaults.websocket_limits.max_frame_size,
    max_websocket_message_size: defaults.websocket_limits.max_message_size,
  )
}

fn log_option_fallback(field: String, value: String, default: String) -> Nil {
  logging.log(
    logging.Warning,
    field <> " of " <> value <> " is out of range, using " <> default,
  )
}

fn at_least(value: Int, minimum: Int, default: Int, field: String) -> Int {
  case value >= minimum {
    True -> value

    False -> {
      log_option_fallback(field, int.to_string(value), int.to_string(default))
      default
    }
  }
}

fn within(
  value: Int,
  minimum: Int,
  maximum: Int,
  default: Int,
  field: String,
) -> Int {
  case value >= minimum && value <= maximum {
    True -> value

    False -> {
      log_option_fallback(field, int.to_string(value), int.to_string(default))
      default
    }
  }
}

fn optional_at_least(
  value: option.Option(Int),
  minimum: Int,
  default: option.Option(Int),
  field: String,
) -> option.Option(Int) {
  case value {
    option.Some(limit) if limit < minimum -> {
      log_option_fallback(field, int.to_string(limit), limit_to_string(default))
      default
    }

    _value -> value
  }
}

fn limit_to_string(limit: option.Option(Int)) -> String {
  case limit {
    option.Some(limit) -> int.to_string(limit)
    option.None -> "no limit"
  }
}

fn websocket_limits(frame_size: Int, message_size: Int) -> websocks.Limits {
  websocks.Limits(
    max_frame_size: at_least(
      frame_size,
      1,
      websocks.default_limits.max_frame_size,
      "max_websocket_frame_size",
    ),
    max_message_size: at_least(
      message_size,
      1,
      websocks.default_limits.max_message_size,
      "max_websocket_message_size",
    ),
  )
}

fn to_internal_http1_options(
  options: Http1Options,
) -> http1_connection.Options {
  let defaults = http1_connection.default_options()

  http1_connection.Options(
    max_request_line_bytes: at_least(
      options.max_request_line,
      1,
      defaults.max_request_line_bytes,
      "max_request_line",
    ),
    max_header_line_bytes: at_least(
      options.max_header_line,
      1,
      defaults.max_header_line_bytes,
      "max_header_line",
    ),
    max_headers: at_least(
      options.max_headers,
      1,
      defaults.max_headers,
      "max_headers",
    ),
    max_chunk_size_line_bytes: at_least(
      options.max_chunk_size_line,
      1,
      defaults.max_chunk_size_line_bytes,
      "max_chunk_size_line",
    ),
    idle_timeout_ms: at_least(
      options.idle_timeout,
      1,
      defaults.idle_timeout_ms,
      "idle_timeout",
    ),
    body_read_timeout_ms: at_least(
      options.body_read_timeout,
      1,
      defaults.body_read_timeout_ms,
      "body_read_timeout",
    ),
    auto_drain_limit_bytes: at_least(
      options.auto_drain_limit,
      0,
      defaults.auto_drain_limit_bytes,
      "auto_drain_limit",
    ),
    auto_drain_chunk_bytes: at_least(
      options.auto_drain_chunk_bytes,
      1,
      defaults.auto_drain_chunk_bytes,
      "auto_drain_chunk_bytes",
    ),
    websocket_limits: websocket_limits(
      options.max_websocket_frame_size,
      options.max_websocket_message_size,
    ),
  )
}

const max_window_size: Int = 2_147_483_647

/// The limits and timeouts applied to every HTTP/2 connection.
///
/// Sizes are in bytes and timeouts in milliseconds. Build the options by
/// updating `default_http2_options`.
///
/// A value outside the range a field accepts is replaced with the default and
/// logged as a warning when the server starts.
///
/// # Examples
///
/// ```gleam
/// Http2Options(..ewe.default_http2_options(), max_concurrent_streams: Some(100))
/// ```
pub type Http2Options {
  Http2Options(
    /// The most streams a client may have open at once. The default is 100.
    /// `None` means no limit.
    max_concurrent_streams: option.Option(Int),
    /// How much request body a client may send on a new stream before the
    /// server allows more. Must be within 0 and 2147483647.
    initial_window_size: Int,
    /// The largest frame the server accepts. Must be within 16384 and 16777215.
    max_frame_size: Int,
    /// The largest header list the server accepts. `None` means no limit.
    max_header_list_size: option.Option(Int),
    /// How much HPACK dynamic table the server keeps for decoding.
    header_table_size: Int,
    /// The most CONTINUATION frames one header block may use.
    max_continuation_frames: Int,
    /// The most bytes one header block may have in HEADERS and CONTINUATION
    /// frames together.
    max_header_block_bytes: Int,
    /// The window over which stream resets are counted.
    rapid_reset_window: Int,
    /// The most streams that may be reset while their handler is still running,
    /// within `rapid_reset_window`. More resets lead to GOAWAY. Guards against
    /// Rapid Reset (CVE-2023-44487) and MadeYouReset (CVE-2025-8671).
    rapid_reset_threshold: Int,
    /// How long the client has to send its SETTINGS and acknowledge ours
    /// before the connection is closed.
    handshake_timeout: Int,
    /// How long a connection can stay idle before it is sent GOAWAY and closed.
    idle_timeout: Int,
    /// When a client can send only this much more on a stream, the server lets
    /// it send more.
    recv_window_low_water_mark: Int,
    /// How much request body a stream holds before the handler reads it.
    recv_window_high_water_mark: Int,
    /// Files up to this size are allowed to be read fully into memory.
    file_read_threshold: Int,
    /// How long `read_body` and `read_body_chunk` wait for the client to send
    /// more of the body before they fail.
    body_read_timeout: Int,
    /// Whether a client may open a WebSocket over HTTP/2 with the extended
    /// `CONNECT` of RFC 8441. By default the server advertises
    /// `SETTINGS_ENABLE_CONNECT_PROTOCOL`.
    websocket: Bool,
    /// How many bytes a streamed body, SSE or WebSocket may have queued. Past
    /// this limit, each write waits until the queue drains.
    send_buffer_limit: Int,
    /// Maximum incoming WebSocket frame payload in bytes. Defaults to 16 MiB.
    max_websocket_frame_size: Int,
    /// Maximum bytes accumulated across WebSocket fragments or produced by
    /// decompression. Defaults to 64 MiB.
    max_websocket_message_size: Int,
  )
}

/// Get the default HTTP/2 limits and timeouts.
pub fn default_http2_options() -> Http2Options {
  let defaults = http2_connection.default_options()
  Http2Options(
    max_concurrent_streams: defaults.max_concurrent_streams,
    initial_window_size: defaults.initial_window_size,
    max_frame_size: defaults.max_frame_size,
    max_header_list_size: defaults.max_header_list_size,
    header_table_size: defaults.header_table_size,
    max_continuation_frames: defaults.max_continuation_frames,
    max_header_block_bytes: defaults.max_header_block_bytes,
    rapid_reset_window: defaults.rapid_reset_window_ms,
    rapid_reset_threshold: defaults.rapid_reset_threshold,
    handshake_timeout: defaults.handshake_timeout_ms,
    idle_timeout: defaults.idle_timeout_ms,
    recv_window_low_water_mark: defaults.recv_window_low_water_mark,
    recv_window_high_water_mark: defaults.recv_window_high_water_mark,
    file_read_threshold: defaults.file_read_threshold,
    body_read_timeout: defaults.body_read_timeout_ms,
    websocket: defaults.websocket,
    send_buffer_limit: defaults.write_ack_threshold_bytes,
    max_websocket_frame_size: defaults.websocket_limits.max_frame_size,
    max_websocket_message_size: defaults.websocket_limits.max_message_size,
  )
}

fn to_internal_http2_options(
  options: Http2Options,
  shutdown_timeout: Int,
) -> http2_connection.Options {
  let defaults = http2_connection.default_options()

  let #(recv_window_low_water_mark, recv_window_high_water_mark) = case
    options.recv_window_low_water_mark,
    options.recv_window_high_water_mark
  {
    low, high if low > 0 && low < high && high <= max_window_size -> #(low, high)

    low, high -> {
      log_option_fallback(
        "recv window water marks",
        int.to_string(low) <> " and " <> int.to_string(high),
        int.to_string(defaults.recv_window_low_water_mark)
          <> " and "
          <> int.to_string(defaults.recv_window_high_water_mark),
      )

      #(
        defaults.recv_window_low_water_mark,
        defaults.recv_window_high_water_mark,
      )
    }
  }

  http2_connection.Options(
    max_concurrent_streams: optional_at_least(
      options.max_concurrent_streams,
      1,
      defaults.max_concurrent_streams,
      "max_concurrent_streams",
    ),
    initial_window_size: within(
      options.initial_window_size,
      0,
      max_window_size,
      defaults.initial_window_size,
      "initial_window_size",
    ),
    max_frame_size: within(
      options.max_frame_size,
      16_384,
      16_777_215,
      defaults.max_frame_size,
      "max_frame_size",
    ),
    max_header_list_size: optional_at_least(
      options.max_header_list_size,
      1,
      defaults.max_header_list_size,
      "max_header_list_size",
    ),
    header_table_size: at_least(
      options.header_table_size,
      0,
      defaults.header_table_size,
      "header_table_size",
    ),
    max_continuation_frames: at_least(
      options.max_continuation_frames,
      1,
      defaults.max_continuation_frames,
      "max_continuation_frames",
    ),
    max_header_block_bytes: at_least(
      options.max_header_block_bytes,
      1,
      defaults.max_header_block_bytes,
      "max_header_block_bytes",
    ),
    rapid_reset_window_ms: at_least(
      options.rapid_reset_window,
      1,
      defaults.rapid_reset_window_ms,
      "rapid_reset_window",
    ),
    rapid_reset_threshold: at_least(
      options.rapid_reset_threshold,
      1,
      defaults.rapid_reset_threshold,
      "rapid_reset_threshold",
    ),
    handshake_timeout_ms: at_least(
      options.handshake_timeout,
      1,
      defaults.handshake_timeout_ms,
      "handshake_timeout",
    ),
    shutdown_timeout_ms: shutdown_timeout,
    idle_timeout_ms: at_least(
      options.idle_timeout,
      1,
      defaults.idle_timeout_ms,
      "idle_timeout",
    ),
    recv_window_low_water_mark:,
    recv_window_high_water_mark:,
    websocket: options.websocket,
    write_ack_threshold_bytes: at_least(
      options.send_buffer_limit,
      1,
      defaults.write_ack_threshold_bytes,
      "send_buffer_limit",
    ),
    file_read_threshold: at_least(
      options.file_read_threshold,
      0,
      defaults.file_read_threshold,
      "file_read_threshold",
    ),
    body_read_timeout_ms: at_least(
      options.body_read_timeout,
      1,
      defaults.body_read_timeout_ms,
      "body_read_timeout",
    ),
    websocket_limits: websocket_limits(
      options.max_websocket_frame_size,
      options.max_websocket_message_size,
    ),
  )
}

/// The certificate authority a client's certificate has to be signed by.
pub type ClientVerification {
  /// Path to a PEM file holding the CA certificate.
  CaCertFile(path: String)
  /// In-memory DER-encoded CA certificates.
  CaCertData(certs: List(BitArray))
}

fn to_internal_trust_store(verification: ClientVerification) -> tup.TrustStore {
  case verification {
    CaCertFile(path:) -> tup.TrustDisk(path)
    CaCertData(certs:) -> tup.TrustDer(certs)
  }
}

/// The configuration of a server.
///
/// Create one with `new`, adjust it with the builder functions, then give it to
/// `start` or `supervised`.
pub opaque type Builder {
  Builder(
    handler: fn(request.Request(Connection)) -> response.Response(Body),
    on_crash: response.Response(Body),
    bind_target: BindTarget,
    tls: option.Option(Tls),
    client_verification: option.Option(ClientVerification),
    http1: Http1Options,
    http2: Http2Options,
    name: option.Option(process.Name(tup.Server)),
    on_start: fn(http.Scheme, SocketAddress) -> Nil,
    shutdown_timeout: Int,
    buffer_size: Int,
  )
}

const default_buffer_size: Int = 65_536

/// Create a new server configuration. The handler is called for every request
/// and the response it returns is sent to the client.
///
/// By default, the server listens on 127.0.0.1:3000 and prints its address once
/// started.
///
/// `start` returns the address the server listens on. You can give the server a
/// name with `named` to look the address with `get_server_info`.
///
/// # Examples
///
/// ```gleam
/// pub fn main() {
///   let assert Ok(_) =
///     ewe.new(handler: handle_request)
///     |> ewe.bind(to: "0.0.0.0")
///     |> ewe.listening(on: 8080)
///     |> ewe.start
///
///   process.sleep_forever()
/// }
/// ```
pub fn new(
  handler handler: fn(request.Request(Connection)) -> response.Response(Body),
) -> Builder {
  Builder(
    handler:,
    on_crash: response.set_body(response.new(500), Empty),
    bind_target: TcpBind(interface: "127.0.0.1", port: 3000, ipv6: False),
    tls: option.None,
    client_verification: option.None,
    http1: default_http1_options(),
    http2: default_http2_options(),
    name: option.None,
    on_start: fn(scheme, address) {
      case address {
        TcpSocketAddress(ip_address:, port:) -> {
          let host = case ip_address {
            IpV6(..) -> "[" <> ip_address_to_string(ip_address) <> "]"
            IpV4(..) -> ip_address_to_string(ip_address)
          }

          let url =
            http.scheme_to_string(scheme)
            <> "://"
            <> host
            <> ":"
            <> int.to_string(port)

          io.println("Listening on " <> url)
        }

        UnixSocketAddress(path:) -> io.println("Listening on unix:" <> path)
      }
    },
    shutdown_timeout: http2_connection.default_shutdown_timeout_ms,
    buffer_size: default_buffer_size,
  )
}

/// Register the running server under a name. Create the name once where your
/// program starts!
///
/// # Examples
///
/// ```gleam
/// let name = process.new_name("ewe")
///
/// let assert Ok(_) =
///   ewe.new(handler: handle_request)
///   |> ewe.named(name)
///   |> ewe.listening_random
///   |> ewe.start
///
/// ewe.get_server_info(name)
/// // -> Ok(TcpSocketAddress(IpV4(127, 0, 0, 1), 54321))
/// ```
pub fn named(builder: Builder, name: process.Name(tup.Server)) -> Builder {
  Builder(..builder, name: option.Some(name))
}

/// Set the network interface the server listens on. `"127.0.0.1"` and
/// `"localhost"` are the loopback, `"0.0.0.0"` is every IPv4 interface, `"::1"`
/// is the IPv6 loopback and `"::"` is every IPv6 interface.
///
/// A server listens on either a network interface or a Unix socket so this
/// undoes a previous call to `unix`.
///
/// `start` returns an error if the interface is not `"localhost"` or a valid
/// IPv4 or IPv6 address.
pub fn bind(builder: Builder, to interface: String) -> Builder {
  let bind_target = case builder.bind_target {
    TcpBind(port:, ipv6:, ..) -> TcpBind(interface:, port:, ipv6:)
    UnixBind(..) -> TcpBind(interface:, port: 3000, ipv6: False)
  }

  Builder(..builder, bind_target:)
}

/// Set the port the server listens on.
///
/// A server listens on either a network interface or a Unix socket so this
/// undoes a previous call to `unix`.
pub fn listening(builder: Builder, on port: Int) -> Builder {
  let bind_target = case builder.bind_target {
    TcpBind(interface:, ipv6:, ..) -> TcpBind(interface:, port:, ipv6:)
    UnixBind(..) -> TcpBind(interface: "127.0.0.1", port:, ipv6: False)
  }
  Builder(..builder, bind_target:)
}

/// Listen on port 0 which asks the operating system for any free port.
pub fn listening_random(builder: Builder) -> Builder {
  listening(builder, on: 0)
}

/// Serve over IPv6 only. IPv4 clients are refused.
///
/// `"localhost"` and `"127.0.0.1"` will mean the IPv6 loopback `::1` and
/// `"0.0.0.0"` mean every IPv6 interface. `start` returns an error for binded
/// IPv4 address or when the system has no IPv6 support.
pub fn force_ipv6(builder: Builder) -> Builder {
  let bind_target = case builder.bind_target {
    TcpBind(interface:, port:, ..) -> TcpBind(interface:, port:, ipv6: True)
    UnixBind(..) -> TcpBind(interface: "127.0.0.1", port: 3000, ipv6: True)
  }

  Builder(..builder, bind_target:)
}

/// Listen on a Unix domain socket at the given path instead of on TCP.
///
/// A server listens on either a network interface or a Unix socket so this
/// discards any interface, port and IPv6 setting made before it.
pub fn unix(builder: Builder, path: String) -> Builder {
  Builder(..builder, bind_target: UnixBind(path))
}

/// Serve over TLS with the given certificate and key.
///
/// This is also what offers HTTP/2 to clients through ALPN. Without TLS a
/// client only gets HTTP/2 by opening the connection with the h2c preface.
///
/// # Examples
///
/// ```gleam
/// ewe.with_tls(builder, ewe.Disk("cert.pem", "key.pem"))
/// ewe.with_tls(builder, ewe.Pem(cert, key))
/// ewe.with_tls(builder, ewe.Der(cert, key, ewe.RsaPrivateKey))
/// ```
pub fn with_tls(builder: Builder, tls: Tls) -> Builder {
  Builder(..builder, tls: option.Some(tls))
}

/// Set the function to run once the server is listening. It is given the
/// scheme and the address the server listens on.
///
/// By default the function prints the address. Use `quiet` for empty silet
/// start.
pub fn on_start(
  builder: Builder,
  on_start: fn(http.Scheme, SocketAddress) -> Nil,
) -> Builder {
  Builder(..builder, on_start:)
}

/// Print nothing when the server starts.
pub fn quiet(builder: Builder) -> Builder {
  Builder(..builder, on_start: fn(_scheme, _address) { Nil })
}

/// Set how long each connection gets to finish when the server shuts down in
/// milliseconds. 15 seconds by default.
///
/// HTTP/1 connections finish the request they are serving, WebSockets are sent
/// a going-away close frame and HTTP/2 connections send GOAWAY and wait for
/// their open streams. A connection still open once the time is up is closed.
///
/// This only happens when the server runs in the supervision tree of an OTP
/// application. One started from `main`, even under a supervisor, is killed
/// with the VM instead.
pub fn shutdown_timeout(builder: Builder, milliseconds: Int) -> Builder {
  Builder(..builder, shutdown_timeout: milliseconds)
}

/// Set the most bytes a single socket read buffers. 64 KiB by default.
///
/// A larger buffer lets one read take in more at once which pays off when
/// clients send large bodies.
pub fn buffer_size(builder: Builder, bytes: Int) -> Builder {
  Builder(..builder, buffer_size: bytes)
}

/// Set the response sent when the handler crashes. By default that is an empty
/// 500.
///
/// The body must be `Bytes`, `Text` or `Empty`. Any other body is replaced with
/// `Empty` and logged as a warning when the server starts.
///
/// # Examples
///
/// ```gleam
/// response.new(500)
/// |> response.set_header("content-type", "text/html")
/// |> response.set_body(ewe.Text("<h1>Something went wrong</h1>"))
/// |> ewe.on_crash(builder, _)
/// ```
pub fn on_crash(
  builder: Builder,
  on_crash: response.Response(Body),
) -> Builder {
  Builder(..builder, on_crash:)
}

/// Set the limits and timeouts applied to every HTTP/1 connection.
pub fn with_http1(builder: Builder, options: Http1Options) -> Builder {
  Builder(..builder, http1: options)
}

/// Set the limits and timeouts applied to every HTTP/2 connection.
pub fn with_http2(builder: Builder, options: Http2Options) -> Builder {
  Builder(..builder, http2: options)
}

/// Require clients to present a certificate signed by the given authority.
/// Clients that do not provide the certificates are refused.
///
/// This requires the TLS enabled.
pub fn with_client_verification(
  builder: Builder,
  verification: ClientVerification,
) -> Builder {
  Builder(..builder, client_verification: option.Some(verification))
}

fn to_internal_crash_response(
  crash: response.Response(Body),
) -> response.Response(connection.Body) {
  let body = case crash.body {
    Bytes(_tree) | Text(_text) | Empty -> to_internal_body(crash.body)

    File(_file) | Streaming(_stream) | Sse(_sse) | Websocket(_websocket) -> {
      logging.log(
        logging.Warning,
        "The on_crash body must be Bytes, Text or Empty, using Empty instead",
      )
      connection.Empty
    }
  }

  response.set_body(crash, body)
}

fn to_internal_body(body: Body) -> connection.Body {
  case body {
    Bytes(tree) -> connection.Bytes(tree)
    Text(text) -> connection.Text(text)
    Empty -> connection.Empty
    File(file) -> connection.File(file)
    Streaming(streaming) -> connection.Streaming(streaming)
    Sse(sse) -> connection.Sse(sse)
    Websocket(websocket) -> connection.Websocket(websocket)
  }
}

/// Start the server, running the `on_start` function once it is listening.
///
/// The started data is the address the server listens on. To put the server
/// under a supervision tree use `supervised` instead.
///
/// # Examples
///
/// ```gleam
/// let assert Ok(actor.Started(data: address, ..)) =
///   ewe.new(handler: handle_request)
///   |> ewe.listening_random
///   |> ewe.quiet
///   |> ewe.start
///
/// address
/// // -> TcpSocketAddress(IpV4(127, 0, 0, 1), 54321)
/// ```
pub fn start(
  builder: Builder,
) -> Result(actor.Started(SocketAddress), actor.StartError) {
  let application_handler =
    connection.Handler(
      respond: fn(request) {
        let response = builder.handler(request)
        response.set_body(response, to_internal_body(response.body))
      },
      on_crash: to_internal_crash_response(builder.on_crash),
    )

  let shutdown_timeout =
    at_least(
      builder.shutdown_timeout,
      1,
      http2_connection.default_shutdown_timeout_ms,
      "shutdown_timeout",
    )

  let server_builder =
    tup.new(
      on_init: handler.on_init(
        application_handler,
        to_internal_http1_options(builder.http1),
        to_internal_http2_options(builder.http2, shutdown_timeout),
      ),
      handler: handler.handle_message,
      on_close: handler.on_close,
    )
    |> tup.shutdown_timeout(shutdown_timeout)
    |> tup.buffer_size(at_least(
      builder.buffer_size,
      1,
      default_buffer_size,
      "buffer_size",
    ))

  let server_builder = case builder.name {
    option.Some(name) -> tup.named(server_builder, name)
    option.None -> server_builder
  }

  let server_builder = case builder.tls {
    option.Some(tls) ->
      to_internal_tls(tls, builder.client_verification)
      |> tup.with_tls(server_builder, _)
    option.None -> server_builder
  }

  let server_builder = case builder.bind_target {
    TcpBind(interface:, port:, ipv6:) -> {
      let server_builder =
        tup.listening(server_builder, on: tup.Tcp(interface:, port:))

      case ipv6 {
        True -> tup.force_ipv6(server_builder)
        False -> server_builder
      }
    }

    UnixBind(path:) -> tup.listening(server_builder, on: tup.Unix(path:))
  }

  use started <- result.map(over: tup.start(server_builder))
  let actor.Started(pid:, data: endpoint) = started
  let address = from_internal_endpoint(endpoint)

  let scheme = case builder.tls {
    option.Some(_tls) -> http.Https
    option.None -> http.Http
  }
  builder.on_start(scheme, address)

  actor.Started(pid:, data: address)
}

/// Create a child specification for the server so that it can be added to a
/// supervision tree.
pub fn supervised(
  builder: Builder,
) -> supervision.ChildSpecification(SocketAddress) {
  fn() { start(builder) }
  |> supervision.supervisor
}

/// The reason a file could not be prepared by the `file` function.
pub type FileError {
  /// There is nothing at the given path.
  NotFound
  /// The path is a directory.
  IsDirectory
  /// The server is not permitted to read the file.
  AccessDenied
  /// The file could not be opened or measured for a reason ewe does not name.
  UnknownError
  /// The offset is negative or past the end of the file.
  InvalidOffset
  /// The limit is negative.
  InvalidLimit
}

fn from_internal_file_error(error: file.FileError) -> FileError {
  case error {
    file.NotFound -> NotFound
    file.IsDirectory -> IsDirectory
    file.AccessDenied -> AccessDenied
    file.UnknownError -> UnknownError
    file.InvalidOffset -> InvalidOffset
    file.InvalidLimit -> InvalidLimit
  }
}

/// Create a response body from a file on the disc.
///
/// The offset and limit are in bytes and serve a range of the file. Leave
/// either as `None` to start at the beginning or to run to the end.
///
/// How the file reaches the client depends on the protocol. HTTP/1 lets the
/// kernel copy it straight to the socket and falls back to reading it in 64kb
/// pieces when TLS is enabled. HTTP/2 reads a file at or below the
/// `file_read_threshold` of `Http2Options` into memory and frames it and
/// streams anything larger from the disc.
///
/// # Examples
///
/// ```gleam
/// let assert Ok(body) =
///   ewe.file(request.body, "/tmp/report.pdf", offset: None, limit: None)
///
/// response.new(200)
/// |> response.set_header("content-type", "application/pdf")
/// |> response.set_body(body)
/// ```
pub fn file(
  connection: Connection,
  path: String,
  offset offset: option.Option(Int),
  limit limit: option.Option(Int),
) -> Result(Body, FileError) {
  case file.prepare(connection, path, offset, limit) {
    Ok(file) -> Ok(File(file))
    Error(error) -> Error(from_internal_file_error(error))
  }
}

/// The reason a request body could not be read.
pub type BodyError {
  /// The body is larger than the limit that was given.
  BodyTooLarge
  /// The body could not be read to the end. The connection dropped, the read
  /// timed out or the chunked framing was malformed.
  InvalidBody
}

fn from_internal_body_error(error: body.BodyError) -> BodyError {
  case error {
    body.BodyTooLarge -> BodyTooLarge
    body.InvalidBody -> InvalidBody
  }
}

/// Read the entire request body into memory up to the given limit in bytes.
///
/// Trailer fields are appended after the original headers in the returned
/// request.
///
/// Use `read_body_chunk` instead if the body may be too large to hold in memory.
///
/// # Examples
///
/// ```gleam
/// case ewe.read_body(request, limit: 1_048_576) {
///   Ok(request) -> handle(request.body)
///   Error(_body_error) -> response.new(400) |> response.set_body(ewe.Empty)
/// }
/// ```
pub fn read_body(
  req: request.Request(Connection),
  limit limit: Int,
) -> Result(request.Request(BitArray), BodyError) {
  let read = case req.body {
    connection.Http1(connection) ->
      http1.read_body(connection, limit)
      |> result.map_error(from_internal_body_error)
    connection.Http2(connection) ->
      http2_connection.read_body(connection, limit)
      |> result.map_error(from_internal_body_error)
  }

  use #(body, trailers) <- result.map(read)

  request.Request(..req, headers: with_trailers(req, trailers), body:)
}

fn with_trailers(
  req: request.Request(a),
  trailers: List(#(String, String)),
) -> List(#(String, String)) {
  case trailers {
    [] -> req.headers
    _trailers -> list.append(req.headers, trailers)
  }
}

/// The result of a single call to `read_body_chunk`.
pub type ReadEvent {
  /// A piece of the body along with the request to pass to the next call.
  Chunk(data: BitArray, request: request.Request(Connection))
  /// The body has been read to the end.
  ///
  /// Trailer fields are appended after the original headers. The request
  /// no longer carries a connection.
  Done(request: request.Request(Nil))
}

/// Read the request body a chunk at a time, taking up to `max_chunk_bytes` per
/// call and refusing a body larger than `limit` bytes in total.
///
/// Each `Chunk` carries the request to use for the next call. Keep going until
/// you receive `Done`.
///
/// # Examples
///
/// ```gleam
/// fn count(request: request.Request(ewe.Connection), total: Int) -> Int {
///   case ewe.read_body_chunk(request, max_chunk_bytes: 4096, limit: 10_000_000) {
///     Ok(ewe.Chunk(data:, request:)) ->
///       count(request, total + bit_array.byte_size(data))
///     Ok(ewe.Done(_request)) -> total
///     Error(_body_error) -> total
///   }
/// }
/// ```
pub fn read_body_chunk(
  req: request.Request(Connection),
  max_chunk_bytes max_chunk_bytes: Int,
  limit limit: Int,
) -> Result(ReadEvent, BodyError) {
  let max_chunk_bytes = int.max(max_chunk_bytes, 1)

  case req.body {
    connection.Http1(connection) ->
      case http1.read_body_chunk(connection, max_chunk_bytes:, limit:) {
        Ok(http1.Chunk(data, connection)) ->
          Ok(request_body_chunk_event(req, data, connection.Http1(connection)))
        Ok(http1.Done(trailers)) -> Ok(request_body_done_event(req, trailers))
        Error(error) -> Error(from_internal_body_error(error))
      }

    connection.Http2(connection) -> {
      let body_read =
        http2_connection.read_body_chunk(connection, max_chunk_bytes:, limit:)

      case body_read {
        Ok(http2_connection.Chunk(data, connection)) ->
          Ok(request_body_chunk_event(req, data, connection.Http2(connection)))
        Ok(http2_connection.Done(trailers)) ->
          Ok(request_body_done_event(req, trailers))
        Error(error) -> Error(from_internal_body_error(error))
      }
    }
  }
}

fn request_body_chunk_event(
  req: request.Request(Connection),
  data: BitArray,
  body: Connection,
) -> ReadEvent {
  Chunk(data, request.set_body(req, body))
}

fn request_body_done_event(
  req: request.Request(Connection),
  trailers: List(#(String, String)),
) -> ReadEvent {
  Done(request.Request(..req, headers: with_trailers(req, trailers), body: Nil))
}

/// The reason a write to the client is not successful.
pub type SendError {
  /// The client is gone or the response has already ended.
  ConnectionClosed
  /// This HTTP/2 stream was reset while the rest of the connection
  /// carries on.
  StreamReset
  /// Over HTTP/1, the client stopped reading for so long that the write timed
  /// out. The connection is closed. Over HTTP/2 this is `ConnectionClosed`.
  SendTimedOut
  /// The socket refused the write for a reason of its own.
  SocketError(reason: SocketReason)
}

/// What the socket said when it refused a write, carried by the `SocketError`
/// variant of `SendError`.
pub type SocketReason {
  /// The kernel has no socket buffer space or memory left to take the write.
  OutOfBuffers
  /// The node is at its file descriptor limit or the whole host is.
  TooManyOpenFiles
  /// The interface the connection runs over is down.
  NetworkDown
  /// There is no route to the client's network.
  NetworkUnreachable
  /// The client's network is reachable but the client's host is not.
  HostUnreachable
  /// The write is larger than the socket will send in one piece.
  MessageTooLarge
  /// The socket refused the write on permission grounds.
  PermissionDenied
  /// The write would have blocked and the socket is not willing to.
  WouldBlock
  /// A signal arrived mid write. Nothing was sent.
  Interrupted
  /// The socket does not support the write as it was made.
  NotSupported
  /// The write failed below the socket in the network stack or the device.
  IoError
  /// The socket reported something ewe does not classify.
  UnknownReason
}

/// Describe a `SendError` in a form that reads inside a log line.
///
/// # Examples
///
/// ```gleam
/// send_error_to_string(ConnectionClosed)
/// // -> "the client is gone"
/// ```
pub fn send_error_to_string(error: SendError) -> String {
  case error {
    ConnectionClosed -> "the client is gone"
    StreamReset -> "the stream was reset"
    SendTimedOut -> "the client stopped reading and the write gave up"
    SocketError(reason:) ->
      "the socket refused the write, " <> socket_reason_to_string(reason)
  }
}

/// Describe a `SocketReason` in a form that reads inside a log line.
///
/// # Examples
///
/// ```gleam
/// socket_reason_to_string(NetworkDown)
/// // -> "the network is down"
/// ```
pub fn socket_reason_to_string(reason: SocketReason) -> String {
  case reason {
    OutOfBuffers -> "no socket buffer space or memory is left"
    TooManyOpenFiles -> "the file descriptor limit is reached"
    NetworkDown -> "the network is down"
    NetworkUnreachable -> "the client's network is unreachable"
    HostUnreachable -> "the client's host is unreachable"
    MessageTooLarge -> "the write is too large to send in one piece"
    PermissionDenied -> "permission was denied"
    WouldBlock -> "the write would have blocked"
    Interrupted -> "a signal arrived mid write"
    NotSupported -> "the socket does not support the write"
    IoError -> "the network stack or the device failed"
    UnknownReason -> "for a reason ewe does not classify"
  }
}

fn from_interrupted(interrupted: http2_connection.Interrupted) -> SendError {
  case interrupted {
    http2_connection.EweStreamReset -> StreamReset
    http2_connection.EweConnectionClosed
    | http2_connection.TimedOut
    | http2_connection.StreamEnded -> ConnectionClosed
  }
}

fn to_send_error(error: socket.SocketError) -> SendError {
  case error {
    socket.Closed
    | socket.Econnaborted
    | socket.Econnreset
    | socket.Enotconn
    | socket.Epipe
    | socket.Etimedout
    | socket.Einval
    | socket.Ebadf -> ConnectionClosed
    socket.Timeout -> SendTimedOut
    socket.Enobufs | socket.Enomem -> SocketError(OutOfBuffers)
    socket.Emfile | socket.Enfile -> SocketError(TooManyOpenFiles)
    socket.Enetdown -> SocketError(NetworkDown)
    socket.Enetunreach -> SocketError(NetworkUnreachable)
    socket.Ehostunreach | socket.Ehostdown -> SocketError(HostUnreachable)
    socket.Emsgsize -> SocketError(MessageTooLarge)
    socket.Eacces | socket.Eperm -> SocketError(PermissionDenied)
    socket.Eagain | socket.Ewouldblock -> SocketError(WouldBlock)
    socket.Eintr -> SocketError(Interrupted)
    socket.Enotsup | socket.Unsupported -> SocketError(NotSupported)
    socket.Eio -> SocketError(IoError)

    _remaining -> {
      logging.log(
        logging.Warning,
        "The socket refused a write: " <> socket.describe_error(error),
      )

      SocketError(UnknownReason)
    }
  }
}

/// A handle for writing the body of a streamed response.
pub type ResponseWriter =
  connection.ResponseWriter

/// Set the body of a response to be a streamed body.
///
/// Finish the body with `finish_chunk`, `finish_response` or
/// `finish_with_trailers`. Returning without finishing leaves
/// the body cut short: HTTP/1.1 closes the connection without the final chunk
/// and HTTP/2 resets the stream, so the client does not mistake the partial
/// body for a complete one.
///
/// # Examples
///
/// ```gleam
/// response.new(200)
/// |> response.set_header("content-type", "text/plain")
/// |> ewe.stream_response(fn(writer) {
///   use writer <- result.try(ewe.send_chunk(writer, <<"Hello, ">>))
///   ewe.finish_chunk(writer, <<"Joe!">>)
/// })
/// ```
pub fn stream_response(
  response: response.Response(a),
  handler: fn(ResponseWriter) -> Result(Nil, SendError),
) -> response.Response(Body) {
  let stream = fn(writer) {
    let _callback_result = handler(writer)
    Nil
  }

  response.set_body(response, Streaming(connection.StreamHandler(stream)))
}

/// Send one chunk of a streamed response body. The writer is handed back so
/// that it can be threaded into the next call.
///
/// For the last chunk use `finish_chunk` instead which closes the body in the
/// same write.
pub fn send_chunk(
  writer: ResponseWriter,
  chunk: BitArray,
) -> Result(ResponseWriter, SendError) {
  case writer {
    connection.Http1Writer(writer) ->
      encoder.send_chunk(writer, chunk)
      |> result.map(connection.Http1Writer)
      |> result.map_error(to_send_error)

    connection.Http2Writer(writer) ->
      http2_worker.send_chunk(writer, chunk)
      |> result.map(connection.Http2Writer)
      |> result.map_error(from_interrupted)
  }
}

/// Send the last chunk of a streamed response body and close the body.
pub fn finish_chunk(
  writer: ResponseWriter,
  chunk: BitArray,
) -> Result(Nil, SendError) {
  case writer {
    connection.Http1Writer(writer) ->
      encoder.finish_chunk(writer, chunk) |> result.map_error(to_send_error)
    connection.Http2Writer(writer) ->
      http2_worker.finish_chunk(writer, chunk)
      |> result.map_error(from_interrupted)
  }
}

/// Close a streamed response body without sending any more data. Use
/// `finish_chunk` instead if there is one last chunk to send.
pub fn finish_response(writer: ResponseWriter) -> Result(Nil, SendError) {
  case writer {
    connection.Http1Writer(writer) ->
      encoder.finish_response(writer) |> result.map_error(to_send_error)
    connection.Http2Writer(writer) ->
      http2_worker.finish_response(writer) |> result.map_error(from_interrupted)
  }
}

/// Finish a streamed response with trailer fields after the last body bytes.
///
/// Provide lowercase field names. Ewe also skips reserved fields and omits
/// trailers on HTTP/1.0.
///
/// ```gleam
/// let response = response.new(200)
///   |> response.set_header("content-type", "application/grpc")
/// use writer <- ewe.stream_response(response)
/// use writer <- result.try(ewe.send_chunk(writer, encoded_message))
/// ewe.finish_with_trailers(writer, [#("grpc-status", "0")])
/// ```
pub fn finish_with_trailers(
  writer: ResponseWriter,
  trailers: List(#(String, String)),
) -> Result(Nil, SendError) {
  case writer, trailers {
    _writer, [] -> finish_response(writer)
    connection.Http1Writer(output), _fields ->
      case output.framing {
        http1_connection.CloseDelimitedStream -> finish_response(writer)
        http1_connection.ChunkedStream ->
          encoder.finish_with_trailers(output, trailers)
          |> result.map_error(to_send_error)
      }
    connection.Http2Writer(output), _fields ->
      http2_worker.finish_with_trailers(output, trailers)
      |> result.map_error(from_interrupted)
  }
}

/// What a WebSocket or a Server-Sent Events stream does once the handler has
/// dealt with a message.
///
/// Create one with `continue`, `continue_with_selector`, `stop` or
/// `stop_abnormal`.
pub opaque type Next(user_state, user_message) {
  Continue(user_state, option.Option(process.Selector(user_message)))
  Stop
  StopAbnormal(reason: String)
}

/// Carry on handling further messages with the given state and the selector
/// the connection already uses.
pub fn continue(user_state: user_state) -> Next(user_state, user_message) {
  Continue(user_state, option.None)
}

/// Carry on using the given selector from here on.
pub fn continue_with_selector(
  user_state: user_state,
  selector: process.Selector(user_message),
) -> Next(user_state, user_message) {
  Continue(user_state, option.Some(selector))
}

/// End the connection. To tell a WebSocket client the reason use
/// `send_close_frame` instead.
pub fn stop() -> Next(user_state, user_message) {
  Stop
}

/// End the connection and exit its process abnormally with the given reason.
pub fn stop_abnormal(reason: String) -> Next(user_state, user_message) {
  StopAbnormal(reason)
}

fn to_internal_next(
  next: Next(user_state, user_message),
) -> connection.Next(user_state, user_message) {
  case next {
    Continue(user_state, selector) -> connection.Continue(user_state, selector)
    Stop -> connection.Stop
    StopAbnormal(reason) -> connection.StopAbnormal(reason)
  }
}

/// A handle for sending on an open Server-Sent Events stream.
pub type SseConnection =
  connection.SseConnection

/// A message on a Server-Sent Events stream.
///
/// Create one with `event` or `comment`, then set the rest of its fields with
/// `event_name`, `event_id` and `event_retry`.
pub type SseEvent =
  sse.Event

/// Create an event carrying the given data.
///
/// Data spanning several lines is sent as the repeated `data:` fields that the
/// client joins back together.
///
/// # Examples
///
/// ```gleam
/// event("Hello, Joe!")
/// |> event_name("greeting")
/// |> event_id("1")
/// ```
pub fn event(data: String) -> SseEvent {
  sse.Event(..sse.new(), data: option.Some(data))
}

/// Create a comment.
///
/// Sending one every so often is the usual way to keep an idle stream from
/// being closed by a proxy in between.
pub fn comment(text: String) -> SseEvent {
  sse.Event(..sse.new(), comment: option.Some(text))
}

/// Set the name of an event which clients use to route it to a listener.
pub fn event_name(event: SseEvent, name: String) -> SseEvent {
  sse.Event(..event, name: option.Some(name))
}

/// Set the ID of an event. A reconnecting client sends the last ID it saw back
/// in the `last-event-id` header.
pub fn event_id(event: SseEvent, id: String) -> SseEvent {
  sse.Event(..event, id: option.Some(id))
}

/// Set how long, in milliseconds, the client waits before reconnecting.
pub fn event_retry(event: SseEvent, retry: Int) -> SseEvent {
  sse.Event(..event, retry: option.Some(retry))
}

/// Send an event to the client of a Server-Sent Events stream.
pub fn send_event(
  conn: SseConnection,
  event: SseEvent,
) -> Result(Nil, SendError) {
  case conn {
    connection.Http1Sse(conn) ->
      http1_sse.send(conn, event) |> result.map_error(to_send_error)
    connection.Http2Sse(conn) ->
      http2_sse.send(conn, event) |> result.map_error(from_interrupted)
  }
}

/// Set the body of a response to a Server-Sent Events stream which runs until
/// the handler stops it or the client goes away.
///
/// - `on_init` is called once with a selector to add whatever the rest of your
///   program sends this stream to and returns the starting state along with
///   that selector.
/// - `handler` is called for each message the selector selects.
/// - `on_close` is called once with the last state after the stream has ended.
///
/// The `content-type` and `cache-control` headers the stream needs are set by
/// ewe.
///
/// On HTTP/1.1 the connection can carry another request afterwards as long as
/// the handler ended the stream itself and the client sent nothing during the
/// connection.
///
/// # Examples
///
/// ```gleam
/// response.new(200)
/// |> ewe.sse(
///   on_init: fn(_conn, selector) {
///     let client = process.new_subject()
///     pubsub.subscribe(pubsub, client)
///     #(0, process.select(selector, client))
///   },
///   handler: fn(conn, sent, message) {
///     case ewe.send_event(conn, ewe.event(message)) {
///       Ok(Nil) -> ewe.continue(sent + 1)
///       Error(_send_error) -> ewe.stop()
///     }
///   },
///   on_close: fn(_sent) { Nil },
/// )
/// ```
pub fn sse(
  response: response.Response(a),
  on_init on_init: fn(SseConnection, process.Selector(user_message)) ->
    #(user_state, process.Selector(user_message)),
  handler handler: fn(SseConnection, user_state, user_message) ->
    Next(user_state, user_message),
  on_close on_close: fn(user_state) -> Nil,
) -> response.Response(Body) {
  let handler = fn(conn, state, message) {
    handler(conn, state, message) |> to_internal_next
  }

  let stream = fn(conn) {
    case conn {
      connection.Http1Sse(conn) ->
        http1_sse.run(conn, on_init, handler, on_close)
      connection.Http2Sse(conn) ->
        http2_sse.run(conn, on_init, handler, on_close)
    }
  }

  response.set_body(response, Sse(connection.SseHandler(stream)))
}

/// A handle for sending frames on an open WebSocket.
pub type WebsocketConnection =
  connection.WebsocketConnection

/// A message reaching a WebSocket handler.
///
/// Ping and pong frames are answered by the server.
pub type WebsocketMessage(user_message) {
  /// A text frame from the client with the valid UTF-8 payload.
  TextFrame(text: String)
  /// A binary frame from the client.
  BinaryFrame(data: BitArray)
  /// A message picked up by the selector.
  UserMessage(message: user_message)
}

fn from_internal_websocket_message(
  message: websocket.Message(user_message),
) -> WebsocketMessage(user_message) {
  case message {
    websocket.TextMessage(text) -> TextFrame(text)
    websocket.BinaryMessage(data) -> BinaryFrame(data)
    websocket.UserMessage(message) -> UserMessage(message)
  }
}

/// The reason a WebSocket is being closed, sent to the client in the close
/// frame.
pub type CloseReason {
  /// Close without saying why.
  NoCloseReason
  /// Close with a status code and a description.
  CloseReason(code: CloseCode, reason: String)
}

/// The status code a close frame carries.
pub type CloseCode {
  /// The connection is closing normally (1000).
  NormalClosure
  /// The endpoint is going away, can be a server shutdown or a client going
  /// away (1001).
  GoingAway
  /// The other end broke the protocol (1002).
  ProtocolError
  /// Data arrived that this endpoint cannot accept (1003).
  UnsupportedData
  /// A message's data did not fit its type (1007).
  InvalidPayloadData
  /// The other end broke your rules when no more specific code applies (1008).
  PolicyViolation
  /// A message was larger than this endpoint will handle (1009).
  MessageTooBig
  /// An extension the client required was not negotiated (1010).
  MandatoryExtension
  /// Something went wrong (1011).
  InternalError
  /// The server is restarting and clients may reconnect shortly (1012).
  ServiceRestart
  /// The server is overloaded and the client should retry later (1013).
  TryAgainLater
  /// An upstream server answered badly (1014).
  BadGateway
  /// An application specific code which must be between 3000 and 4999.
  ApplicationCode(code: Int)
}

fn to_internal_close_reason(reason: CloseReason) -> websocks.CloseReason {
  case reason {
    NoCloseReason -> websocks.NoCloseReason
    CloseReason(code:, reason:) ->
      websocks.CloseReason(to_internal_close_code(code), reason)
  }
}

fn to_internal_close_code(code: CloseCode) -> websocks.CloseCode {
  case code {
    NormalClosure -> websocks.NormalClosure
    GoingAway -> websocks.GoingAway
    ProtocolError -> websocks.ProtocolError
    UnsupportedData -> websocks.UnsupportedData
    InvalidPayloadData -> websocks.InvalidPayloadData
    PolicyViolation -> websocks.PolicyViolation
    MessageTooBig -> websocks.MessageTooBig
    MandatoryExtension -> websocks.MandatoryExtension
    InternalError -> websocks.InternalError
    ServiceRestart -> websocks.ServiceRestart
    TryAgainLater -> websocks.TryAgainLater
    BadGateway -> websocks.BadGateway
    ApplicationCode(code:) -> websocks.ApplicationCode(code:)
  }
}

/// Send a text frame to the client.
pub fn send_text_frame(
  conn: WebsocketConnection,
  text: String,
) -> Result(Nil, SendError) {
  case conn {
    connection.Http1Websocket(conn) ->
      http1_websocket.send_text_frame(conn, text)
      |> result.map_error(to_send_error)
    connection.Http2Websocket(conn) ->
      http2_websocket.send_text_frame(conn, text)
      |> result.map_error(from_interrupted)
  }
}

/// Send a binary frame to the client.
pub fn send_binary_frame(
  conn: WebsocketConnection,
  data: BitArray,
) -> Result(Nil, SendError) {
  case conn {
    connection.Http1Websocket(conn) ->
      http1_websocket.send_binary_frame(conn, data)
      |> result.map_error(to_send_error)
    connection.Http2Websocket(conn) ->
      http2_websocket.send_binary_frame(conn, data)
      |> result.map_error(from_interrupted)
  }
}

/// Start the closing handshake and end the WebSocket.
///
/// Return the value this gives back from your handler. No frame can be sent
/// after it.
///
/// # Examples
///
/// ```gleam
/// ewe.send_close_frame(conn, ewe.CloseReason(ewe.GoingAway, "shutting down"))
/// ```
pub fn send_close_frame(
  conn: WebsocketConnection,
  reason: CloseReason,
) -> Next(user_state, user_message) {
  case conn {
    connection.Http1Websocket(conn) -> {
      let _sent =
        http1_websocket.send_close_frame(conn, to_internal_close_reason(reason))
      Nil
    }

    connection.Http2Websocket(conn) -> {
      let _sent =
        http2_websocket.send_close_frame(conn, to_internal_close_reason(reason))
      Nil
    }
  }

  Stop
}

/// Upgrade the request to a WebSocket which runs until the handler stops it or
/// the client goes away.
///
/// - `on_init` is called once with a selector to add whatever the rest of your
///   program sends this connection to and returns the starting state along
///   with that selector.
/// - `handler` is called for each frame from the client and each message the
///   selector picks up.
/// - `on_close` is called once with the last state after the WebSocket has
///   ended.
///
/// A request that is not a valid handshake is answered with status code 400:
/// Bad Request.
///
/// # Examples
///
/// ```gleam
/// ewe.websocket(
///   request:,
///   on_init: fn(_conn, selector) { #(0, selector) },
///   handler: fn(conn, count, message) {
///     case message {
///       ewe.TextFrame(text) -> {
///         let assert Ok(Nil) = ewe.send_text_frame(conn, text)
///         ewe.continue(count + 1)
///       }
///       ewe.BinaryFrame(_data) | ewe.UserMessage(_message) ->
///         ewe.continue(count)
///     }
///   },
///   on_close: fn(_count) { Nil },
/// )
/// ```
pub fn websocket(
  request request: request.Request(Connection),
  on_init on_init: fn(WebsocketConnection, process.Selector(user_message)) ->
    #(user_state, process.Selector(user_message)),
  handler handler: fn(
    WebsocketConnection,
    user_state,
    WebsocketMessage(user_message),
  ) -> Next(user_state, user_message),
  on_close on_close: fn(user_state) -> Nil,
) -> response.Response(Body) {
  let handler = fn(conn, state, message) {
    handler(conn, state, from_internal_websocket_message(message))
    |> to_internal_next
  }

  let run_session = fn(conn) {
    case conn {
      connection.Http1Websocket(conn) ->
        http1_websocket.run(conn, on_init, handler, on_close)
      connection.Http2Websocket(conn) ->
        http2_websocket.run(conn, on_init, handler, on_close)
    }
  }

  case request.body {
    connection.Http1(conn) ->
      case http1_websocket.handshake(request.method, conn) {
        Ok(http1_websocket.Handshake(accept_value:, compression:)) -> {
          response.Response(
            status: 101,
            headers: handshake_headers(accept_value, compression),
            body: Websocket(connection.WebsocketSession(
              compression:,
              handler: run_session,
            )),
          )
        }

        Error(error) -> {
          logging.log(
            logging.Debug,
            "Rejected a WebSocket handshake: "
              <> http1_websocket.handshake_error_to_string(error),
          )

          response.set_body(response.new(400), Empty)
        }
      }

    connection.Http2(conn) ->
      case http2_websocket.handshake(request, conn.connect_protocol) {
        Ok(http2_websocket.Handshake(compression:)) -> {
          response.Response(
            status: 200,
            headers: extension_headers(compression),
            body: Websocket(connection.WebsocketSession(
              compression:,
              handler: run_session,
            )),
          )
        }

        Error(error) -> {
          logging.log(
            logging.Debug,
            "Rejected a WebSocket handshake: "
              <> http2_websocket.handshake_error_to_string(error),
          )

          response.set_body(response.new(400), Empty)
        }
      }
  }
}

fn handshake_headers(
  accept: String,
  compression: option.Option(websocks.CompressionExtensions),
) -> List(#(String, String)) {
  [
    #("connection", "upgrade"),
    #("upgrade", "websocket"),
    #("sec-websocket-accept", accept),
    ..extension_headers(compression)
  ]
}

fn extension_headers(
  compression: option.Option(websocks.CompressionExtensions),
) -> List(#(String, String)) {
  case compression {
    option.Some(extensions) -> [
      #("sec-websocket-extensions", compression_header(extensions)),
    ]

    option.None -> []
  }
}

fn compression_header(extensions: websocks.CompressionExtensions) -> String {
  let websocks.CompressionExtensions(
    client_no_context_takeover:,
    client_max_window_bits:,
    server_no_context_takeover:,
    server_max_window_bits:,
  ) = extensions

  ["permessage-deflate"]
  |> append_flag(client_no_context_takeover, "client_no_context_takeover")
  |> append_flag(server_no_context_takeover, "server_no_context_takeover")
  |> append_window_bits(client_max_window_bits, "client_max_window_bits")
  |> append_window_bits(server_max_window_bits, "server_max_window_bits")
  |> list.reverse
  |> string.join("; ")
}

fn append_flag(
  parameters: List(String),
  enabled: Bool,
  name: String,
) -> List(String) {
  case enabled {
    True -> [name, ..parameters]
    False -> parameters
  }
}

fn append_window_bits(
  parameters: List(String),
  bits: option.Option(Int),
  name: String,
) -> List(String) {
  case bits {
    option.Some(bits) -> [name <> "=" <> int.to_string(bits), ..parameters]
    option.None -> parameters
  }
}
