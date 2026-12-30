import ewe/internal/connection
import ewe/internal/field
import ewe/internal/file
import ewe/internal/http1/connection as http1
import ewe/internal/http1/parser
import gleam/bit_array
import gleam/bytes_tree
import gleam/erlang/process
import gleam/http
import gleam/http/response
import gleam/int
import gleam/list
import gleam/option
import gleam/result
import gleam/string
import tup/socket
import websocks

// Encoding errors -------------------------------------------------------------

pub type EncodeError {
  UnsafeHeader(name: String)
  InvalidStatus(status: Int)
  ConnectTunnelUnsupported
}

pub fn error_to_string(error: EncodeError) -> String {
  case error {
    ConnectTunnelUnsupported -> "HTTP/1 CONNECT tunneling is unsupported"
    UnsafeHeader(name) -> "Handler produced an unsafe response header: " <> name

    InvalidStatus(status) ->
      "A handler answered with status "
      <> int.to_string(status)
      <> ", which cannot end an HTTP/1.1 response"
  }
}

// Response encoding -----------------------------------------------------------

pub opaque type CachedDate {
  CachedDate(date_stamp: Int, line: BitArray)
}

pub type ResponseBodyPlan {
  NoBody
  InlineBody(bytes_tree.BytesTree)
  FileBody(connection.File)
  StreamingBody(
    handler: fn(connection.ResponseWriter) -> Nil,
    framing: http1.StreamFraming,
  )
  SseBody(
    handler: fn(connection.SseConnection) -> connection.Outcome,
    framing: http1.StreamFraming,
  )
  WebsocketBody(
    compression: option.Option(websocks.CompressionExtensions),
    handler: fn(connection.WebsocketConnection) -> connection.Outcome,
  )
}

pub type Encoded {
  Encoded(
    head: bytes_tree.BytesTree,
    keep_alive: http1.KeepAlive,
    body_plan: ResponseBodyPlan,
  )
}

pub fn encode_response(
  response: response.Response(connection.Body),
  method: http.Method,
  version: parser.Version,
  keep_alive: http1.KeepAlive,
  date_cache: option.Option(CachedDate),
) -> Result(#(Encoded, option.Option(CachedDate)), EncodeError) {
  use Nil <- result.try(validate_status(response.status, response.body, method))
  use state <- result.try(encode_headers(
    response.headers,
    reserved(response.body),
  ))

  let #(date_line, date_cache) = refresh_date(date_cache)
  let state =
    EncodeState(
      ..state,
      header_lines: bytes_tree.append(state.header_lines, date_line),
    )

  let keep_alive = http1.and_keep_alive(keep_alive, state.keep_alive)
  let status = response.status

  let encoded = case response.body, status {
    body, 205 -> {
      file.release_body(body)

      with_content_length(state, status, keep_alive, 0, NoBody)
    }

    connection.Websocket(connection.WebsocketSession(compression:, handler:)),
      _status
    -> {
      let head =
        bytes_tree.append(state.header_lines, <<"\r\n">>)
        |> bytes_tree.prepend(status_line(status))

      Encoded(
        head,
        http1.CloseAfterResponse,
        WebsocketBody(compression:, handler:),
      )
    }

    body, 204 | body, 304 -> bodyless(state, status, keep_alive, body)
    body, _status -> encode_body(state, status, keep_alive, version, body)
  }

  let encoded = case method {
    http.Head -> drop_body(encoded)
    _method -> encoded
  }

  Ok(#(encoded, date_cache))
}

fn validate_status(
  status: Int,
  body: connection.Body,
  method: http.Method,
) -> Result(Nil, EncodeError) {
  case method, body {
    http.Connect, _body if status >= 200 && status < 300 ->
      Error(ConnectTunnelUnsupported)
    _method, connection.Websocket(..) -> Ok(Nil)
    _method, _body if status >= 200 && status <= 599 -> Ok(Nil)
    _method, _body -> Error(InvalidStatus(status))
  }
}

type EncodeState {
  EncodeState(header_lines: bytes_tree.BytesTree, keep_alive: http1.KeepAlive)
}

fn encode_body(
  state: EncodeState,
  status: Int,
  keep_alive: http1.KeepAlive,
  version: parser.Version,
  body: connection.Body,
) -> Encoded {
  case body {
    connection.Bytes(tree) ->
      with_content_length(
        state,
        status,
        keep_alive,
        bytes_tree.byte_size(tree),
        InlineBody(tree),
      )

    connection.Text(text) ->
      with_content_length(
        state,
        status,
        keep_alive,
        string.code_unit_size(text),
        InlineBody(bytes_tree.from_string(text)),
      )

    connection.Empty ->
      with_content_length(state, status, keep_alive, 0, NoBody)

    connection.File(data) ->
      with_content_length(
        state,
        status,
        keep_alive,
        data.length,
        FileBody(data),
      )

    connection.Streaming(connection.StreamHandler(handler)) ->
      encode_stream(state, status, keep_alive, version, <<>>, StreamingBody(
        handler,
        _,
      ))
    connection.Sse(connection.SseHandler(handler)) ->
      encode_stream(
        state,
        status,
        keep_alive,
        version,
        <<"content-type: text/event-stream\r\ncache-control: no-cache\r\n">>,
        SseBody(handler, _),
      )
    connection.Websocket(..) -> bodyless(state, status, keep_alive, body)
  }
}

fn drop_body(encoded: Encoded) -> Encoded {
  case encoded.body_plan {
    FileBody(data) -> file.release(data)
    NoBody
    | InlineBody(..)
    | StreamingBody(..)
    | SseBody(..)
    | WebsocketBody(..) -> Nil
  }

  Encoded(..encoded, body_plan: NoBody)
}

fn bodyless(
  state: EncodeState,
  status: Int,
  keep_alive: http1.KeepAlive,
  body: connection.Body,
) -> Encoded {
  file.release_body(body)
  Encoded(build_head(state, status, keep_alive, <<>>), keep_alive, NoBody)
}

fn with_content_length(
  state: EncodeState,
  status: Int,
  keep_alive: http1.KeepAlive,
  length: Int,
  body_plan: ResponseBodyPlan,
) -> Encoded {
  let framing = <<
    "content-length: ",
    int.to_string(length):utf8,
    "\r\n",
  >>

  Encoded(build_head(state, status, keep_alive, framing), keep_alive, body_plan)
}

fn encode_stream(
  state: EncodeState,
  status: Int,
  keep_alive: http1.KeepAlive,
  version: parser.Version,
  headers: BitArray,
  body: fn(http1.StreamFraming) -> ResponseBodyPlan,
) -> Encoded {
  case version {
    parser.Http11 ->
      Encoded(
        build_head(state, status, keep_alive, <<
          headers:bits,
          "transfer-encoding: chunked\r\n",
        >>),
        keep_alive,
        body(http1.ChunkedStream),
      )
    parser.Http10 ->
      Encoded(
        build_head(state, status, http1.CloseAfterResponse, headers),
        http1.CloseAfterResponse,
        body(http1.CloseDelimitedStream),
      )
  }
}

// Response headers ------------------------------------------------------------

type Reserved {
  Framing
  FramingAndSse
  Handshake
}

fn reserved(body: connection.Body) -> Reserved {
  case body {
    connection.Sse(..) -> FramingAndSse
    connection.Websocket(..) -> Handshake
    connection.Bytes(..)
    | connection.Text(..)
    | connection.Empty
    | connection.File(..)
    | connection.Streaming(..) -> Framing
  }
}

fn encode_headers(
  headers: List(#(String, String)),
  reserved: Reserved,
) -> Result(EncodeState, EncodeError) {
  let initial = EncodeState(bytes_tree.new(), http1.KeepAlive)
  use state, #(name, value) <- list.try_fold(headers, initial)

  let lowered_name = name |> bit_array.from_string |> field.lowercase_ascii

  case lowered_name, reserved {
    <<"date">>, _reserved -> Ok(state)
    <<"content-length">>, _reserved | <<"transfer-encoding">>, _reserved ->
      Ok(state)
    _name, Handshake -> append_header(state, name, value)
    <<"content-type">>, FramingAndSse | <<"cache-control">>, FramingAndSse ->
      Ok(state)

    <<"connection">>, _reserved ->
      case field.find_forbidden_response_byte(value) {
        Error(Nil) -> {
          let lowered = value |> bit_array.from_string |> field.lowercase_ascii
          let keep_alive = case field.has_token(lowered, <<"close">>) {
            True -> http1.CloseAfterResponse
            False -> state.keep_alive
          }

          Ok(EncodeState(..state, keep_alive:))
        }

        Ok(_position) -> Error(UnsafeHeader(name))
      }

    _name, _reserved -> append_header(state, name, value)
  }
}

fn append_header(
  state: EncodeState,
  name: String,
  value: String,
) -> Result(EncodeState, EncodeError) {
  let name_check = field.find_forbidden_response_byte(name)
  let value_check = field.find_forbidden_response_byte(value)

  case name_check, value_check {
    Error(Nil), Error(Nil) -> {
      let tree =
        bytes_tree.append_string(state.header_lines, name)
        |> bytes_tree.append(<<": ", value:utf8, "\r\n">>)

      Ok(EncodeState(..state, header_lines: tree))
    }

    _name, _value -> Error(UnsafeHeader(name))
  }
}

fn build_head(
  state: EncodeState,
  status: Int,
  keep_alive: http1.KeepAlive,
  framing_headers: BitArray,
) -> bytes_tree.BytesTree {
  let connection_header = case keep_alive {
    http1.KeepAlive -> <<"connection: keep-alive\r\n">>
    http1.CloseAfterResponse -> <<"connection: close\r\n">>
  }

  state.header_lines
  |> bytes_tree.append(connection_header)
  |> bytes_tree.append(framing_headers)
  |> bytes_tree.append(<<"\r\n">>)
  |> bytes_tree.prepend(status_line(status))
}

// Status lines and built-in responses -----------------------------------------

pub const continue_response = <<"HTTP/1.1 100 Continue\r\n\r\n">>

pub fn error_response(status: Int) -> bytes_tree.BytesTree {
  EncodeState(
    bytes_tree.from_bit_array(date_line(date())),
    http1.CloseAfterResponse,
  )
  |> build_head(status, http1.CloseAfterResponse, <<
    "content-length: 0\r\n",
  >>)
}

fn status_line(status: Int) -> BitArray {
  case status {
    100 -> <<"HTTP/1.1 100 Continue\r\n">>
    101 -> <<"HTTP/1.1 101 Switching Protocols\r\n">>
    102 -> <<"HTTP/1.1 102 Processing\r\n">>
    103 -> <<"HTTP/1.1 103 Early Hints\r\n">>
    200 -> <<"HTTP/1.1 200 OK\r\n">>
    201 -> <<"HTTP/1.1 201 Created\r\n">>
    202 -> <<"HTTP/1.1 202 Accepted\r\n">>
    203 -> <<"HTTP/1.1 203 Non-Authoritative Information\r\n">>
    204 -> <<"HTTP/1.1 204 No Content\r\n">>
    205 -> <<"HTTP/1.1 205 Reset Content\r\n">>
    206 -> <<"HTTP/1.1 206 Partial Content\r\n">>
    207 -> <<"HTTP/1.1 207 Multi-Status\r\n">>
    208 -> <<"HTTP/1.1 208 Already Reported\r\n">>
    226 -> <<"HTTP/1.1 226 IM Used\r\n">>
    300 -> <<"HTTP/1.1 300 Multiple Choices\r\n">>
    301 -> <<"HTTP/1.1 301 Moved Permanently\r\n">>
    302 -> <<"HTTP/1.1 302 Found\r\n">>
    303 -> <<"HTTP/1.1 303 See Other\r\n">>
    304 -> <<"HTTP/1.1 304 Not Modified\r\n">>
    305 -> <<"HTTP/1.1 305 Use Proxy\r\n">>
    307 -> <<"HTTP/1.1 307 Temporary Redirect\r\n">>
    308 -> <<"HTTP/1.1 308 Permanent Redirect\r\n">>
    400 -> <<"HTTP/1.1 400 Bad Request\r\n">>
    401 -> <<"HTTP/1.1 401 Unauthorized\r\n">>
    402 -> <<"HTTP/1.1 402 Payment Required\r\n">>
    403 -> <<"HTTP/1.1 403 Forbidden\r\n">>
    404 -> <<"HTTP/1.1 404 Not Found\r\n">>
    405 -> <<"HTTP/1.1 405 Method Not Allowed\r\n">>
    406 -> <<"HTTP/1.1 406 Not Acceptable\r\n">>
    407 -> <<"HTTP/1.1 407 Proxy Authentication Required\r\n">>
    408 -> <<"HTTP/1.1 408 Request Timeout\r\n">>
    409 -> <<"HTTP/1.1 409 Conflict\r\n">>
    410 -> <<"HTTP/1.1 410 Gone\r\n">>
    411 -> <<"HTTP/1.1 411 Length Required\r\n">>
    412 -> <<"HTTP/1.1 412 Precondition Failed\r\n">>
    413 -> <<"HTTP/1.1 413 Content Too Large\r\n">>
    414 -> <<"HTTP/1.1 414 URI Too Long\r\n">>
    415 -> <<"HTTP/1.1 415 Unsupported Media Type\r\n">>
    416 -> <<"HTTP/1.1 416 Range Not Satisfiable\r\n">>
    417 -> <<"HTTP/1.1 417 Expectation Failed\r\n">>
    418 -> <<"HTTP/1.1 418 I'm a Teapot\r\n">>
    421 -> <<"HTTP/1.1 421 Misdirected Request\r\n">>
    422 -> <<"HTTP/1.1 422 Unprocessable Content\r\n">>
    423 -> <<"HTTP/1.1 423 Locked\r\n">>
    424 -> <<"HTTP/1.1 424 Failed Dependency\r\n">>
    425 -> <<"HTTP/1.1 425 Too Early\r\n">>
    426 -> <<"HTTP/1.1 426 Upgrade Required\r\n">>
    428 -> <<"HTTP/1.1 428 Precondition Required\r\n">>
    429 -> <<"HTTP/1.1 429 Too Many Requests\r\n">>
    431 -> <<"HTTP/1.1 431 Request Header Fields Too Large\r\n">>
    451 -> <<"HTTP/1.1 451 Unavailable For Legal Reasons\r\n">>
    500 -> <<"HTTP/1.1 500 Internal Server Error\r\n">>
    501 -> <<"HTTP/1.1 501 Not Implemented\r\n">>
    502 -> <<"HTTP/1.1 502 Bad Gateway\r\n">>
    503 -> <<"HTTP/1.1 503 Service Unavailable\r\n">>
    504 -> <<"HTTP/1.1 504 Gateway Timeout\r\n">>
    505 -> <<"HTTP/1.1 505 HTTP Version Not Supported\r\n">>
    506 -> <<"HTTP/1.1 506 Variant Also Negotiates\r\n">>
    507 -> <<"HTTP/1.1 507 Insufficient Storage\r\n">>
    508 -> <<"HTTP/1.1 508 Loop Detected\r\n">>
    510 -> <<"HTTP/1.1 510 Not Extended\r\n">>
    511 -> <<"HTTP/1.1 511 Network Authentication Required\r\n">>
    _other -> <<"HTTP/1.1 ", int.to_string(status):utf8, " \r\n">>
  }
}

// Date header -----------------------------------------------------------------

fn refresh_date(
  cache: option.Option(CachedDate),
) -> #(BitArray, option.Option(CachedDate)) {
  case gnomon_stamp(), cache {
    Ok(stamp), option.Some(CachedDate(date_stamp: cached_stamp, line:))
      if stamp == cached_stamp
    -> #(line, cache)

    Ok(stamp), _cache -> {
      let line = date_line(date_at(stamp))
      #(line, option.Some(CachedDate(date_stamp: stamp, line:)))
    }

    Error(Nil), _cache -> #(date_line(date()), option.None)
  }
}

fn date_line(value: BitArray) -> BitArray {
  <<"date: ", value:bits, "\r\n">>
}

@external(erlang, "ewe_ffi", "gnomon_stamp")
fn gnomon_stamp() -> Result(Int, Nil)

@external(erlang, "gnomon", "date")
fn date() -> BitArray

@external(erlang, "gnomon", "date")
fn date_at(stamp: Int) -> BitArray

// Streaming responses ---------------------------------------------------------

pub type ResponseWriter =
  http1.ResponseWriter

const last_chunk = <<"0\r\n\r\n">>

pub fn send_chunk(
  writer: ResponseWriter,
  chunk: BitArray,
) -> Result(ResponseWriter, socket.SocketError) {
  case chunk {
    <<>> -> Ok(writer)

    _chunk ->
      frame_stream_chunk(bytes_tree.from_bit_array(chunk), writer.framing)
      |> socket.send(writer.transport, writer.socket, _)
      |> result.replace(writer)
  }
}

pub fn finish_chunk(
  writer: ResponseWriter,
  chunk: BitArray,
) -> Result(Nil, socket.SocketError) {
  let bytes = case writer.framing {
    http1.ChunkedStream ->
      bytes_tree.append(
        frame_stream_chunk(bytes_tree.from_bit_array(chunk), writer.framing),
        last_chunk,
      )

    http1.CloseDelimitedStream -> bytes_tree.from_bit_array(chunk)
  }

  socket.send(writer.transport, writer.socket, bytes)
  |> signal_stream_finished(writer, _)
}

pub fn finish_with_trailers(
  writer: ResponseWriter,
  trailers: List(#(String, String)),
) -> Result(Nil, socket.SocketError) {
  use trailers <- result.try(case field.response_trailers(trailers) {
    Ok(fields) -> Ok(fields)
    Error(Nil) -> {
      let _closed = socket.close(writer.transport, writer.socket)
      Error(socket.Closed)
    }
  })

  let bytes =
    list.fold(
      trailers,
      bytes_tree.from_bit_array(<<"0\r\n">>),
      fn(bytes, trailer) {
        let #(name, value) = trailer
        bytes_tree.append(bytes, <<name:utf8, ": ", value:utf8, "\r\n">>)
      },
    )
    |> bytes_tree.append(<<"\r\n">>)

  socket.send(writer.transport, writer.socket, bytes)
  |> signal_stream_finished(writer, _)
}

pub fn finish_response(
  writer: ResponseWriter,
) -> Result(Nil, socket.SocketError) {
  end_stream(writer.transport, writer.socket, writer.framing)
  |> signal_stream_finished(writer, _)
}

pub fn frame_stream_chunk(
  chunk: bytes_tree.BytesTree,
  framing: http1.StreamFraming,
) -> bytes_tree.BytesTree {
  case framing {
    http1.CloseDelimitedStream -> chunk

    http1.ChunkedStream ->
      case bytes_tree.byte_size(chunk) {
        0 -> chunk

        size ->
          bytes_tree.new()
          |> bytes_tree.append_string(int.to_base16(size))
          |> bytes_tree.append(<<"\r\n">>)
          |> bytes_tree.append_tree(chunk)
          |> bytes_tree.append(<<"\r\n">>)
      }
  }
}

pub fn end_stream(
  transport: socket.Transport,
  socket: socket.Socket,
  framing: http1.StreamFraming,
) -> Result(Nil, socket.SocketError) {
  case framing {
    http1.ChunkedStream ->
      socket.send(transport, socket, bytes_tree.from_bit_array(last_chunk))
    http1.CloseDelimitedStream -> Ok(Nil)
  }
}

fn signal_stream_finished(
  writer: ResponseWriter,
  sent: Result(Nil, socket.SocketError),
) -> Result(Nil, socket.SocketError) {
  let keep_alive = case sent {
    Ok(Nil) -> writer.keep_alive
    Error(_reason) -> http1.CloseAfterResponse
  }

  http1.ResponseStreamFinished(keep_alive:)
  |> process.send(writer.request_signals, _)

  sent
}
