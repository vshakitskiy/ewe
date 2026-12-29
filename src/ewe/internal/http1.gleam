import ewe/internal/body
import ewe/internal/connection
import ewe/internal/file
import ewe/internal/http1/connection as http1
import ewe/internal/http1/encoder
import ewe/internal/http1/parser
import ewe/internal/rescue
import gleam/bit_array
import gleam/bytes_tree
import gleam/erlang/process
import gleam/http
import gleam/http/request
import gleam/http/response
import gleam/int
import gleam/list
import gleam/option
import gleam/result
import logging
import tup
import tup/socket
import websocks

// Connection handling ---------------------------------------------------------

pub type State {
  State(
    handler: connection.Handler,
    connection_messages: process.Subject(connection.ConnectionMessage),
    request_buffer: BitArray,
    idle_timer: process.Timer,
    idle_deadline_ms: Int,
    options: http1.Options,
    date_cache: option.Option(encoder.CachedDate),
  )
}

pub type Next {
  Continue(State)
  Close
  CloseAbnormal(reason: String)
}

pub fn handle_message(state: State, connection: tup.Connection) -> Next {
  case parser.parse(state.request_buffer, state.options) {
    Ok(parser.Complete(head, metadata, remaining)) ->
      handle_request(state, connection, head, metadata, remaining)
    Ok(parser.Incomplete) -> Continue(state)

    Error(error) -> {
      logging.log(
        logging.Error,
        "Failed to parse HTTP/1.x request: " <> parser.error_to_string(error),
      )

      case error {
        parser.BadVersion -> Nil

        _other ->
          parser.error_to_status(error)
          |> encoder.error_response
          |> send_error_response(connection, _)
      }

      Close
    }
  }
}

pub fn rearm_idle_timer(state: State) -> State {
  let remaining = state.idle_deadline_ms - connection.monotonic_ms()

  let idle_timer =
    process.send_after(
      state.connection_messages,
      int.max(0, remaining),
      connection.IdleTimeout(state.idle_deadline_ms),
    )

  State(..state, idle_timer:)
}

fn await_next_request(
  state: State,
  buffer: BitArray,
  connection: tup.Connection,
) -> Next {
  let idle_deadline_ms =
    connection.monotonic_ms() + state.options.idle_timeout_ms
  let state = State(..state, request_buffer: buffer, idle_deadline_ms:)

  case buffer {
    <<>> -> Continue(state)
    _buffer -> handle_message(state, connection)
  }
}

// Request handling ------------------------------------------------------------

fn handle_request(
  state: State,
  connection: tup.Connection,
  head: parser.RequestHead,
  metadata: parser.RequestMetadata,
  remaining: BitArray,
) -> Next {
  let request_signals = process.new_subject()
  let #(transport, socket) = tup.socket(connection)

  let body_reader =
    http1.RequestBodyReader(
      transport:,
      socket:,
      peer: tup.peer(connection),
      request_signals:,
      unread_buffer: remaining,
      framing: metadata.framing,
      bytes_read: 0,
      chunk_bytes_remaining: 0,
      options: state.options,
      upgrade: metadata.upgrade,
      expect_continue: metadata.expect_continue,
    )

  let request = to_request(head, body_reader)

  let handler_result = {
    use <- rescue.run
    state.handler.respond(request)
  }

  case handler_result {
    Error(details) -> {
      logging.log(
        logging.Error,
        "Caught a crash in the request handler: " <> details,
      )

      let _sent =
        respond(
          state,
          connection,
          state.handler.on_crash,
          head,
          http1.CloseAfterResponse,
          request_signals,
        )

      Close
    }

    Ok(response) -> {
      let drained = drain_request_signals(request_signals)
      let RequestRemainder(buffer, body_keep_alive) =
        prepare_request_remainder(body_reader, drained.body, state.options)

      let keep_alive =
        http1.and_keep_alive(metadata.keep_alive, body_keep_alive)

      let sent =
        respond(state, connection, response, head, keep_alive, request_signals)

      case sent {
        Ok(SentKeepAlive(date_cache)) ->
          await_next_request(State(..state, date_cache:), buffer, connection)
        Ok(SentClose) | Error(_reason) -> Close
        Ok(SentAbnormal(reason)) -> CloseAbnormal(reason)
      }
    }
  }
}

fn to_request(
  head: parser.RequestHead,
  body: http1.RequestBodyReader,
) -> request.Request(connection.Connection) {
  let scheme = case body.transport {
    socket.Tcp -> http.Http
    socket.Ssl -> http.Https
  }

  request.Request(
    method: head.method,
    headers: head.headers,
    body: connection.Http1(body),
    scheme:,
    host: head.host,
    port: head.port,
    path: head.path,
    query: head.query,
  )
}

// Sending responses -----------------------------------------------------------

type Sent {
  SentKeepAlive(date_cache: option.Option(encoder.CachedDate))
  SentClose
  SentAbnormal(reason: String)
}

fn respond(
  state: State,
  connection: tup.Connection,
  response: response.Response(connection.Body),
  head: parser.RequestHead,
  keep_alive: http1.KeepAlive,
  request_signals: process.Subject(http1.RequestSignal),
) -> Result(Sent, socket.SocketError) {
  let encoded_response =
    encoder.encode_response(
      response,
      head.method,
      head.version,
      keep_alive,
      state.date_cache,
    )

  case encoded_response {
    Ok(#(encoded, date_cache)) -> {
      let #(transport, socket) = tup.socket(connection)

      send_response(
        encoded,
        transport,
        socket,
        request_signals,
        state,
        date_cache,
      )
    }

    Error(error) -> {
      logging.log(logging.Error, encoder.error_to_string(error))
      file.release_body(response.body)

      let response = case error {
        encoder.ConnectTunnelUnsupported -> encoder.error_response(501)
        encoder.UnsafeHeader(_name) | encoder.InvalidStatus(_status) ->
          encoder.error_response(500)
      }

      send_error_response(connection, response)

      Ok(SentClose)
    }
  }
}

fn send_error_response(
  connection: tup.Connection,
  response: bytes_tree.BytesTree,
) -> Nil {
  let #(transport, socket) = tup.socket(connection)
  let _sent = socket.send(transport, socket, response)

  Nil
}

fn send_response(
  encoded: encoder.Encoded,
  transport: socket.Transport,
  socket: socket.Socket,
  request_signals: process.Subject(http1.RequestSignal),
  state: State,
  date_cache: option.Option(encoder.CachedDate),
) -> Result(Sent, socket.SocketError) {
  let encoder.Encoded(head:, keep_alive:, body_plan:) = encoded

  case body_plan {
    encoder.NoBody -> {
      use Nil <- result.try(socket.send(transport, socket, head))
      Ok(to_sent(keep_alive, date_cache))
    }

    encoder.InlineBody(body) -> {
      use Nil <- result.try(socket.send(
        transport,
        socket,
        bytes_tree.append_tree(head, body),
      ))

      Ok(to_sent(keep_alive, date_cache))
    }

    encoder.FileBody(data) ->
      case socket.send(transport, socket, head) {
        Error(reason) -> {
          file.release(data)
          Error(reason)
        }

        Ok(Nil) -> {
          use Nil <- result.try(file.send_and_close(transport, socket, data))
          Ok(to_sent(keep_alive, date_cache))
        }
      }

    encoder.StreamingBody(handler: stream_handler, framing:) -> {
      use Nil <- result.try(socket.send(transport, socket, head))

      let writer =
        connection.Http1Writer(http1.ResponseWriter(
          transport:,
          socket:,
          request_signals:,
          framing:,
          keep_alive:,
        ))

      let handler_result = {
        use <- rescue.run
        stream_handler(writer)
      }

      case handler_result {
        Error(details) -> {
          logging.log(
            logging.Error,
            "Caught a crash in the streaming handler: " <> details,
          )

          Ok(SentClose)
        }

        Ok(Nil) -> {
          let drained = drain_request_signals(request_signals)
          case drained.stream {
            option.Some(keep_alive) -> Ok(to_sent(keep_alive, date_cache))
            option.None -> Ok(SentClose)
          }
        }
      }
    }

    encoder.WebsocketBody(compression:, handler: websocket_handler) -> {
      let _cancelled = process.cancel_timer(state.idle_timer)
      let _timeout = process.receive(state.connection_messages, 0)

      use Nil <- result.try(socket.send(transport, socket, head))

      let context =
        websocks.create_context(compression, websocks.Server)
        |> websocks.with_limits(state.options.websocket_limits)

      let outcome =
        http1.WebsocketConnection(transport:, socket:, context:)
        |> connection.Http1Websocket
        |> websocket_handler

      case outcome {
        connection.Stopped -> Ok(SentClose)
        connection.StoppedAbnormal(reason) -> Ok(SentAbnormal(reason))
      }
    }

    encoder.SseBody(handler: sse_handler, framing:) -> {
      use Nil <- result.try(socket.send(transport, socket, head))

      let outcome =
        http1.SseConnection(transport:, socket:, request_signals:, framing:)
        |> connection.Http1Sse
        |> sse_handler

      let drained = drain_request_signals(request_signals)
      let stream_keep_alive =
        option.unwrap(drained.stream, http1.CloseAfterResponse)

      case outcome {
        connection.StoppedAbnormal(reason) -> Ok(SentAbnormal(reason))

        connection.Stopped ->
          http1.and_keep_alive(keep_alive, stream_keep_alive)
          |> to_sent(date_cache)
          |> Ok
      }
    }
  }
}

fn to_sent(
  keep_alive: http1.KeepAlive,
  date_cache: option.Option(encoder.CachedDate),
) -> Sent {
  case keep_alive {
    http1.KeepAlive -> SentKeepAlive(date_cache)
    http1.CloseAfterResponse -> SentClose
  }
}

// Request signals -------------------------------------------------------------

type RequestSignals {
  RequestSignals(
    body: option.Option(http1.BodySignal),
    stream: option.Option(http1.KeepAlive),
  )
}

fn drain_request_signals(
  request_signals: process.Subject(http1.RequestSignal),
) -> RequestSignals {
  collect_request_signals(
    request_signals,
    RequestSignals(body: option.None, stream: option.None),
  )
}

fn collect_request_signals(
  request_signals: process.Subject(http1.RequestSignal),
  acc: RequestSignals,
) -> RequestSignals {
  case process.receive(request_signals, 0) {
    Ok(http1.BodySignal(signal)) ->
      collect_request_signals(
        request_signals,
        RequestSignals(..acc, body: option.Some(signal)),
      )

    Ok(http1.ResponseStreamFinished(keep_alive)) ->
      collect_request_signals(
        request_signals,
        RequestSignals(..acc, stream: option.Some(keep_alive)),
      )

    Error(Nil) -> acc
  }
}

// Draining the request body ---------------------------------------------------

type RequestRemainder {
  RequestRemainder(next_request_bytes: BitArray, keep_alive: http1.KeepAlive)
}

fn prepare_request_remainder(
  reader: http1.RequestBodyReader,
  drained: option.Option(http1.BodySignal),
  options: http1.Options,
) -> RequestRemainder {
  case drained {
    option.Some(http1.BodyDrained(next_request_bytes)) ->
      RequestRemainder(next_request_bytes, http1.KeepAlive)
    option.Some(http1.BodyAbandoned) ->
      RequestRemainder(<<>>, http1.CloseAfterResponse)

    option.Some(http1.BodyProgress(
      unread_buffer:,
      bytes_read:,
      chunk_bytes_remaining:,
    )) ->
      http1.RequestBodyReader(
        ..reader,
        unread_buffer:,
        bytes_read:,
        chunk_bytes_remaining:,
        expect_continue: False,
      )
      |> drain_remaining(options)

    option.None if reader.expect_continue ->
      RequestRemainder(<<>>, http1.CloseAfterResponse)
    option.None -> drain_remaining(reader, options)
  }
}

fn drain_remaining(
  reader: http1.RequestBodyReader,
  options: http1.Options,
) -> RequestRemainder {
  let limit = reader.bytes_read + options.auto_drain_limit_bytes
  drain_body_with_limit(reader, limit, options)
}

fn drain_body_with_limit(
  reader: http1.RequestBodyReader,
  limit: Int,
  options: http1.Options,
) -> RequestRemainder {
  case read_next_body_slice(reader, options.auto_drain_chunk_bytes, limit) {
    Ok(BodyChunk(_data, next)) -> drain_body_with_limit(next, limit, options)
    Ok(BodyEnd(_trailers, leftover)) ->
      RequestRemainder(leftover, http1.KeepAlive)
    Error(_reason) -> RequestRemainder(<<>>, http1.CloseAfterResponse)
  }
}

// Reading the request body ----------------------------------------------------

pub fn read_body(
  reader: http1.RequestBodyReader,
  limit: Int,
) -> Result(#(BitArray, List(#(String, String))), body.BodyError) {
  let http1.RequestBodyReader(request_signals:, framing:, ..) = reader

  case framing, consume_body(reader, limit, []) {
    _framing, Ok(#(body, trailers, leftover)) -> {
      http1.BodyDrained(next_request_bytes: leftover)
      |> http1.BodySignal
      |> process.send(request_signals, _)

      Ok(#(body, trailers))
    }

    http1.Fixed(_length), Error(body.BodyTooLarge) -> Error(body.BodyTooLarge)

    _framing, Error(error) -> {
      process.send(request_signals, http1.BodySignal(http1.BodyAbandoned))

      Error(error)
    }
  }
}

fn consume_body(
  reader: http1.RequestBodyReader,
  limit: Int,
  chunks: List(BitArray),
) -> Result(#(BitArray, List(#(String, String)), BitArray), body.BodyError) {
  case read_next_body_slice(reader, limit, limit) {
    Ok(BodyChunk(data, next)) -> consume_body(next, limit, [data, ..chunks])

    Ok(BodyEnd(trailers, leftover)) -> {
      let body = case chunks {
        [] -> <<>>
        [chunk] -> chunk
        _chunks -> chunks |> list.reverse |> bit_array.concat
      }

      Ok(#(body, trailers, leftover))
    }

    Error(error) -> Error(error)
  }
}

pub type BodyReadEvent {
  Chunk(data: BitArray, connection: http1.RequestBodyReader)
  Done(trailers: List(#(String, String)))
}

pub fn read_body_chunk(
  reader: http1.RequestBodyReader,
  max_chunk_bytes max_chunk_bytes: Int,
  limit limit: Int,
) -> Result(BodyReadEvent, body.BodyError) {
  let request_signals = reader.request_signals

  case read_next_body_slice(reader, max_chunk_bytes, limit) {
    Ok(BodyChunk(data, next)) -> {
      let http1.RequestBodyReader(
        unread_buffer:,
        bytes_read:,
        chunk_bytes_remaining:,
        ..,
      ) = next

      http1.BodyProgress(unread_buffer:, bytes_read:, chunk_bytes_remaining:)
      |> http1.BodySignal
      |> process.send(request_signals, _)

      Ok(Chunk(data, next))
    }

    Ok(BodyEnd(trailers, leftover)) -> {
      http1.BodyDrained(next_request_bytes: leftover)
      |> http1.BodySignal
      |> process.send(request_signals, _)

      Ok(Done(trailers))
    }

    Error(error) -> {
      process.send(request_signals, http1.BodySignal(http1.BodyAbandoned))

      Error(error)
    }
  }
}

pub type BodyReadResult {
  BodyChunk(data: BitArray, reader: http1.RequestBodyReader)
  BodyEnd(trailers: List(#(String, String)), next_request_bytes: BitArray)
}

fn read_next_body_slice(
  reader: http1.RequestBodyReader,
  max_chunk_bytes: Int,
  limit: Int,
) -> Result(BodyReadResult, body.BodyError) {
  let http1.RequestBodyReader(unread_buffer: buffer, framing:, ..) = reader

  case framing {
    http1.NoBody -> Ok(BodyEnd([], buffer))
    http1.Fixed(length) if length > limit -> Error(body.BodyTooLarge)

    http1.Fixed(length) ->
      send_continue(reader)
      |> pull_fixed_chunk(length, max_chunk_bytes)
      |> to_body_result

    http1.Chunked ->
      send_continue(reader)
      |> pull_chunked_body_slice(limit, max_chunk_bytes)
      |> to_body_result
  }
}

fn send_continue(reader: http1.RequestBodyReader) -> http1.RequestBodyReader {
  case reader.expect_continue {
    False -> reader

    True -> {
      let continue = bytes_tree.from_bit_array(encoder.continue_response)
      let _sent = socket.send(reader.transport, reader.socket, continue)

      http1.RequestBodyReader(..reader, expect_continue: False)
    }
  }
}

fn to_body_result(
  result: Result(a, parser.ParseError),
) -> Result(a, body.BodyError) {
  case result {
    Ok(value) -> Ok(value)
    Error(parser.ChunkTooLarge) -> Error(body.BodyTooLarge)
    Error(_other) -> Error(body.InvalidBody)
  }
}

// Fixed-length bodies ---------------------------------------------------------

fn pull_fixed_chunk(
  reader: http1.RequestBodyReader,
  length: Int,
  max_chunk_bytes: Int,
) -> Result(BodyReadResult, parser.ParseError) {
  let http1.RequestBodyReader(transport:, socket:, unread_buffer: buffer, ..) =
    reader

  case length - reader.bytes_read {
    0 -> Ok(BodyEnd([], buffer))

    remaining -> {
      let slice_bytes = int.min(remaining, max_chunk_bytes)
      use #(data, leftover) <- result.try(read_exact(
        transport,
        socket,
        buffer,
        slice_bytes,
        reader.options.body_read_timeout_ms,
      ))

      let reader =
        http1.RequestBodyReader(
          ..reader,
          unread_buffer: leftover,
          bytes_read: reader.bytes_read + slice_bytes,
        )

      Ok(BodyChunk(data, reader))
    }
  }
}

fn read_exact(
  transport: socket.Transport,
  socket: socket.Socket,
  buffer: BitArray,
  length: Int,
  timeout: Int,
) -> Result(#(BitArray, BitArray), parser.ParseError) {
  case buffer {
    <<data:bytes-size(length), leftover:bits>> -> Ok(#(data, leftover))

    _buffer -> {
      let received =
        socket.receive(
          transport,
          socket,
          length - bit_array.byte_size(buffer),
          socket.Milliseconds(timeout),
        )

      case received {
        Ok(more) -> Ok(#(connection.append_buffer(buffer, more), <<>>))
        Error(_reason) -> Error(parser.BodyReadFailed)
      }
    }
  }
}

// Chunked bodies --------------------------------------------------------------

fn pull_chunked_body_slice(
  reader: http1.RequestBodyReader,
  limit: Int,
  max_chunk_bytes: Int,
) -> Result(BodyReadResult, parser.ParseError) {
  let http1.RequestBodyReader(
    bytes_read:,
    chunk_bytes_remaining:,
    transport:,
    socket:,
    unread_buffer: buffer,
    options:,
    ..,
  ) = reader

  case chunk_bytes_remaining {
    0 -> {
      use #(size, buffer) <- result.try(
        read_until_parsed(
          transport,
          socket,
          buffer,
          options.body_read_timeout_ms,
          parse_chunk_line(_, options),
        ),
      )

      case size {
        0 -> {
          use #(trailers, _state, buffer) <- result.try({
            use buffer <- read_until_parsed(
              transport,
              socket,
              buffer,
              options.body_read_timeout_ms,
            )

            parser.parse_headers(
              buffer,
              [],
              0,
              parser.initial_header_state(),
              options,
            )
          })

          Ok(BodyEnd(trailers, buffer))
        }

        size if bytes_read + size > limit -> Error(parser.ChunkTooLarge)
        size ->
          http1.RequestBodyReader(..reader, unread_buffer: buffer)
          |> take_chunk_slice(size, max_chunk_bytes)
      }
    }

    remaining if bytes_read + remaining > limit -> Error(parser.ChunkTooLarge)
    remaining -> take_chunk_slice(reader, remaining, max_chunk_bytes)
  }
}

type Slice {
  LastSlice
  PartialSlice
}

fn take_chunk_slice(
  reader: http1.RequestBodyReader,
  chunk_bytes_remaining: Int,
  max_chunk_bytes: Int,
) -> Result(BodyReadResult, parser.ParseError) {
  let http1.RequestBodyReader(transport:, socket:, unread_buffer: buffer, ..) =
    reader

  let slice_bytes = int.min(chunk_bytes_remaining, max_chunk_bytes)
  let slice = case slice_bytes == chunk_bytes_remaining {
    True -> LastSlice
    False -> PartialSlice
  }

  use #(data, buffer) <- result.try({
    use buffer <- read_until_parsed(
      transport,
      socket,
      buffer,
      reader.options.body_read_timeout_ms,
    )

    take_chunk_prefix(buffer, slice_bytes, slice)
  })

  let reader =
    http1.RequestBodyReader(
      ..reader,
      unread_buffer: buffer,
      bytes_read: reader.bytes_read + slice_bytes,
      chunk_bytes_remaining: chunk_bytes_remaining - slice_bytes,
    )

  Ok(BodyChunk(data, reader))
}

fn take_chunk_prefix(
  buffer: BitArray,
  slice_bytes: Int,
  slice: Slice,
) -> parser.ParseStep(#(BitArray, BitArray)) {
  case slice {
    LastSlice ->
      case buffer {
        <<data:bytes-size(slice_bytes), "\r\n", remaining:bits>> ->
          parser.StepDone(#(data, remaining))

        _buffer ->
          case bit_array.byte_size(buffer) < slice_bytes + 2 {
            True -> parser.NeedMoreData
            False -> parser.ParseError(parser.BadChunkFraming)
          }
      }

    PartialSlice ->
      case buffer {
        <<data:bytes-size(slice_bytes), remaining:bits>> ->
          parser.StepDone(#(data, remaining))
        _buffer -> parser.NeedMoreData
      }
  }
}

fn read_until_parsed(
  transport: socket.Transport,
  socket: socket.Socket,
  buffer: BitArray,
  timeout: Int,
  step: fn(BitArray) -> parser.ParseStep(a),
) -> Result(a, parser.ParseError) {
  case step(buffer) {
    parser.StepDone(value) -> Ok(value)
    parser.ParseError(error) -> Error(error)

    parser.NeedMoreData ->
      case socket.receive(transport, socket, 0, socket.Milliseconds(timeout)) {
        Ok(more) ->
          read_until_parsed(
            transport,
            socket,
            connection.append_buffer(buffer, more),
            timeout,
            step,
          )

        Error(_reason) -> Error(parser.BodyReadFailed)
      }
  }
}

// Chunk size and extensions ---------------------------------------------------

fn parse_chunk_line(
  buffer: BitArray,
  options: http1.Options,
) -> parser.ParseStep(#(Int, BitArray)) {
  use #(line, remaining) <- parser.try_step(parser.extract_line(
    buffer,
    options.max_chunk_size_line_bytes,
    parser.ChunkSizeLineTooLong,
    parser.BadChunkSize,
  ))

  case parse_hex_digits(line, 0, False) {
    Ok(size) -> parser.StepDone(#(size, remaining))
    Error(Nil) -> parser.ParseError(parser.BadChunkSize)
  }
}

const ascii_zero = 48

const ascii_nine = 57

const ascii_lower_a = 97

const ascii_lower_f = 102

const ascii_upper_a = 65

const ascii_upper_f = 70

fn parse_hex_digits(
  bits: BitArray,
  acc: Int,
  seen_digit: Bool,
) -> Result(Int, Nil) {
  case bits {
    <<byte, remaining:bits>> if byte >= ascii_zero && byte <= ascii_nine ->
      parse_hex_digits(remaining, acc * 16 + { byte - ascii_zero }, True)

    <<byte, remaining:bits>> if byte >= ascii_lower_a && byte <= ascii_lower_f ->
      parse_hex_digits(
        remaining,
        acc * 16 + { byte - ascii_lower_a + 10 },
        True,
      )

    <<byte, remaining:bits>> if byte >= ascii_upper_a && byte <= ascii_upper_f ->
      parse_hex_digits(
        remaining,
        acc * 16 + { byte - ascii_upper_a + 10 },
        True,
      )

    <<>> if seen_digit -> Ok(acc)

    _extension if seen_digit ->
      case valid_chunk_extensions(bits) {
        True -> Ok(acc)
        False -> Error(Nil)
      }

    _bits -> Error(Nil)
  }
}

@external(erlang, "ewe_ffi", "valid_chunk_extensions")
fn valid_chunk_extensions(bits: BitArray) -> Bool
