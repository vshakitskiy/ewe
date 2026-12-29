import ewe/internal/body
import gleam/bit_array
import gleam/bytes_tree
import gleam/dynamic
import gleam/erlang/process
import gleam/erlang/reference
import gleam/option
import tup
import websocks

// Connection options ----------------------------------------------------------

pub type Options {
  Options(
    websocket_limits: websocks.Limits,
    max_concurrent_streams: option.Option(Int),
    initial_window_size: Int,
    max_frame_size: Int,
    max_header_list_size: option.Option(Int),
    header_table_size: Int,
    max_continuation_frames: Int,
    max_header_block_bytes: Int,
    rapid_reset_window_ms: Int,
    rapid_reset_threshold: Int,
    handshake_timeout_ms: Int,
    shutdown_timeout_ms: Int,
    idle_timeout_ms: Int,
    recv_window_low_water_mark: Int,
    recv_window_high_water_mark: Int,
    websocket: Bool,
    write_ack_threshold_bytes: Int,
    file_read_threshold: Int,
    body_read_timeout_ms: Int,
  )
}

pub const default_shutdown_timeout_ms = 15_000

pub fn default_options() -> Options {
  Options(
    websocket_limits: websocks.default_limits,
    max_concurrent_streams: option.Some(100),
    initial_window_size: 262_144,
    max_frame_size: 16_384,
    max_header_list_size: option.Some(32_768),
    header_table_size: 4096,
    max_continuation_frames: 100,
    max_header_block_bytes: 65_536,
    rapid_reset_window_ms: 10_000,
    rapid_reset_threshold: 100,
    handshake_timeout_ms: 10_000,
    shutdown_timeout_ms: default_shutdown_timeout_ms,
    idle_timeout_ms: 60_000,
    recv_window_low_water_mark: 65_536,
    recv_window_high_water_mark: 262_144,
    websocket: True,
    write_ack_threshold_bytes: 1_048_576,
    file_read_threshold: 1_048_576,
    body_read_timeout_ms: 10_000,
  )
}

// Stream commands -------------------------------------------------------------

pub type ResponseEnd {
  MoreData
  EndStream
  Trailers(fields: List(#(String, String)))
}

pub type StreamCommand {
  AbortResponse(stream_id: Int)
  ReadBody(stream_id: Int, reader: BodyReader)
  BodyReadTimedOut(stream_id: Int)
  WriteHeaders(
    stream_id: Int,
    ack: process.Subject(WriteAck),
    status: Int,
    headers: List(#(String, String)),
    lifecycle_signals: option.Option(process.Subject(StreamLifecycleSignal)),
  )
  WriteData(
    stream_id: Int,
    data: BitArray,
    response_end: ResponseEnd,
    ack: process.Subject(WriteAck),
  )
}

pub type StreamLifecycleSignal {
  Draining
}

// Response streams ------------------------------------------------------------

pub type WriteAck {
  Accepted
  WriteClosed
}

pub type ResponseWriter {
  ResponseWriter(
    commands: process.Subject(StreamCommand),
    stream_id: Int,
    ack: process.Subject(WriteAck),
    ack_ref: reference.Reference,
  )
}

pub type SseStream {
  SseStream(
    writer: ResponseWriter,
    lifecycle_signals: process.Subject(StreamLifecycleSignal),
  )
}

pub type WebsocketStream {
  WebsocketStream(
    writer: ResponseWriter,
    context: websocks.Context,
    body_events: process.Subject(BodyEvent),
    lifecycle_signals: process.Subject(StreamLifecycleSignal),
  )
}

// Request body events ---------------------------------------------------------

pub type BodyReader {
  TimedReader(reply: reference.Reference, deadline_ms: Int)
  WebsocketReader(events: process.Subject(BodyEvent))
}

pub type BodyEvent {
  ReadFailed
  ChunkEvent(BitArray)
  LastChunkEvent(BitArray, trailers: List(#(String, String)))
  DoneEvent(trailers: List(#(String, String)))
}

pub fn send_body_event(reader: BodyReader, event: BodyEvent) -> Nil {
  case reader {
    TimedReader(reply, _deadline) -> {
      let _sent = send_to_alias(reply, #(reply, event))
      Nil
    }
    WebsocketReader(events) -> process.send(events, event)
  }
}

@external(erlang, "erlang", "send")
fn send_to_alias(
  reply: reference.Reference,
  message: #(reference.Reference, BodyEvent),
) -> #(reference.Reference, BodyEvent)

// Request body reads ----------------------------------------------------------

pub type RequestStream {
  RequestStream(
    commands: process.Subject(StreamCommand),
    stream_id: Int,
    has_body: Bool,
    pending_body_bytes: BitArray,
    pending_trailers: option.Option(List(#(String, String))),
    body_bytes_received: Int,
    body_read_timeout_ms: Int,
    peer: tup.Endpoint,
    connect_protocol: option.Option(String),
  )
}

pub type BodyReadEvent {
  Chunk(data: BitArray, stream: RequestStream)
  Done(trailers: List(#(String, String)))
}

pub fn read_body(
  stream: RequestStream,
  limit: Int,
) -> Result(#(BitArray, List(#(String, String))), body.BodyError) {
  case stream.has_body {
    False -> Ok(#(<<>>, []))
    True -> read_all(stream, limit, bytes_tree.new())
  }
}

fn read_all(
  stream: RequestStream,
  limit: Int,
  acc: bytes_tree.BytesTree,
) -> Result(#(BitArray, List(#(String, String))), body.BodyError) {
  case next_chunk(stream) {
    Error(error) -> Error(error)
    Ok(Done(trailers)) -> Ok(#(bytes_tree.to_bit_array(acc), trailers))

    Ok(Chunk(_data, stream)) if stream.body_bytes_received > limit ->
      Error(body.BodyTooLarge)

    Ok(Chunk(data, stream)) ->
      read_all(stream, limit, bytes_tree.append(acc, data))
  }
}

pub fn read_body_chunk(
  stream: RequestStream,
  max_chunk_bytes max_chunk_bytes: Int,
  limit limit: Int,
) -> Result(BodyReadEvent, body.BodyError) {
  case next_chunk(stream) {
    Error(error) -> Error(error)
    Ok(Done(trailers)) -> Ok(Done(trailers))

    Ok(Chunk(_data, stream)) if stream.body_bytes_received > limit ->
      Error(body.BodyTooLarge)

    Ok(Chunk(data, stream)) ->
      case data {
        <<chunk:bytes-size(max_chunk_bytes), pending_body_bytes:bits>> ->
          Ok(Chunk(chunk, RequestStream(..stream, pending_body_bytes:)))
        _data ->
          Ok(Chunk(data, RequestStream(..stream, pending_body_bytes: <<>>)))
      }
  }
}

fn next_chunk(stream: RequestStream) -> Result(BodyReadEvent, body.BodyError) {
  case stream.has_body, stream.pending_body_bytes, stream.pending_trailers {
    False, _pending, _trailers -> Ok(Done([]))
    True, <<>>, option.Some(trailers) -> Ok(Done(trailers))
    True, <<>>, option.None -> request_body_chunk(stream)

    True, pending_body_bytes, _trailers ->
      Ok(Chunk(
        pending_body_bytes,
        RequestStream(..stream, pending_body_bytes: <<>>),
      ))
  }
}

fn request_body_chunk(
  stream: RequestStream,
) -> Result(BodyReadEvent, body.BodyError) {
  let reply = new_reply_alias()
  let reader = TimedReader(reply, monotonic_ms() + stream.body_read_timeout_ms)
  process.send(stream.commands, ReadBody(stream.stream_id, reader))

  let result = receive_reply_within(reply, stream.body_read_timeout_ms)
  let _active = deactivate_reply_alias(reply)

  case result {
    Error(TimedOut) -> {
      // A reply may have reached the mailbox before the alias was deactivated.
      let replies =
        process.unsafely_create_subject(
          process.self(),
          reference_to_subject_tag(reply),
        )
      let _late_reply: Result(BodyEvent, Nil) = process.receive(replies, 0)
      process.send(stream.commands, BodyReadTimedOut(stream.stream_id))

      Error(body.InvalidBody)
    }
    Error(_interrupted) | Ok(ReadFailed) -> Error(body.InvalidBody)
    Ok(DoneEvent(trailers)) -> Ok(Done(trailers))
    Ok(ChunkEvent(data)) ->
      Ok(Chunk(data, count_received_body_bytes(stream, data)))

    Ok(LastChunkEvent(data, trailers)) ->
      Ok(Chunk(
        data,
        RequestStream(
          ..count_received_body_bytes(stream, data),
          pending_trailers: option.Some(trailers),
        ),
      ))
  }
}

fn count_received_body_bytes(
  stream: RequestStream,
  data: BitArray,
) -> RequestStream {
  RequestStream(
    ..stream,
    body_bytes_received: stream.body_bytes_received + bit_array.byte_size(data),
  )
}

@external(erlang, "erlang", "alias")
fn new_reply_alias() -> reference.Reference

@external(erlang, "erlang", "unalias")
fn deactivate_reply_alias(reply: reference.Reference) -> Bool

@external(erlang, "ewe_ffi", "monotonic_ms")
fn monotonic_ms() -> Int

// Worker replies and shutdown -------------------------------------------------

pub type Interrupted {
  EweStreamReset
  StreamEnded
  EweConnectionClosed
  TimedOut
}

pub fn interrupted_to_string(interrupted: Interrupted) -> String {
  case interrupted {
    EweStreamReset -> "the client reset the stream"
    StreamEnded -> "the response had already ended"
    EweConnectionClosed -> "the connection closed"
    TimedOut -> "the client did not read the response in time"
  }
}

@external(erlang, "ewe_ffi", "recv_or_exit")
pub fn receive_reply(
  reference_to_subject_tag: reference.Reference,
) -> Result(message, Interrupted)

@external(erlang, "ewe_ffi", "recv_or_exit")
pub fn receive_reply_within(
  reference_to_subject_tag: reference.Reference,
  timeout_ms: Int,
) -> Result(message, Interrupted)

@external(erlang, "ewe_ffi", "identity")
pub fn reference_to_subject_tag(
  reference: reference.Reference,
) -> dynamic.Dynamic

@external(erlang, "ewe_ffi", "is_shutdown")
pub fn is_shutdown(reason: dynamic.Dynamic) -> Bool
