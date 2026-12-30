import alpacki
import ewe/internal/connection
import ewe/internal/field
import ewe/internal/file
import ewe/internal/http2/children
import ewe/internal/http2/connection as http2
import ewe/internal/http2/encoder
import ewe/internal/http2/frame
import ewe/internal/http2/outbox
import ewe/internal/http2/parser
import ewe/internal/http2/worker
import ewe/internal/queue
import gleam/bit_array
import gleam/bytes_tree
import gleam/dict
import gleam/erlang/process
import gleam/http
import gleam/http/request
import gleam/http/response
import gleam/int
import gleam/list
import gleam/option.{None, Some}
import gleam/result
import gleam/string
import logging
import tup
import tup/socket

// Connection state ------------------------------------------------------------

pub type Next {
  Continue(State)
  Close(State)
}

pub opaque type State {
  State(
    phase: ReceivePhase,
    shutdown: ShutdownState,
    shutdown_deadline: option.Option(Int),
    buffer: BitArray,
    output: List(OutputOperation),
    queued_wire_bytes: Int,
    options: http2.Options,
    settings_acknowledged: Bool,
    local_initial_window_size: Int,
    peer_initial_window_size: Int,
    peer_max_frame_size: Int,
    decoder: alpacki.DynamicTable,
    decoder_table_size_limit: Int,
    encoder: alpacki.DynamicTable,
    streams: dict.Dict(Int, Stream),
    workers: children.Children,
    ready_stream_ids: queue.Queue(Int),
    resuming: Bool,
    reset_streams: List(Int),
    highest_seen_stream_id: Int,
    send_window: Int,
    recv_window: Int,
    resets: ResetBudget,
    last_activity: Int,
    connection_messages: process.Subject(connection.ConnectionMessage),
    commands: process.Subject(http2.StreamCommand),
    handler: connection.Handler,
    peer: tup.Endpoint,
    scheme: http.Scheme,
    parent: Result(process.Pid, Nil),
  )
}

type ReceivePhase {
  AwaitingSettings
  AwaitingFrame
  AwaitingContinuation(FieldBlock)
}

type ShutdownState {
  Serving
  AwaitingShutdownPingAck
  Draining(goaway_last_stream_id: Int)
}

type ResetBudget {
  ResetBudget(window_start: Int, count: Int)
}

// Stream state ----------------------------------------------------------------

type RequestKind {
  OrdinaryRequest
  HeadRequest
  ConnectRequest
}

type Stream {
  Stream(
    request_kind: RequestKind,
    expect_continue: Bool,
    outbound: OutboundState,
    inbound: InboundState,
    worker: option.Option(process.Pid),
    send_window: Int,
    recv_window: Int,
    scheduled: Bool,
    pending_write_ack: option.Option(process.Subject(http2.WriteAck)),
    lifecycle_signals: option.Option(
      process.Subject(http2.StreamLifecycleSignal),
    ),
    files: List(connection.FileDescriptor),
    unread: bytes_tree.BytesTree,
    unread_body_bytes: Int,
    reader: Reader,
    trailers: List(#(String, String)),
    content_length: option.Option(Int),
    received_body_bytes: Int,
  )
}

type OutboundState {
  AwaitingResponse
  SendingData(outbox.Outbox)
  EndStreamQueued
}

type Reader {
  NoReader
  Waiting(http2.BodyReader)
  ReadTimedOut
}

type InboundState {
  Receiving
  EndStreamReceived
  InputDelivered
}

// Connection startup ----------------------------------------------------------

pub fn start(
  connection: tup.Connection,
  handler: connection.Handler,
  options: http2.Options,
  connection_messages: process.Subject(connection.ConnectionMessage),
  commands: process.Subject(http2.StreamCommand),
  parent: Result(process.Pid, Nil),
  rest: BitArray,
) -> Next {
  let scheme = case tup.socket(connection).0 {
    socket.Tcp -> http.Http
    socket.Ssl -> http.Https
  }

  let now = connection.monotonic_ms()
  let state =
    State(
      phase: AwaitingSettings,
      shutdown: Serving,
      shutdown_deadline: None,
      buffer: <<>>,
      output: [],
      queued_wire_bytes: 0,
      options:,
      settings_acknowledged: False,
      local_initial_window_size: frame.default_window_size,
      peer_initial_window_size: frame.default_window_size,
      peer_max_frame_size: frame.default_max_frame_size,
      decoder: alpacki.new_dynamic(frame.default_header_table_size),
      decoder_table_size_limit: frame.default_header_table_size,
      encoder: alpacki.new_dynamic(frame.default_header_table_size),
      streams: dict.new(),
      workers: children.new(),
      ready_stream_ids: queue.new(),
      resuming: False,
      reset_streams: [],
      highest_seen_stream_id: 0,
      send_window: frame.default_window_size,
      recv_window: frame.default_window_size,
      resets: ResetBudget(window_start: now, count: 0),
      last_activity: now,
      connection_messages:,
      commands:,
      handler:,
      peer: tup.peer(connection),
      scheme:,
      parent:,
    )

  process.send_after(
    connection_messages,
    options.handshake_timeout_ms,
    connection.Http2HandshakeTimeout,
  )
  process.send_after(
    connection_messages,
    options.idle_timeout_ms,
    connection.Http2IdleTimeout,
  )

  frame.encode(frame.Settings(ack: False, settings: settings(options)))
  |> queue_wire_bytes(state, _)
  |> open_connection_window
  |> receive_bytes(rest)
  |> apply_connection_result(connection)
}

fn settings(options: http2.Options) -> List(frame.Setting) {
  [
    frame.HeaderTableSize(options.header_table_size),
    frame.InitialWindowSize(options.initial_window_size),
    frame.MaxFrameSize(options.max_frame_size),
    frame.EnableConnectProtocol(options.websocket),
    ..option.values([
      option.map(options.max_concurrent_streams, frame.MaxConcurrentStreams),
      option.map(options.max_header_list_size, frame.MaxHeaderListSize),
    ])
  ]
}

fn open_connection_window(state: State) -> State {
  let increment = connection_window(state.options) - state.recv_window

  case increment > 0 {
    True -> {
      let window_update = frame.encode(frame.WindowUpdate(0, increment))

      State(..state, recv_window: state.recv_window + increment)
      |> queue_wire_bytes(window_update)
    }

    False -> state
  }
}

// Connection messages ---------------------------------------------------------

pub fn handle_message(
  state: State,
  message: tup.Message(connection.ConnectionMessage),
  connection: tup.Connection,
) -> Next {
  let result = case message {
    tup.Incoming(bytes) -> receive_bytes(state, bytes)
    tup.User(connection.Http2ResumeOutput) ->
      Ok(State(..state, resuming: False))

    tup.User(connection.Http2Command(command)) ->
      Ok(handle_command(state, command))
    tup.User(connection.Http2Respond(stream_id:, response:)) ->
      Ok(receive_response(state, stream_id, response))

    tup.User(connection.Http2SupervisorCall(call)) -> {
      children.handle_supervisor_call(state.workers, call)
      Ok(state)
    }
    tup.User(connection.Http2Exit(exit)) -> handle_exit(state, exit)
    tup.User(connection.Http2KillWorker(pid, stream_id)) -> {
      children.kill_if_stopping(state.workers, pid, stream_id)
      Ok(state)
    }

    tup.User(connection.Http2HandshakeTimeout) -> handshake_timeout(state)
    tup.User(connection.Http2IdleTimeout) -> idle_timeout(state)
    tup.User(connection.Http2DrainTimeout) -> Error(StopWithoutGoaway(state))
    tup.User(connection.IdleTimeout(_deadline)) -> Ok(state)
  }

  apply_connection_result(result, connection)
}

type ConnectionStop {
  SendGoawayAndStop(state: State, error: frame.ErrorCode)
  StopWithoutGoaway(state: State)
}

const data_frame_budget_bytes = 1_048_576

fn apply_connection_result(
  result: Result(State, ConnectionStop),
  connection: tup.Connection,
) -> Next {
  case result {
    Ok(state) -> {
      let state = queue_ready_data_frames(state, data_frame_budget_bytes)

      let finished = case state.shutdown {
        Draining(..) -> dict.is_empty(state.streams)
        Serving | AwaitingShutdownPingAck -> False
      }

      case !finished && should_batch_output(state) {
        True -> Continue(schedule_output_resume(state))

        False ->
          case flush_output(state, connection) {
            Ok(state) if !finished -> Continue(state)
            Ok(state) -> Close(state)
            Error(Nil) -> Close(state)
          }
      }
    }

    Error(SendGoawayAndStop(state:, error:)) -> {
      let last_stream_id = case state.shutdown {
        Draining(goaway_last_stream_id:) -> goaway_last_stream_id
        Serving | AwaitingShutdownPingAck -> state.highest_seen_stream_id
      }

      let state =
        frame.encode(frame.Goaway(last_stream_id:, error:, debug: <<>>))
        |> queue_wire_bytes(state, _)

      let _written = flush_output(state, connection)

      Close(state)
    }

    Error(StopWithoutGoaway(state:)) -> Close(state)
  }
}

// Incoming frames -------------------------------------------------------------

fn receive_bytes(
  state: State,
  bytes: BitArray,
) -> Result(State, ConnectionStop) {
  let buffer = connection.append_buffer(state.buffer, bytes)

  process_frames(
    State(..state, buffer:, last_activity: connection.monotonic_ms()),
  )
}

fn process_frames(state: State) -> Result(State, ConnectionStop) {
  case frame.decode(state.buffer, state.options.max_frame_size) {
    frame.Decoded(frame:, rest:) ->
      case handle_frame(State(..state, buffer: rest), frame) {
        Ok(state) -> process_frames(state)
        Error(stop) -> Error(stop)
      }

    frame.StreamError(..) if state.phase != AwaitingFrame ->
      Error(SendGoawayAndStop(state, frame.ProtocolError))

    frame.StreamError(stream_id:, error:, rest:) ->
      case stream_error(State(..state, buffer: rest), stream_id, error) {
        Ok(state) -> process_frames(state)
        Error(stop) -> Error(stop)
      }

    frame.ConnectionError(error) -> Error(SendGoawayAndStop(state, error))
    frame.NeedMoreData -> Ok(state)
  }
}

fn handle_frame(
  state: State,
  received: frame.Frame,
) -> Result(State, ConnectionStop) {
  case state.phase, received {
    AwaitingSettings, frame.Settings(ack: False, settings:) ->
      apply_settings(State(..state, phase: AwaitingFrame), settings)
    AwaitingSettings, _frame ->
      Error(SendGoawayAndStop(state, frame.ProtocolError))
    AwaitingContinuation(block),
      frame.Continuation(stream_id:, end_headers:, fragment:)
      if stream_id == block.stream_id
    -> continue_field_block(state, block, end_headers, fragment)
    AwaitingContinuation(_block), _frame ->
      Error(SendGoawayAndStop(state, frame.ProtocolError))
    AwaitingFrame,
      frame.Data(
        stream_id:,
        end_stream:,
        data:,
        payload_length: flow_control_bytes,
      )
    -> receive_data(state, stream_id, end_stream, data, flow_control_bytes)

    AwaitingFrame,
      frame.Headers(
        stream_id:,
        end_stream:,
        end_headers:,
        dependency:,
        fragment:,
      )
    ->
      begin_field_block(
        state,
        stream_id,
        end_stream,
        end_headers,
        dependency,
        fragment,
      )

    AwaitingFrame, frame.Priority(stream_id:, dependency:) ->
      receive_priority(state, stream_id, dependency)
    AwaitingFrame, frame.RstStream(stream_id:, error: _error) ->
      receive_rst_stream(state, stream_id)
    AwaitingFrame, frame.Settings(ack: False, settings:) ->
      apply_settings(state, settings)
    AwaitingFrame, frame.Settings(ack: True, settings: _settings) ->
      Ok(receive_settings_ack(state))
    AwaitingFrame, frame.PushPromise(..) ->
      Error(SendGoawayAndStop(state, frame.ProtocolError))
    AwaitingFrame, frame.Ping(ack: False, data:) ->
      Ok(queue_wire_bytes(state, frame.encode(frame.Ping(ack: True, data:))))
    AwaitingFrame, frame.Ping(ack: True, data:) ->
      Ok(receive_ping_ack(state, data))
    AwaitingFrame,
      frame.Goaway(last_stream_id: _last_stream_id, error:, debug: _debug)
    -> receive_goaway(state, error)
    AwaitingFrame, frame.WindowUpdate(stream_id:, increment:) ->
      receive_window_update(state, stream_id, increment)
    AwaitingFrame, frame.Continuation(..) ->
      Error(SendGoawayAndStop(state, frame.ProtocolError))
    AwaitingFrame, frame.Unknown(..) -> Ok(state)
  }
}

type StreamIdState {
  Tracked(Stream)
  Idle
  Closed
}

fn classify_stream_id(state: State, stream_id: Int) -> StreamIdState {
  case dict.get(state.streams, stream_id) {
    Ok(stream) -> Tracked(stream)

    Error(Nil) ->
      case stream_id % 2 == 1 && stream_id <= state.highest_seen_stream_id {
        True -> Closed
        False -> Idle
      }
  }
}

// Receiving DATA frames -------------------------------------------------------

fn receive_data(
  state: State,
  stream_id: Int,
  end_stream: Bool,
  data: BitArray,
  flow_control_bytes: Int,
) -> Result(State, ConnectionStop) {
  case classify_stream_id(state, stream_id) {
    Idle -> Error(SendGoawayAndStop(state, frame.ProtocolError))

    Tracked(stream) -> {
      use state <- result.try(consume_connection_window(
        state,
        flow_control_bytes,
      ))

      receive_stream_data(
        state,
        stream_id,
        stream,
        end_stream,
        data,
        flow_control_bytes,
      )
    }

    Closed -> {
      use state <- result.try(consume_connection_window(
        state,
        flow_control_bytes,
      ))

      case list.contains(state.reset_streams, stream_id) {
        True -> Ok(state)
        False -> Ok(reset_stream(state, stream_id, frame.StreamClosed))
      }
    }
  }
}

fn consume_connection_window(
  state: State,
  flow_control_bytes: Int,
) -> Result(State, ConnectionStop) {
  case flow_control_bytes > state.recv_window {
    True -> Error(SendGoawayAndStop(state, frame.FlowControlError))

    False -> {
      let recv_window = state.recv_window - flow_control_bytes
      let target = connection_window(state.options)

      case recv_window <= target / 2 {
        False -> Ok(State(..state, recv_window:))

        True -> {
          let window_update =
            frame.encode(frame.WindowUpdate(0, target - recv_window))

          State(..state, recv_window: target)
          |> queue_wire_bytes(window_update)
          |> Ok
        }
      }
    }
  }
}

fn connection_window(options: http2.Options) -> Int {
  case options.max_concurrent_streams {
    Some(limit) -> {
      let connection_limit = limit * options.recv_window_high_water_mark
      int.min(connection_limit, frame.max_window_size)
    }

    None -> frame.max_window_size
  }
}

fn receive_stream_data(
  state: State,
  stream_id: Int,
  stream: Stream,
  end_stream: Bool,
  data: BitArray,
  flow_control_bytes: Int,
) -> Result(State, ConnectionStop) {
  let received_body_bytes =
    stream.received_body_bytes + bit_array.byte_size(data)

  case stream.inbound {
    EndStreamReceived | InputDelivered ->
      stream_error(state, stream_id, frame.StreamClosed)
    Receiving if flow_control_bytes > stream.recv_window ->
      stream_error(state, stream_id, frame.FlowControlError)

    Receiving -> {
      let length_mismatch =
        content_length_mismatch(
          stream.content_length,
          received_body_bytes,
          end_stream,
        )

      case length_mismatch {
        True -> stream_error(state, stream_id, frame.ProtocolError)

        False ->
          Stream(
            ..stream,
            inbound: case end_stream {
              True -> EndStreamReceived
              False -> Receiving
            },
            recv_window: stream.recv_window - flow_control_bytes,
            received_body_bytes:,
          )
          |> buffer_body_data(data)
          |> process_request_body(state, stream_id, _)
          |> Ok
      }
    }
  }
}

fn buffer_body_data(stream: Stream, data: BitArray) -> Stream {
  case stream.reader {
    ReadTimedOut -> stream
    NoReader | Waiting(_reader) ->
      Stream(
        ..stream,
        unread: bytes_tree.append(stream.unread, data),
        unread_body_bytes: stream.unread_body_bytes + bit_array.byte_size(data),
      )
  }
}

// Request body reads ----------------------------------------------------------

fn process_request_body(state: State, stream_id: Int, stream: Stream) -> State {
  let stream = handle_pending_read(stream)
  let #(state, stream) = queue_continue_if_needed(state, stream_id, stream)
  let #(state, stream) = refill_stream_window(state, stream_id, stream)

  update_or_remove_stream(state, stream_id, stream)
}

fn handle_pending_read(stream: Stream) -> Stream {
  case stream.reader {
    NoReader -> stream
    ReadTimedOut -> stream
    Waiting(http2.TimedReader(_reply, deadline) as reader) ->
      case connection.monotonic_ms() >= deadline {
        True -> {
          http2.send_body_event(reader, http2.ReadFailed)
          mark_body_read_timed_out(stream)
        }
        False -> deliver_body_event(stream, reader)
      }
    Waiting(reader) -> deliver_body_event(stream, reader)
  }
}

fn mark_body_read_timed_out(stream: Stream) -> Stream {
  Stream(
    ..stream,
    reader: ReadTimedOut,
    unread: bytes_tree.new(),
    unread_body_bytes: 0,
    trailers: [],
  )
}

fn deliver_body_event(stream: Stream, reader: http2.BodyReader) -> Stream {
  case body_event(stream) {
    None -> stream
    Some(#(event, inbound)) -> {
      http2.send_body_event(reader, event)
      Stream(
        ..stream,
        inbound:,
        reader: NoReader,
        unread: bytes_tree.new(),
        unread_body_bytes: 0,
      )
    }
  }
}

fn body_event(
  stream: Stream,
) -> option.Option(#(http2.BodyEvent, InboundState)) {
  case stream.unread_body_bytes, stream.inbound {
    0, Receiving -> None

    _size, Receiving ->
      Some(#(
        http2.ChunkEvent(bytes_tree.to_bit_array(stream.unread)),
        Receiving,
      ))

    0, EndStreamReceived | _size, InputDelivered ->
      Some(#(http2.DoneEvent(stream.trailers), InputDelivered))

    _size, EndStreamReceived ->
      Some(#(
        http2.LastChunkEvent(
          bytes_tree.to_bit_array(stream.unread),
          stream.trailers,
        ),
        InputDelivered,
      ))
  }
}

fn queue_continue_if_needed(
  state: State,
  stream_id: Int,
  stream: Stream,
) -> #(State, Stream) {
  case stream.expect_continue, stream.reader, stream.outbound {
    True, Waiting(_reader), AwaitingResponse
      if stream.received_body_bytes == 0
    -> {
      let state =
        queue_field_block(state, stream_id, encoder.continue_fields(), False)

      #(state, Stream(..stream, expect_continue: False))
    }
    _expect, _reader, _outbound -> #(state, stream)
  }
}

fn refill_stream_window(
  state: State,
  stream_id: Int,
  stream: Stream,
) -> #(State, Stream) {
  let target =
    state.options.recv_window_high_water_mark - stream.unread_body_bytes
  let increment = target - stream.recv_window

  let at_low_water =
    stream.recv_window <= state.options.recv_window_low_water_mark

  let should_refill =
    state.settings_acknowledged
    && stream.inbound == Receiving
    && stream.reader != ReadTimedOut
    && at_low_water
    && increment > 0

  case should_refill {
    True -> {
      let increment = int.min(increment, frame.max_window_size)
      let update = frame.encode(frame.WindowUpdate(stream_id, increment))

      #(
        queue_wire_bytes(state, update),
        Stream(..stream, recv_window: stream.recv_window + increment),
      )
    }
    False -> #(state, stream)
  }
}

// Header blocks and HPACK decoding --------------------------------------------

type FieldBlock {
  FieldBlock(
    stream_id: Int,
    purpose: FieldBlockPurpose,
    end_stream: Bool,
    dependency: option.Option(Int),
    fragments: BitArray,
    continuations: Int,
  )
}

type FieldBlockPurpose {
  OpensRequest
  Trailers
  ClosedStream
}

fn begin_field_block(
  state: State,
  stream_id: Int,
  end_stream: Bool,
  end_headers: Bool,
  dependency: option.Option(Int),
  fragment: BitArray,
) -> Result(State, ConnectionStop) {
  let purpose = case classify_stream_id(state, stream_id) {
    Idle if stream_id % 2 == 1 -> Ok(OpensRequest)
    Idle -> Error(SendGoawayAndStop(state, frame.ProtocolError))
    Tracked(_stream) -> Ok(Trailers)
    Closed -> Ok(ClosedStream)
  }
  use purpose <- result.try(purpose)

  let highest_seen_stream_id = case purpose {
    OpensRequest -> stream_id
    Trailers | ClosedStream -> state.highest_seen_stream_id
  }

  let block =
    FieldBlock(
      stream_id:,
      purpose:,
      end_stream:,
      dependency:,
      fragments: <<>>,
      continuations: 0,
    )

  extend_field_block(
    State(..state, highest_seen_stream_id:),
    block,
    end_headers,
    fragment,
  )
}

fn continue_field_block(
  state: State,
  block: FieldBlock,
  end_headers: Bool,
  fragment: BitArray,
) -> Result(State, ConnectionStop) {
  let block = FieldBlock(..block, continuations: block.continuations + 1)

  extend_field_block(
    State(..state, phase: AwaitingFrame),
    block,
    end_headers,
    fragment,
  )
}

fn extend_field_block(
  state: State,
  block: FieldBlock,
  end_headers: Bool,
  fragment: BitArray,
) -> Result(State, ConnectionStop) {
  let size =
    bit_array.byte_size(block.fragments) + bit_array.byte_size(fragment)

  let exceeds_limit =
    size > state.options.max_header_block_bytes
    || block.continuations > state.options.max_continuation_frames

  case exceeds_limit {
    True -> Error(SendGoawayAndStop(state, frame.EnhanceYourCalm))

    False -> {
      let block =
        FieldBlock(..block, fragments: <<block.fragments:bits, fragment:bits>>)

      case end_headers {
        False -> Ok(State(..state, phase: AwaitingContinuation(block)))
        True -> complete_field_block(state, block)
      }
    }
  }
}

fn complete_field_block(
  state: State,
  block: FieldBlock,
) -> Result(State, ConnectionStop) {
  // Decode blocks on closed streams to keep the HPACK table in sync.
  use #(state, fields, size) <- result.try(decode_field_block(
    state,
    block.fragments,
  ))

  let oversized = case state.options.max_header_list_size {
    Some(limit) -> size > limit
    None -> False
  }

  case block.purpose, block.dependency {
    ClosedStream, _dependency -> closed_stream_headers(state, block.stream_id)
    OpensRequest, Some(dependency) if dependency == block.stream_id ->
      stream_error(state, block.stream_id, frame.ProtocolError)
    OpensRequest, _dependency -> admit_stream(state, block, fields, oversized)
    Trailers, _dependency if oversized ->
      stream_error(state, block.stream_id, frame.ProtocolError)
    Trailers, _dependency -> receive_trailers(state, block, fields)
  }
}

fn decode_field_block(
  state: State,
  block: BitArray,
) -> Result(#(State, List(#(BitArray, BitArray)), Int), ConnectionStop) {
  case valid_table_size_updates(block, state.decoder_table_size_limit) {
    False -> Error(SendGoawayAndStop(state, frame.CompressionError))
    True ->
      case alpacki.decode_header_block(block, state.decoder) {
        Ok(alpacki.DecodedHeaderBlock(
          headers:,
          decoded_size:,
          dynamic_table:,
          remaining: <<>>,
        )) ->
          Ok(#(State(..state, decoder: dynamic_table), headers, decoded_size))

        Ok(alpacki.DecodedHeaderBlock(..)) | Error(_error) ->
          Error(SendGoawayAndStop(state, frame.CompressionError))
      }
  }
}

fn valid_table_size_updates(block: BitArray, limit: Int) -> Bool {
  case block {
    <<0b001:3, _prefix:5, _rest:bits>> ->
      case alpacki.decode_integer(block, prefix: 5) {
        Ok(#(size, rest)) if size <= limit ->
          valid_table_size_updates(rest, limit)
        Ok(_excessive) | Error(_invalid) -> False
      }
    _fields -> True
  }
}

// Request admission -----------------------------------------------------------

fn admit_stream(
  state: State,
  block: FieldBlock,
  fields: List(#(BitArray, BitArray)),
  oversized: Bool,
) -> Result(State, ConnectionStop) {
  let stream_id = block.stream_id

  let refused = case state.shutdown, state.options.max_concurrent_streams {
    Draining(goaway_last_stream_id:), _limit ->
      stream_id > goaway_last_stream_id
    _shutdown, Some(limit) ->
      dict.size(state.streams) >= limit
      || children.count(state.workers) >= limit
    _shutdown, None -> False
  }

  case refused, oversized {
    True, _oversized -> Ok(reset_stream(state, stream_id, frame.RefusedStream))

    False, True -> {
      let stream = new_stream(state, block.end_stream, None)
      Ok(queue_response(
        state,
        stream_id,
        stream,
        431,
        [],
        [],
        encoder.OmitLength,
      ))
    }

    False, False -> start_request(state, block, fields)
  }
}

fn start_request(
  state: State,
  block: FieldBlock,
  fields: List(#(BitArray, BitArray)),
) -> Result(State, ConnectionStop) {
  let stream_id = block.stream_id

  let parsed_request =
    parser.parse_request_fields(fields, state.scheme, state.options.websocket)

  case parsed_request {
    Error(_malformed) -> Ok(reset_stream(state, stream_id, frame.ProtocolError))
    Ok(parser.DecodedRequest(content_length: Some(length), ..))
      if block.end_stream && length != 0
    -> Ok(reset_stream(state, stream_id, frame.ProtocolError))

    Ok(parser.DecodedRequest(request:, content_length:, protocol:)) -> {
      let request =
        http2.RequestStream(
          commands: state.commands,
          stream_id:,
          has_body: !block.end_stream,
          pending_body_bytes: <<>>,
          pending_trailers: None,
          body_bytes_received: 0,
          body_read_timeout_ms: state.options.body_read_timeout_ms,
          peer: state.peer,
          connect_protocol: protocol,
        )
        |> connection.Http2
        |> request.set_body(request, _)

      let pid =
        worker.start(
          state.connection_messages,
          state.commands,
          stream_id,
          request,
          state.handler,
          state.options.websocket_limits,
        )

      let request_kind = case request.method {
        http.Head -> HeadRequest
        http.Connect -> ConnectRequest
        _method -> OrdinaryRequest
      }

      let expect_continue =
        !block.end_stream
        && content_length != Some(0)
        && request.method != http.Connect
        && list.any(request.headers, fn(header) {
          header.0 == "expect"
          && field.has_continue_expectation(<<header.1:utf8>>)
        })

      let stream =
        Stream(
          ..new_stream(state, block.end_stream, Some(pid)),
          request_kind:,
          expect_continue:,
          content_length:,
        )

      Ok(
        State(
          ..state,
          streams: dict.insert(state.streams, stream_id, stream),
          workers: children.register(state.workers, pid, stream_id),
        ),
      )
    }
  }
}

fn new_stream(
  state: State,
  end_stream: Bool,
  worker: option.Option(process.Pid),
) -> Stream {
  Stream(
    request_kind: OrdinaryRequest,
    expect_continue: False,
    outbound: AwaitingResponse,
    inbound: case end_stream {
      True -> InputDelivered
      False -> Receiving
    },
    worker:,
    send_window: state.peer_initial_window_size,
    recv_window: state.local_initial_window_size,
    scheduled: False,
    pending_write_ack: None,
    lifecycle_signals: None,
    files: [],
    unread: bytes_tree.new(),
    unread_body_bytes: 0,
    reader: NoReader,
    trailers: [],
    content_length: None,
    received_body_bytes: 0,
  )
}

// Request trailers ------------------------------------------------------------

fn receive_trailers(
  state: State,
  block: FieldBlock,
  fields: List(#(BitArray, BitArray)),
) -> Result(State, ConnectionStop) {
  case dict.get(state.streams, block.stream_id) {
    Error(Nil) -> closed_stream_headers(state, block.stream_id)

    Ok(stream) -> {
      let parsed_trailers = parser.parse_trailer_fields(fields)

      case stream.inbound, block.end_stream, parsed_trailers {
        EndStreamReceived, _end_stream, _trailers
        | InputDelivered, _end_stream, _trailers
        -> stream_error(state, block.stream_id, frame.StreamClosed)
        Receiving, False, _trailers ->
          stream_error(state, block.stream_id, frame.ProtocolError)
        Receiving, True, Error(_malformed) ->
          stream_error(state, block.stream_id, frame.ProtocolError)

        Receiving, True, Ok(trailers) -> {
          let length_mismatch =
            content_length_mismatch(
              stream.content_length,
              stream.received_body_bytes,
              True,
            )

          case length_mismatch {
            True -> stream_error(state, block.stream_id, frame.ProtocolError)

            False ->
              Stream(
                ..stream,
                inbound: EndStreamReceived,
                trailers: case stream.reader {
                  ReadTimedOut -> []
                  NoReader | Waiting(_reader) -> trailers
                },
              )
              |> process_request_body(state, block.stream_id, _)
              |> Ok
          }
        }
      }
    }
  }
}

fn content_length_mismatch(
  content_length: option.Option(Int),
  received: Int,
  complete: Bool,
) -> Bool {
  case content_length {
    None -> False
    Some(expected) -> received > expected || complete && received != expected
  }
}

fn closed_stream_headers(
  state: State,
  stream_id: Int,
) -> Result(State, ConnectionStop) {
  case list.contains(state.reset_streams, stream_id) {
    True -> Ok(state)
    False -> Error(SendGoawayAndStop(state, frame.ProtocolError))
  }
}

// Control frames --------------------------------------------------------------

fn receive_priority(
  state: State,
  stream_id: Int,
  dependency: Int,
) -> Result(State, ConnectionStop) {
  case dependency == stream_id {
    True -> stream_error(state, stream_id, frame.ProtocolError)
    False -> Ok(state)
  }
}

fn receive_rst_stream(
  state: State,
  stream_id: Int,
) -> Result(State, ConnectionStop) {
  case classify_stream_id(state, stream_id) {
    Idle -> Error(SendGoawayAndStop(state, frame.ProtocolError))
    Closed -> Ok(state)

    Tracked(stream) -> {
      use state <- result.map(count_reset(state, stream))
      remove_stream(state, stream_id, stream)
    }
  }
}

fn receive_window_update(
  state: State,
  stream_id: Int,
  increment: Int,
) -> Result(State, ConnectionStop) {
  let stream_state = classify_stream_id(state, stream_id)

  case stream_id, increment, stream_state {
    0, 0, _stream_state -> Error(SendGoawayAndStop(state, frame.ProtocolError))

    0, _increment, _stream_state ->
      case state.send_window + increment > frame.max_window_size {
        True -> Error(SendGoawayAndStop(state, frame.FlowControlError))
        False -> Ok(State(..state, send_window: state.send_window + increment))
      }

    _stream_id, _increment, Idle ->
      Error(SendGoawayAndStop(state, frame.ProtocolError))
    _stream_id, _increment, Closed -> Ok(state)
    _stream_id, 0, Tracked(_stream) ->
      stream_error(state, stream_id, frame.ProtocolError)

    _stream_id, _increment, Tracked(stream) ->
      case stream.send_window + increment > frame.max_window_size {
        True -> stream_error(state, stream_id, frame.FlowControlError)

        False ->
          Stream(..stream, send_window: stream.send_window + increment)
          |> schedule_stream_if_sendable(state, stream_id, _)
          |> Ok
      }
  }
}

// Settings and handshake ------------------------------------------------------

fn apply_settings(
  state: State,
  settings: List(frame.Setting),
) -> Result(State, ConnectionStop) {
  use state <- result.map(list.try_fold(settings, state, apply_setting))
  queue_wire_bytes(state, frame.encode(frame.Settings(ack: True, settings: [])))
}

fn apply_setting(
  state: State,
  setting: frame.Setting,
) -> Result(State, ConnectionStop) {
  case setting {
    frame.HeaderTableSize(size) -> {
      let size = int.min(size, frame.default_header_table_size)

      case size == alpacki.dynamic_max_size(state.encoder) {
        True -> Ok(state)

        False ->
          Ok(
            State(..state, encoder: alpacki.resize_dynamic(state.encoder, size)),
          )
      }
    }

    frame.InitialWindowSize(size) -> change_initial_window(state, size)
    frame.MaxFrameSize(size) -> Ok(State(..state, peer_max_frame_size: size))
    frame.EnablePush(_enabled)
    | frame.MaxConcurrentStreams(_limit)
    | frame.EnableConnectProtocol(_enabled)
    | frame.MaxHeaderListSize(_size) -> Ok(state)
  }
}

fn change_initial_window(
  state: State,
  size: Int,
) -> Result(State, ConnectionStop) {
  let delta = size - state.peer_initial_window_size
  let state = State(..state, peer_initial_window_size: size)

  use state, stream_id, stream <- dict.fold(state.streams, Ok(state))
  use state <- result.try(state)
  let send_window = stream.send_window + delta

  case send_window > frame.max_window_size {
    True -> Error(SendGoawayAndStop(state, frame.FlowControlError))

    False ->
      Ok(schedule_stream_if_sendable(
        state,
        stream_id,
        Stream(..stream, send_window:),
      ))
  }
}

fn receive_settings_ack(state: State) -> State {
  case state.settings_acknowledged {
    True -> state

    False -> {
      let limit = state.options.header_table_size
      let decoder = case limit < alpacki.dynamic_max_size(state.decoder) {
        True -> alpacki.expect_table_size_update(state.decoder)
        False -> state.decoder
      }

      let delta =
        state.options.initial_window_size - state.local_initial_window_size
      let state =
        State(
          ..state,
          settings_acknowledged: True,
          decoder:,
          decoder_table_size_limit: limit,
          local_initial_window_size: state.options.initial_window_size,
        )

      use state, stream_id, stream <- dict.fold(state.streams, state)
      let stream = Stream(..stream, recv_window: stream.recv_window + delta)
      let #(state, stream) = case stream.reader {
        NoReader if stream.recv_window == state.local_initial_window_size -> #(
          state,
          stream,
        )
        _reader -> refill_stream_window(state, stream_id, stream)
      }

      State(..state, streams: dict.insert(state.streams, stream_id, stream))
    }
  }
}

fn handshake_timeout(state: State) -> Result(State, ConnectionStop) {
  case state.phase, state.settings_acknowledged {
    AwaitingSettings, _acknowledged ->
      Error(SendGoawayAndStop(state, frame.ProtocolError))
    _phase, False -> Error(SendGoawayAndStop(state, frame.SettingsTimeout))
    _phase, True -> Ok(state)
  }
}

// Worker commands -------------------------------------------------------------

fn handle_command(state: State, command: http2.StreamCommand) -> State {
  case command {
    http2.BodyReadTimedOut(stream_id) ->
      case dict.get(state.streams, stream_id) {
        Ok(stream) ->
          update_or_remove_stream(
            state,
            stream_id,
            mark_body_read_timed_out(stream),
          )
        Error(Nil) -> state
      }

    http2.ReadBody(stream_id:, reader:) ->
      case dict.get(state.streams, stream_id) {
        Ok(Stream(reader: NoReader, ..) as stream) ->
          process_request_body(
            state,
            stream_id,
            Stream(..stream, reader: Waiting(reader)),
          )

        Ok(_busy_or_expired) -> {
          http2.send_body_event(reader, http2.ReadFailed)
          state
        }

        Error(Nil) -> {
          http2.send_body_event(reader, http2.DoneEvent([]))
          state
        }
      }

    http2.WriteHeaders(stream_id:, ack:, status:, headers:, lifecycle_signals:) ->
      case dict.get(state.streams, stream_id) {
        Ok(Stream(outbound: AwaitingResponse, ..) as stream) ->
          start_streaming(
            state,
            stream_id,
            stream,
            status,
            headers,
            lifecycle_signals,
            ack,
          )

        Ok(_stream) | Error(Nil) -> refuse_write(state, ack)
      }

    http2.AbortResponse(stream_id) ->
      case dict.get(state.streams, stream_id) {
        Ok(Stream(outbound: SendingData(outbox), ..) as stream) ->
          case outbox.is_input_ended(outbox) {
            True -> state
            False ->
              abort_stream(
                state,
                stream_id,
                Stream(..stream, worker: None),
                frame.InternalError,
              )
          }
        Ok(_stream) | Error(Nil) -> state
      }

    http2.WriteData(stream_id:, data:, response_end:, ack:) ->
      case dict.get(state.streams, stream_id) {
        Ok(Stream(outbound: SendingData(outbox), ..) as stream) ->
          case outbox.is_input_ended(outbox) {
            False ->
              queue_data(
                state,
                stream_id,
                stream,
                outbox,
                data,
                response_end,
                ack,
              )

            True -> refuse_write(state, ack)
          }

        Ok(_stream) | Error(Nil) -> refuse_write(state, ack)
      }
  }
}

// Worker responses ------------------------------------------------------------

fn receive_response(
  state: State,
  stream_id: Int,
  response: response.Response(connection.Body),
) -> State {
  case dict.get(state.streams, stream_id) {
    Ok(Stream(outbound: AwaitingResponse, ..) as stream) ->
      respond(state, stream_id, stream, response)

    Ok(_stream) | Error(Nil) -> {
      file.release_body(response.body)
      state
    }
  }
}

fn respond(
  state: State,
  stream_id: Int,
  stream: Stream,
  response: response.Response(connection.Body),
) -> State {
  let status = response.status
  let plan = encoder.response_plan(status, stream.request_kind == HeadRequest)

  case plan {
    encoder.InvalidStatus -> {
      logging.log(
        logging.Error,
        "A handler answered with status " <> int.to_string(status),
      )
      file.release_body(response.body)

      reset_stream(state, stream_id, frame.InternalError)
    }

    encoder.HeadersOnly(length) ->
      queue_headers_only(state, stream_id, stream, response, length)
    encoder.HeadResponse ->
      queue_headers_only(
        state,
        stream_id,
        stream,
        response,
        encoder.head_length(response.body),
      )
    encoder.SendBody ->
      case open_body(response.body, state.options.file_read_threshold) {
        Ok(#(pieces, size, files)) ->
          queue_response(
            state,
            stream_id,
            Stream(..stream, files:),
            status,
            response.headers,
            pieces,
            encoder.SetLength(size),
          )

        Error(UnexpectedStreamingBody) -> {
          logging.log(
            logging.Error,
            "HTTP/2 worker forwarded a streaming response without a writer",
          )

          reset_stream(state, stream_id, frame.InternalError)
        }

        Error(FileOpenFailed) -> {
          logging.log(
            logging.Error,
            "Could not open the file of an HTTP/2 response",
          )

          queue_response(
            state,
            stream_id,
            stream,
            500,
            [],
            [],
            encoder.SetLength(0),
          )
        }
      }
  }
}

fn queue_headers_only(
  state: State,
  stream_id: Int,
  stream: Stream,
  response: response.Response(connection.Body),
  length: encoder.ContentLengthPolicy,
) -> State {
  file.release_body(response.body)

  queue_response(
    state,
    stream_id,
    stream,
    response.status,
    response.headers,
    [],
    length,
  )
}

type OpenBodyError {
  FileOpenFailed
  UnexpectedStreamingBody
}

fn open_body(
  body: connection.Body,
  threshold: Int,
) -> Result(
  #(List(outbox.Piece), Int, List(connection.FileDescriptor)),
  OpenBodyError,
) {
  case body {
    connection.Bytes(tree) -> {
      let size = bytes_tree.byte_size(tree)
      Ok(#([outbox.Bytes(tree, size)], size, []))
    }

    connection.Text(text) -> {
      let size = string.code_unit_size(text)
      Ok(#([outbox.Bytes(bytes_tree.from_string(text), size)], size, []))
    }

    connection.Empty -> Ok(#([], 0, []))
    connection.File(connection.OpenFile(descriptor:, offset:, length:)) ->
      Ok(#([outbox.File(descriptor, offset, length)], length, [descriptor]))

    connection.File(connection.PendingFile(path:, offset:, length:))
      if length <= threshold
    -> {
      use bits <- result.map(
        file.read_range(path, offset, length)
        |> result.replace_error(FileOpenFailed),
      )
      #([outbox.bytes(bits)], length, [])
    }

    connection.File(connection.PendingFile(path:, offset:, length:)) -> {
      use descriptor <- result.map(
        file.open(path) |> result.replace_error(FileOpenFailed),
      )
      #([outbox.File(descriptor, offset, length)], length, [descriptor])
    }

    connection.Streaming(_streaming)
    | connection.Sse(_sse)
    | connection.Websocket(_websocket) -> Error(UnexpectedStreamingBody)
  }
}

fn queue_response(
  state: State,
  stream_id: Int,
  stream: Stream,
  status: Int,
  response_headers: List(#(String, String)),
  pieces: List(outbox.Piece),
  length: encoder.ContentLengthPolicy,
) -> State {
  let fields =
    encoder.response_fields(
      status,
      response_headers,
      length,
      stream.request_kind == ConnectRequest,
      date(),
    )

  case fields {
    Error(encoder.UnsafeHeader(name)) -> {
      log_unsafe_header(name)

      let state = queue_file_closes(state, stream.files)
      let stream = Stream(..stream, files: [])

      queue_response(
        state,
        stream_id,
        stream,
        500,
        [],
        [],
        encoder.SetLength(0),
      )
    }

    Ok(fields) -> {
      let outbox =
        list.fold(pieces, outbox.new(), outbox.push)
        |> outbox.end_input

      case outbox.queued_bytes(outbox) {
        0 -> {
          let stream_after_response =
            Stream(..stream, outbound: EndStreamQueued, files: [])

          state
          |> queue_field_block(stream_id, fields, True)
          |> queue_file_closes(stream.files)
          |> update_or_remove_stream(stream_id, stream_after_response)
        }

        _size -> {
          let sending_stream = Stream(..stream, outbound: SendingData(outbox))

          state
          |> queue_field_block(stream_id, fields, False)
          |> queue_data_frame_or_schedule(stream_id, sending_stream)
        }
      }
    }
  }
}

// Streaming responses ---------------------------------------------------------

fn start_streaming(
  state: State,
  stream_id: Int,
  stream: Stream,
  status: Int,
  response_headers: List(#(String, String)),
  lifecycle_signals: option.Option(process.Subject(http2.StreamLifecycleSignal)),
  ack: process.Subject(http2.WriteAck),
) -> State {
  let fields =
    encoder.response_fields(
      status,
      response_headers,
      encoder.PreserveLength,
      stream.request_kind == ConnectRequest,
      date(),
    )

  case fields {
    Error(encoder.UnsafeHeader(name)) -> {
      log_unsafe_header(name)

      refuse_write(state, ack)
      |> reset_stream(stream_id, frame.InternalError)
    }

    Ok(fields) -> {
      process.send(ack, http2.Accepted)

      case state.shutdown, lifecycle_signals {
        Serving, _signals | _shutdown, None -> Nil
        _shutdown, Some(lifecycle_signals) ->
          process.send(lifecycle_signals, http2.Draining)
      }

      let stream =
        Stream(
          ..stream,
          outbound: SendingData(outbox.new()),
          lifecycle_signals:,
        )

      state
      |> queue_field_block(stream_id, fields, False)
      |> update_or_remove_stream(stream_id, stream)
    }
  }
}

fn queue_data(
  state: State,
  stream_id: Int,
  stream: Stream,
  outbox: outbox.Outbox,
  data: BitArray,
  response_end: http2.ResponseEnd,
  ack: process.Subject(http2.WriteAck),
) -> State {
  let outbox =
    outbox.push(outbox, outbox.bytes(data))
    |> outbox.with_response_end(response_end)

  let stream =
    Stream(
      ..stream,
      outbound: SendingData(outbox),
      pending_write_ack: Some(ack),
    )
    |> acknowledge_write_if_ready(state.options)

  case response_end, outbox.queued_bytes(outbox) {
    http2.Trailers(fields), 0 ->
      queue_trailers(state, stream_id, stream, fields)
    http2.EndStream, 0 if stream.send_window >= 0 ->
      queue_empty_end_stream(state, stream_id, stream)
    _end, _size -> queue_data_frame_or_schedule(state, stream_id, stream)
  }
}

fn refuse_write(state: State, ack: process.Subject(http2.WriteAck)) -> State {
  process.send(ack, http2.WriteClosed)
  state
}

fn log_unsafe_header(name: String) -> Nil {
  logging.log(
    logging.Error,
    "Handler produced an unsafe response header: " <> name,
  )
}

@external(erlang, "gnomon", "date")
fn date() -> BitArray

// Process exits ---------------------------------------------------------------

fn handle_exit(
  state: State,
  exit: process.ExitMessage,
) -> Result(State, ConnectionStop) {
  case state.parent == Ok(exit.pid), exit.reason {
    True, process.Abnormal(reason) ->
      case http2.is_shutdown(reason) {
        True -> Ok(begin_shutdown(state))
        False -> Error(StopWithoutGoaway(state))
      }

    True, process.Normal | True, process.Killed ->
      Error(StopWithoutGoaway(state))
    False, _reason -> Ok(worker_exited(state, exit.pid))
  }
}

fn worker_exited(state: State, pid: process.Pid) -> State {
  case children.exited(state.workers, pid) {
    Error(Nil) -> state

    Ok(#(workers, stream_id)) -> {
      let state = State(..state, workers:)

      case dict.get(state.streams, stream_id) {
        Ok(Stream(worker: Some(worker), ..) as stream) if worker == pid -> {
          let stream =
            Stream(
              ..stream,
              worker: None,
              pending_write_ack: None,
              lifecycle_signals: None,
            )

          let unfinished = case stream.outbound {
            AwaitingResponse -> True
            SendingData(outbox) -> !outbox.is_input_ended(outbox)
            EndStreamQueued -> False
          }

          case unfinished, stream.request_kind == ConnectRequest {
            True, True -> abort_stream(state, stream_id, stream, frame.Cancel)
            True, False ->
              abort_stream(state, stream_id, stream, frame.InternalError)
            False, _tunnel -> update_or_remove_stream(state, stream_id, stream)
          }
        }

        Ok(_stream) | Error(Nil) -> state
      }
    }
  }
}

// DATA frame scheduling -------------------------------------------------------

fn queue_data_frame_or_schedule(
  state: State,
  stream_id: Int,
  stream: Stream,
) -> State {
  case queue.is_empty(state.ready_stream_ids), stream.outbound {
    True, SendingData(outbox) ->
      case queue_data_frame(state, stream_id, stream, outbox) {
        Processed(state, _size) -> state
        ConnectionBlocked | StreamBlocked ->
          schedule_stream_if_sendable(state, stream_id, stream)
      }

    _ready, _outbound -> schedule_stream_if_sendable(state, stream_id, stream)
  }
}

fn queue_ready_data_frames(state: State, budget: Int) -> State {
  case budget <= 0, queue.pop(state.ready_stream_ids) {
    _exhausted, Error(Nil) -> state
    True, Ok(_ready) -> schedule_output_resume(state)

    False, Ok(#(stream_id, ready_stream_ids)) -> {
      let state = State(..state, ready_stream_ids:)

      case dict.get(state.streams, stream_id) {
        Ok(Stream(outbound: SendingData(outbox), ..) as stream) -> {
          let stream = Stream(..stream, scheduled: False)

          case queue_data_frame(state, stream_id, stream, outbox) {
            Processed(state, size) ->
              queue_ready_data_frames(state, budget - size)

            ConnectionBlocked ->
              State(
                ..state,
                ready_stream_ids: queue.push_front(
                  state.ready_stream_ids,
                  stream_id,
                ),
              )

            StreamBlocked ->
              State(
                ..state,
                streams: dict.insert(state.streams, stream_id, stream),
              )
              |> queue_ready_data_frames(budget)
          }
        }

        Ok(_stream) | Error(Nil) -> queue_ready_data_frames(state, budget)
      }
    }
  }
}

type DataFrameResult {
  Processed(State, payload_length: Int)
  ConnectionBlocked
  StreamBlocked
}

fn queue_data_frame(
  state: State,
  stream_id: Int,
  stream: Stream,
  outbox: outbox.Outbox,
) -> DataFrameResult {
  let limit =
    state.send_window
    |> int.min(stream.send_window)
    |> int.min(state.peer_max_frame_size)

  case outbox.queued_bytes(outbox) {
    0 -> StreamBlocked
    _size if stream.send_window <= 0 -> StreamBlocked
    _size if limit <= 0 -> ConnectionBlocked

    _size ->
      case outbox.take(outbox, limit, file.read) {
        Error(_file_error) -> {
          logging.log(
            logging.Error,
            "Could not read the file of an HTTP/2 response",
          )

          Processed(
            abort_stream(state, stream_id, stream, frame.InternalError),
            0,
          )
        }

        Ok(#(piece, response_end, outbox)) -> {
          let size = outbox.piece_size(piece)
          let end_stream = response_end == http2.EndStream

          let state =
            State(..state, send_window: state.send_window - size)
            |> queue_wire_bytes(frame.data_header(stream_id, end_stream, size))
            |> queue_payload(piece)

          let stream =
            Stream(
              ..stream,
              outbound: SendingData(outbox),
              send_window: stream.send_window - size,
            )
            |> acknowledge_write_if_ready(state.options)

          let state = case response_end {
            http2.Trailers(fields) ->
              queue_trailers(state, stream_id, stream, fields)
            http2.EndStream ->
              mark_response_end_queued(state, stream_id, stream)
            http2.MoreData ->
              schedule_stream_if_sendable(state, stream_id, stream)
          }

          Processed(state, size)
        }
      }
  }
}

fn schedule_stream_if_sendable(
  state: State,
  stream_id: Int,
  stream: Stream,
) -> State {
  case stream.outbound {
    SendingData(outbox) if stream.send_window > 0 && !stream.scheduled ->
      case outbox.queued_bytes(outbox), outbox.is_input_ended(outbox) {
        0, True -> queue_empty_end_stream(state, stream_id, stream)
        0, False -> update_or_remove_stream(state, stream_id, stream)
        _size, _ended ->
          State(
            ..state,
            ready_stream_ids: queue.push(state.ready_stream_ids, stream_id),
            streams: dict.insert(
              state.streams,
              stream_id,
              Stream(..stream, scheduled: True),
            ),
          )
      }

    _outbound -> update_or_remove_stream(state, stream_id, stream)
  }
}

fn acknowledge_write_if_ready(
  stream: Stream,
  options: http2.Options,
) -> Stream {
  let queued_bytes = case stream.outbound {
    SendingData(outbox) -> outbox.queued_bytes(outbox)
    AwaitingResponse | EndStreamQueued -> 0
  }

  case stream.pending_write_ack {
    Some(ack) if queued_bytes <= options.write_ack_threshold_bytes -> {
      process.send(ack, http2.Accepted)
      Stream(..stream, pending_write_ack: None)
    }

    Some(_ack) | None -> stream
  }
}

// Ending a response -----------------------------------------------------------

fn queue_empty_end_stream(
  state: State,
  stream_id: Int,
  stream: Stream,
) -> State {
  state
  |> queue_wire_bytes(frame.data_header(stream_id, True, 0))
  |> mark_response_end_queued(stream_id, stream)
}

fn queue_trailers(
  state: State,
  stream_id: Int,
  stream: Stream,
  fields: List(#(String, String)),
) -> State {
  state
  |> queue_field_block(stream_id, encoder.trailer_fields(fields), True)
  |> mark_response_end_queued(stream_id, stream)
}

fn mark_response_end_queued(
  state: State,
  stream_id: Int,
  stream: Stream,
) -> State {
  let files = stream.files
  let stream =
    Stream(
      ..stream,
      outbound: EndStreamQueued,
      files: [],
      pending_write_ack: None,
    )

  state
  |> queue_file_closes(files)
  |> update_or_remove_stream(stream_id, stream)
}

// Stream resets and cleanup ---------------------------------------------------

fn stream_error(
  state: State,
  stream_id: Int,
  error: frame.ErrorCode,
) -> Result(State, ConnectionStop) {
  case classify_stream_id(state, stream_id) {
    Idle -> Error(SendGoawayAndStop(state, error))
    Closed -> Ok(reset_stream(state, stream_id, error))

    Tracked(stream) -> {
      use state <- result.map(count_reset(state, stream))
      reset_stream(state, stream_id, error)
    }
  }
}

fn count_reset(state: State, stream: Stream) -> Result(State, ConnectionStop) {
  case stream.worker {
    None -> Ok(state)

    Some(_pid) -> {
      let now = connection.monotonic_ms()
      let elapsed = now - state.resets.window_start

      let resets = case elapsed > state.options.rapid_reset_window_ms {
        True -> ResetBudget(window_start: now, count: 1)
        False -> ResetBudget(..state.resets, count: state.resets.count + 1)
      }

      case resets.count > state.options.rapid_reset_threshold {
        True -> Error(SendGoawayAndStop(state, frame.EnhanceYourCalm))
        False -> Ok(State(..state, resets:))
      }
    }
  }
}

fn update_or_remove_stream(
  state: State,
  stream_id: Int,
  stream: Stream,
) -> State {
  case stream.outbound, stream.inbound, stream.worker {
    EndStreamQueued, InputDelivered, _worker
    | EndStreamQueued, EndStreamReceived, None
    -> State(..state, streams: dict.delete(state.streams, stream_id))
    EndStreamQueued, Receiving, None ->
      State(..state, streams: dict.insert(state.streams, stream_id, stream))
      |> reset_stream(stream_id, frame.NoError)
    _outbound, _inbound, _worker ->
      State(..state, streams: dict.insert(state.streams, stream_id, stream))
  }
}

fn abort_stream(
  state: State,
  stream_id: Int,
  stream: Stream,
  error: frame.ErrorCode,
) -> State {
  State(..state, streams: dict.insert(state.streams, stream_id, stream))
  |> reset_stream(stream_id, error)
}

const recent_reset_limit = 100

fn reset_stream(state: State, stream_id: Int, error: frame.ErrorCode) -> State {
  let state =
    State(
      ..state,
      reset_streams: list.take(
        [stream_id, ..state.reset_streams],
        recent_reset_limit,
      ),
    )
    |> queue_wire_bytes(frame.encode(frame.RstStream(stream_id:, error:)))

  case dict.get(state.streams, stream_id) {
    Ok(stream) -> remove_stream(state, stream_id, stream)
    Error(Nil) -> state
  }
}

fn remove_stream(state: State, stream_id: Int, stream: Stream) -> State {
  let workers = case stream.worker {
    Some(pid) -> children.reset(state.workers, pid, state.connection_messages)
    None -> state.workers
  }

  State(..state, workers:, streams: dict.delete(state.streams, stream_id))
  |> queue_file_closes(stream.files)
}

// Encoding header blocks ------------------------------------------------------

fn queue_field_block(
  state: State,
  stream_id: Int,
  fields: List(alpacki.HeaderField),
  end_stream: Bool,
) -> State {
  let #(block, encoder) =
    alpacki.encode_header_block(fields, state.encoder, True)
  let max_frame_size = state.peer_max_frame_size

  let frames = case block {
    <<fragment:bytes-size(max_frame_size), rest:bits>> if rest != <<>> -> <<
      frame.encode(frame.Headers(
        stream_id:,
        end_stream:,
        end_headers: False,
        dependency: None,
        fragment:,
      )):bits,
      continuation_frames(stream_id, rest, max_frame_size):bits,
    >>

    _block ->
      frame.encode(frame.Headers(
        stream_id:,
        end_stream:,
        end_headers: True,
        dependency: None,
        fragment: block,
      ))
  }

  queue_wire_bytes(State(..state, encoder:), frames)
}

fn continuation_frames(
  stream_id: Int,
  block: BitArray,
  max_frame_size: Int,
) -> BitArray {
  case block {
    <<fragment:bytes-size(max_frame_size), rest:bits>> if rest != <<>> -> <<
      frame.encode(frame.Continuation(stream_id:, end_headers: False, fragment:)):bits,
      continuation_frames(stream_id, rest, max_frame_size):bits,
    >>

    _block ->
      frame.encode(frame.Continuation(
        stream_id:,
        end_headers: True,
        fragment: block,
      ))
  }
}

// Output batching -------------------------------------------------------------

const write_batch_threshold_bytes = 262_144

fn should_batch_output(state: State) -> Bool {
  state.queued_wire_bytes > 0
  && state.queued_wire_bytes < write_batch_threshold_bytes
  && message_queue_length() > 0
}

@external(erlang, "ewe_ffi", "message_queue_length")
fn message_queue_length() -> Int

fn schedule_output_resume(state: State) -> State {
  case state.resuming {
    True -> state

    False -> {
      process.send(state.connection_messages, connection.Http2ResumeOutput)
      State(..state, resuming: True)
    }
  }
}

// Socket writes ---------------------------------------------------------------

type OutputOperation {
  WireBytes(bytes_tree.BytesTree)
  SendFile(descriptor: connection.FileDescriptor, offset: Int, length: Int)
  CloseFile(connection.FileDescriptor)
}

fn queue_wire_bytes(state: State, bits: BitArray) -> State {
  let output = case state.output {
    [WireBytes(frames), ..output] -> [
      WireBytes(bytes_tree.append(frames, bits)),
      ..output
    ]

    output -> [WireBytes(bytes_tree.from_bit_array(bits)), ..output]
  }

  State(
    ..state,
    output:,
    queued_wire_bytes: state.queued_wire_bytes + bit_array.byte_size(bits),
  )
}

fn queue_payload(state: State, piece: outbox.Piece) -> State {
  let #(output, size) = case piece, state.output {
    outbox.Bytes(bytes:, size:), [WireBytes(frames), ..output] -> #(
      [WireBytes(bytes_tree.append_tree(frames, bytes)), ..output],
      size,
    )

    outbox.Bytes(bytes:, size:), output -> #([WireBytes(bytes), ..output], size)

    outbox.File(descriptor:, offset:, length:), output -> #(
      [SendFile(descriptor:, offset:, length:), ..output],
      length,
    )
  }

  State(..state, output:, queued_wire_bytes: state.queued_wire_bytes + size)
}

fn queue_file_closes(
  state: State,
  files: List(connection.FileDescriptor),
) -> State {
  let output =
    list.fold(files, state.output, fn(output, descriptor) {
      [CloseFile(descriptor), ..output]
    })

  State(..state, output:)
}

fn flush_output(
  state: State,
  connection: tup.Connection,
) -> Result(State, Nil) {
  let #(transport, socket) = tup.socket(connection)

  list.reverse(state.output)
  |> list.try_each(fn(operation) {
    case operation {
      WireBytes(frames) ->
        tup.send(connection, frames) |> result.replace_error(Nil)
      SendFile(descriptor:, offset:, length:) ->
        file.send_range(transport, socket, descriptor, offset, length)
        |> result.replace_error(Nil)
      CloseFile(descriptor) -> Ok(file.close(descriptor))
    }
  })
  |> result.replace(State(..state, output: [], queued_wire_bytes: 0))
}

// Idle timeout ----------------------------------------------------------------

fn idle_timeout(state: State) -> Result(State, ConnectionStop) {
  let idle_for = connection.monotonic_ms() - state.last_activity
  let timeout = state.options.idle_timeout_ms
  let quiet = dict.is_empty(state.streams) && children.count(state.workers) == 0

  case quiet && idle_for >= timeout {
    True -> Error(SendGoawayAndStop(state, frame.NoError))

    False -> {
      let wait = case quiet {
        True -> timeout - idle_for
        False -> timeout
      }

      process.send_after(
        state.connection_messages,
        wait,
        connection.Http2IdleTimeout,
      )

      Ok(state)
    }
  }
}

// Connection shutdown ---------------------------------------------------------

fn begin_shutdown(state: State) -> State {
  case state.shutdown_deadline {
    Some(_deadline) -> state
    None -> {
      let timeout = state.options.shutdown_timeout_ms
      let reserve = shutdown_reserve_ms(timeout)
      let drain_timeout = timeout - reserve
      let parent_margin = reserve / 2
      let deadline = connection.monotonic_ms() + timeout - parent_margin

      process.send_after(
        state.connection_messages,
        drain_timeout,
        connection.Http2DrainTimeout,
      )

      dict.each(state.streams, fn(_stream_id, stream) {
        case stream.lifecycle_signals {
          Some(lifecycle_signals) ->
            process.send(lifecycle_signals, http2.Draining)
          None -> Nil
        }
      })

      let state = State(..state, shutdown_deadline: Some(deadline))

      case state.shutdown {
        Serving -> initiate_goaway(state)
        AwaitingShutdownPingAck | Draining(..) -> state
      }
    }
  }
}

const max_stream_id = 2_147_483_647

const shutdown_ping = <<"shutdown">>

fn initiate_goaway(state: State) -> State {
  let goaway =
    frame.encode(
      frame.Goaway(
        last_stream_id: max_stream_id,
        error: frame.NoError,
        debug: <<>>,
      ),
    )
  let ping = frame.encode(frame.Ping(ack: False, data: shutdown_ping))

  State(..state, shutdown: AwaitingShutdownPingAck)
  |> queue_wire_bytes(goaway)
  |> queue_wire_bytes(ping)
}

fn receive_ping_ack(state: State, data: BitArray) -> State {
  case state.shutdown, data == shutdown_ping {
    AwaitingShutdownPingAck, True -> queue_final_goaway(state)
    _shutdown, _matches_shutdown_ping -> state
  }
}

fn receive_goaway(
  state: State,
  error: frame.ErrorCode,
) -> Result(State, ConnectionStop) {
  case error, state.shutdown {
    frame.NoError, Draining(..) -> Ok(state)
    frame.NoError, Serving | frame.NoError, AwaitingShutdownPingAck ->
      Ok(queue_final_goaway(state))
    _error, _shutdown -> Error(StopWithoutGoaway(state))
  }
}

fn queue_final_goaway(state: State) -> State {
  let last_stream_id = state.highest_seen_stream_id
  let goaway =
    frame.encode(
      frame.Goaway(last_stream_id:, error: frame.NoError, debug: <<>>),
    )

  State(..state, shutdown: Draining(goaway_last_stream_id: last_stream_id))
  |> queue_wire_bytes(goaway)
}

pub fn stop_workers(state: State) -> Nil {
  case children.count(state.workers) {
    0 -> Nil
    _count -> {
      let deadline = case state.shutdown_deadline {
        Some(deadline) -> deadline
        None -> {
          let grace = shutdown_reserve_ms(state.options.shutdown_timeout_ms) / 2
          connection.monotonic_ms() + grace
        }
      }

      children.terminate(state.workers, state.connection_messages, deadline)
    }
  }
}

fn shutdown_reserve_ms(timeout_ms: Int) -> Int {
  timeout_ms / 10
}
