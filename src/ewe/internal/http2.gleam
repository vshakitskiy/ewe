import alpacki
import ewe/internal/connection
import ewe/internal/field
import ewe/internal/file
import ewe/internal/http2/connection as http2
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

pub type Next {
  Continue(State)
  Close
}

pub opaque type State {
  State(
    phase: ReceivePhase,
    shutdown: ShutdownState,
    buffer: BitArray,
    output: List(Segment),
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
    workers: dict.Dict(process.Pid, Int),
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

type FieldBlock {
  FieldBlock(
    stream_id: Int,
    purpose: Purpose,
    end_stream: Bool,
    dependency: option.Option(Int),
    fragments: BitArray,
    continuations: Int,
  )
}

type Purpose {
  OpensRequest
  Trailers
  ClosedStream
}

type Segment {
  WireBytes(bytes_tree.BytesTree)
  SendFile(descriptor: connection.FileDescriptor, offset: Int, length: Int)
  CloseFile(connection.FileDescriptor)
}

type ShutdownState {
  Serving
  AwaitingShutdownPingAck
  Draining(goaway_last_stream_id: Int)
}

type Stream {
  Stream(
    is_head_request: Bool,
    outbound: OutboundState,
    inbound: InboundState,
    is_connect_request: Bool,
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
    reader: option.Option(process.Subject(http2.BodyEvent)),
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

type InboundState {
  Receiving
  EndStreamReceived
  InputDelivered
}

type ResetBudget {
  ResetBudget(window_start: Int, count: Int)
}

type Halt {
  Fail(state: State, error: frame.ErrorCode)
  Quit(state: State)
}

const max_stream_id = 2_147_483_647

const remembered_resets = 100

const worker_grace_ms = 5000

const transmit_budget_bytes = 1_048_576

const write_batch_threshold_bytes = 262_144

const shutdown_ping = <<"shutdown">>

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

  let now = monotonic_ms()
  let state =
    State(
      phase: AwaitingSettings,
      shutdown: Serving,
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
      workers: dict.new(),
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

  state
  |> queue_wire_bytes(
    frame.encode(frame.Settings(ack: False, settings: settings(options))),
  )
  |> open_connection_window
  |> receive_bytes(rest)
  |> finish_connection_turn(connection)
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
    True ->
      State(..state, recv_window: state.recv_window + increment)
      |> queue_wire_bytes(frame.encode(frame.WindowUpdate(0, increment)))
    False -> state
  }
}

pub fn handle_message(
  state: State,
  message: tup.Message(connection.ConnectionMessage),
  connection: tup.Connection,
) -> Next {
  case message {
    tup.Incoming(bytes) -> receive_bytes(state, bytes)
    tup.User(connection.Http2Command(command)) ->
      Ok(handle_command(state, command))
    tup.User(connection.Http2Respond(stream_id:, response:)) ->
      Ok(receive_response(state, stream_id, response))
    tup.User(connection.Http2Exit(exit)) -> handle_exit(state, exit)
    tup.User(connection.Http2HandshakeTimeout) -> handshake_timeout(state)
    tup.User(connection.Http2Resume) -> Ok(State(..state, resuming: False))
    tup.User(connection.Http2KillWorker(pid)) -> Ok(kill_worker(state, pid))
    tup.User(connection.Http2IdleTimeout) -> idle_timeout(state)
    tup.User(connection.IdleTimeout) -> Ok(state)
    tup.User(connection.Http2DrainTimeout) -> Error(Quit(state))
  }
  |> finish_connection_turn(connection)
}

fn finish_connection_turn(
  result: Result(State, Halt),
  connection: tup.Connection,
) -> Next {
  case result {
    Ok(state) -> {
      let state = transmit(state, transmit_budget_bytes)
      let finished = case state.shutdown {
        Draining(..) -> dict.is_empty(state.streams)
        Serving | AwaitingShutdownPingAck -> False
      }

      case !finished && hold_output(state) {
        True -> Continue(resume_later(state))
        False ->
          case flush_output(state, connection) {
            Ok(state) if !finished -> Continue(state)
            Ok(state) -> stop_connection(state)
            Error(Nil) -> stop_connection(state)
          }
      }
    }
    Error(Fail(state:, error:)) -> {
      let last_stream_id = case state.shutdown {
        Draining(goaway_last_stream_id:) -> goaway_last_stream_id
        Serving | AwaitingShutdownPingAck -> state.highest_seen_stream_id
      }
      let state =
        queue_wire_bytes(
          state,
          frame.encode(frame.Goaway(last_stream_id:, error:, debug: <<>>)),
        )
      let _written = flush_output(state, connection)
      stop_connection(state)
    }
    Error(Quit(state:)) -> stop_connection(state)
  }
}

fn receive_bytes(state: State, bytes: BitArray) -> Result(State, Halt) {
  State(
    ..state,
    buffer: connection.append_buffer(state.buffer, bytes),
    last_activity: monotonic_ms(),
  )
  |> process_frames
}

fn process_frames(state: State) -> Result(State, Halt) {
  case frame.decode(state.buffer, state.options.max_frame_size) {
    frame.Decoded(frame:, rest:) ->
      case handle_frame(State(..state, buffer: rest), frame) {
        Ok(state) -> process_frames(state)
        Error(halt) -> Error(halt)
      }
    frame.StreamError(stream_id:, error:, rest:) ->
      case stream_error(State(..state, buffer: rest), stream_id, error) {
        Ok(state) -> process_frames(state)
        Error(halt) -> Error(halt)
      }
    frame.ConnectionError(error) -> Error(Fail(state, error))
    frame.NeedMoreData -> Ok(state)
  }
}

fn handle_frame(state: State, received: frame.Frame) -> Result(State, Halt) {
  case state.phase, received {
    AwaitingSettings, frame.Settings(ack: False, settings:) ->
      apply_settings(State(..state, phase: AwaitingFrame), settings)
    AwaitingSettings, _frame -> Error(Fail(state, frame.ProtocolError))
    AwaitingContinuation(block),
      frame.Continuation(stream_id:, end_headers:, fragment:)
      if stream_id == block.stream_id
    -> continue_field_block(state, block, end_headers, fragment)
    AwaitingContinuation(_block), _frame ->
      Error(Fail(state, frame.ProtocolError))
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
      Error(Fail(state, frame.ProtocolError))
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
      Error(Fail(state, frame.ProtocolError))
    AwaitingFrame, frame.Unknown(..) -> Ok(state)
  }
}

type Lookup {
  Open(Stream)
  Idle
  Closed
}

fn lookup(state: State, stream_id: Int) -> Lookup {
  case dict.get(state.streams, stream_id) {
    Ok(stream) -> Open(stream)
    Error(Nil) ->
      case stream_id % 2 == 1 && stream_id <= state.highest_seen_stream_id {
        True -> Closed
        False -> Idle
      }
  }
}

fn receive_data(
  state: State,
  stream_id: Int,
  end_stream: Bool,
  data: BitArray,
  flow_control_bytes: Int,
) -> Result(State, Halt) {
  case lookup(state, stream_id) {
    Idle -> Error(Fail(state, frame.ProtocolError))
    Open(stream) -> {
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
      closed_stream_data(state, stream_id)
    }
  }
}

fn consume_connection_window(
  state: State,
  flow_control_bytes: Int,
) -> Result(State, Halt) {
  case flow_control_bytes > state.recv_window {
    True -> Error(Fail(state, frame.FlowControlError))
    False -> {
      let recv_window = state.recv_window - flow_control_bytes
      let target = connection_window(state.options)

      case recv_window <= target / 2 {
        False -> Ok(State(..state, recv_window:))
        True ->
          State(..state, recv_window: target)
          |> queue_wire_bytes(
            frame.encode(frame.WindowUpdate(0, target - recv_window)),
          )
          |> Ok
      }
    }
  }
}

fn connection_window(options: http2.Options) -> Int {
  case options.max_concurrent_streams {
    Some(limit) ->
      int.min(
        limit * options.recv_window_high_water_mark,
        frame.max_window_size,
      )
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
) -> Result(State, Halt) {
  let received_body_bytes =
    stream.received_body_bytes + bit_array.byte_size(data)

  case stream.inbound {
    EndStreamReceived | InputDelivered ->
      stream_error(state, stream_id, frame.StreamClosed)
    Receiving if flow_control_bytes > stream.recv_window ->
      stream_error(state, stream_id, frame.FlowControlError)
    Receiving ->
      case
        content_length_mismatch(
          stream.content_length,
          received_body_bytes,
          end_stream,
        )
      {
        True -> stream_error(state, stream_id, frame.ProtocolError)
        False ->
          Stream(
            ..stream,
            inbound: case end_stream {
              True -> EndStreamReceived
              False -> Receiving
            },
            recv_window: stream.recv_window - flow_control_bytes,
            unread: bytes_tree.append(stream.unread, data),
            unread_body_bytes: stream.unread_body_bytes
              + bit_array.byte_size(data),
            received_body_bytes:,
          )
          |> feed_reader(state, stream_id, _)
          |> Ok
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

fn feed_reader(state: State, stream_id: Int, stream: Stream) -> State {
  let stream = case stream.reader, body_event(stream) {
    Some(reader), Some(#(event, inbound)) -> {
      process.send(reader, event)
      Stream(
        ..stream,
        inbound:,
        reader: None,
        unread: bytes_tree.new(),
        unread_body_bytes: 0,
      )
    }
    Some(_reader), None | None, _event -> stream
  }

  let #(state, stream) = refill_stream_window(state, stream_id, stream)
  settle_stream(state, stream_id, stream)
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

  case stream.inbound == Receiving && at_low_water && increment > 0 {
    True -> #(
      queue_wire_bytes(
        state,
        frame.encode(frame.WindowUpdate(stream_id, increment)),
      ),
      Stream(..stream, recv_window: target),
    )
    False -> #(state, stream)
  }
}

fn begin_field_block(
  state: State,
  stream_id: Int,
  end_stream: Bool,
  end_headers: Bool,
  dependency: option.Option(Int),
  fragment: BitArray,
) -> Result(State, Halt) {
  let purpose = case lookup(state, stream_id) {
    Idle if stream_id % 2 == 1 -> Ok(OpensRequest)
    Idle -> Error(Fail(state, frame.ProtocolError))
    Open(_stream) -> Ok(Trailers)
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
) -> Result(State, Halt) {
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
) -> Result(State, Halt) {
  let block =
    FieldBlock(..block, fragments: <<block.fragments:bits, fragment:bits>>)

  case
    bit_array.byte_size(block.fragments) > state.options.max_header_block_bytes
    || block.continuations > state.options.max_continuation_frames
  {
    True -> Error(Fail(state, frame.EnhanceYourCalm))
    False ->
      case end_headers {
        False -> Ok(State(..state, phase: AwaitingContinuation(block)))
        True -> complete_field_block(state, block)
      }
  }
}

fn complete_field_block(
  state: State,
  block: FieldBlock,
) -> Result(State, Halt) {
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
) -> Result(#(State, List(#(BitArray, BitArray)), Int), Halt) {
  case alpacki.decode_header_block(block, state.decoder) {
    Ok(alpacki.DecodedHeaderBlock(
      headers:,
      decoded_size:,
      dynamic_table:,
      remaining: <<>>,
    )) ->
      case
        alpacki.dynamic_max_size(dynamic_table) > state.decoder_table_size_limit
      {
        True -> Error(Fail(state, frame.CompressionError))
        False ->
          Ok(#(State(..state, decoder: dynamic_table), headers, decoded_size))
      }
    Ok(alpacki.DecodedHeaderBlock(..)) | Error(_error) ->
      Error(Fail(state, frame.CompressionError))
  }
}

fn admit_stream(
  state: State,
  block: FieldBlock,
  fields: List(#(BitArray, BitArray)),
  oversized: Bool,
) -> Result(State, Halt) {
  let stream_id = block.stream_id
  let refused = case state.shutdown, state.options.max_concurrent_streams {
    Draining(goaway_last_stream_id:), _limit ->
      stream_id > goaway_last_stream_id
    _shutdown, Some(limit) ->
      dict.size(state.streams) >= limit || dict.size(state.workers) >= limit
    _shutdown, None -> False
  }

  case refused, oversized {
    True, _oversized -> Ok(reset_stream(state, stream_id, frame.RefusedStream))
    False, True -> Ok(answer_early(state, stream_id, block.end_stream, 431))
    False, False -> start_request(state, block, fields)
  }
}

fn start_request(
  state: State,
  block: FieldBlock,
  fields: List(#(BitArray, BitArray)),
) -> Result(State, Halt) {
  let stream_id = block.stream_id

  case
    parser.parse_request_fields(fields, state.scheme, state.options.websocket)
  {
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
        )
      let stream =
        Stream(
          ..new_stream(state, block.end_stream, Some(pid)),
          is_head_request: request.method == http.Head,
          is_connect_request: request.method == http.Connect,
          content_length:,
        )

      Ok(
        State(
          ..state,
          streams: dict.insert(state.streams, stream_id, stream),
          workers: dict.insert(state.workers, pid, stream_id),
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
    is_head_request: False,
    outbound: AwaitingResponse,
    inbound: case end_stream {
      True -> InputDelivered
      False -> Receiving
    },
    is_connect_request: False,
    worker:,
    send_window: state.peer_initial_window_size,
    recv_window: state.local_initial_window_size,
    scheduled: False,
    pending_write_ack: None,
    lifecycle_signals: None,
    files: [],
    unread: bytes_tree.new(),
    unread_body_bytes: 0,
    reader: None,
    trailers: [],
    content_length: None,
    received_body_bytes: 0,
  )
}

fn answer_early(
  state: State,
  stream_id: Int,
  end_stream: Bool,
  status: Int,
) -> State {
  let stream = new_stream(state, end_stream, None)
  send_response(state, stream_id, stream, status, [], [], Omitted)
}

fn receive_trailers(
  state: State,
  block: FieldBlock,
  fields: List(#(BitArray, BitArray)),
) -> Result(State, Halt) {
  case dict.get(state.streams, block.stream_id) {
    Error(Nil) -> closed_stream_headers(state, block.stream_id)
    Ok(stream) ->
      case
        stream.inbound,
        block.end_stream,
        parser.parse_trailer_fields(fields)
      {
        EndStreamReceived, _end_stream, _trailers
        | InputDelivered, _end_stream, _trailers
        -> stream_error(state, block.stream_id, frame.StreamClosed)
        Receiving, False, _trailers ->
          stream_error(state, block.stream_id, frame.ProtocolError)
        Receiving, True, Error(_malformed) ->
          stream_error(state, block.stream_id, frame.ProtocolError)
        Receiving, True, Ok(trailers) ->
          case
            content_length_mismatch(
              stream.content_length,
              stream.received_body_bytes,
              True,
            )
          {
            True -> stream_error(state, block.stream_id, frame.ProtocolError)
            False ->
              Stream(..stream, inbound: EndStreamReceived, trailers:)
              |> feed_reader(state, block.stream_id, _)
              |> Ok
          }
      }
  }
}

fn closed_stream_data(state: State, stream_id: Int) -> Result(State, Halt) {
  case list.contains(state.reset_streams, stream_id) {
    True -> Ok(state)
    False -> Ok(reset_stream(state, stream_id, frame.StreamClosed))
  }
}

fn closed_stream_headers(state: State, stream_id: Int) -> Result(State, Halt) {
  case list.contains(state.reset_streams, stream_id) {
    True -> Ok(state)
    False -> Error(Fail(state, frame.ProtocolError))
  }
}

fn receive_priority(
  state: State,
  stream_id: Int,
  dependency: Int,
) -> Result(State, Halt) {
  case dependency == stream_id {
    True -> stream_error(state, stream_id, frame.ProtocolError)
    False -> Ok(state)
  }
}

fn receive_rst_stream(state: State, stream_id: Int) -> Result(State, Halt) {
  case lookup(state, stream_id) {
    Idle -> Error(Fail(state, frame.ProtocolError))
    Closed -> Ok(state)
    Open(stream) -> {
      use state <- result.map(count_reset(state, stream))
      remove_stream(state, stream_id, stream)
    }
  }
}

fn receive_window_update(
  state: State,
  stream_id: Int,
  increment: Int,
) -> Result(State, Halt) {
  case stream_id, increment, lookup(state, stream_id) {
    0, 0, _lookup -> Error(Fail(state, frame.ProtocolError))
    0, _increment, _lookup ->
      case state.send_window + increment > frame.max_window_size {
        True -> Error(Fail(state, frame.FlowControlError))
        False -> Ok(State(..state, send_window: state.send_window + increment))
      }
    _stream_id, _increment, Idle -> Error(Fail(state, frame.ProtocolError))
    _stream_id, _increment, Closed -> Ok(state)
    _stream_id, 0, Open(_stream) ->
      stream_error(state, stream_id, frame.ProtocolError)
    _stream_id, _increment, Open(stream) ->
      case stream.send_window + increment > frame.max_window_size {
        True -> stream_error(state, stream_id, frame.FlowControlError)
        False ->
          Stream(..stream, send_window: stream.send_window + increment)
          |> schedule(state, stream_id, _)
          |> Ok
      }
  }
}

fn apply_settings(
  state: State,
  settings: List(frame.Setting),
) -> Result(State, Halt) {
  use state <- result.map(list.try_fold(settings, state, apply_setting))
  queue_wire_bytes(state, frame.encode(frame.Settings(ack: True, settings: [])))
}

fn apply_setting(state: State, setting: frame.Setting) -> Result(State, Halt) {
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

fn change_initial_window(state: State, size: Int) -> Result(State, Halt) {
  let delta = size - state.peer_initial_window_size
  let state = State(..state, peer_initial_window_size: size)

  use state, stream_id, stream <- dict.fold(state.streams, Ok(state))
  use state <- result.try(state)
  let send_window = stream.send_window + delta

  case send_window > frame.max_window_size {
    True -> Error(Fail(state, frame.FlowControlError))
    False -> Ok(schedule(state, stream_id, Stream(..stream, send_window:)))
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
      let streams =
        dict.map_values(state.streams, fn(_stream_id, stream) {
          Stream(..stream, recv_window: stream.recv_window + delta)
        })

      State(
        ..state,
        settings_acknowledged: True,
        decoder:,
        decoder_table_size_limit: limit,
        local_initial_window_size: state.options.initial_window_size,
        streams:,
      )
    }
  }
}

fn handshake_timeout(state: State) -> Result(State, Halt) {
  case state.phase, state.settings_acknowledged {
    AwaitingSettings, _acknowledged -> Error(Fail(state, frame.ProtocolError))
    _phase, False -> Error(Fail(state, frame.SettingsTimeout))
    _phase, True -> Ok(state)
  }
}

fn receive_ping_ack(state: State, data: BitArray) -> State {
  case state.shutdown, data == shutdown_ping {
    AwaitingShutdownPingAck, True -> send_final_goaway(state)
    _shutdown, _shutdown -> state
  }
}

fn send_final_goaway(state: State) -> State {
  let last_stream_id = state.highest_seen_stream_id

  State(..state, shutdown: Draining(goaway_last_stream_id: last_stream_id))
  |> queue_wire_bytes(
    frame.encode(
      frame.Goaway(last_stream_id:, error: frame.NoError, debug: <<>>),
    ),
  )
}

fn receive_goaway(state: State, error: frame.ErrorCode) -> Result(State, Halt) {
  case error, state.shutdown {
    frame.NoError, Draining(..) -> Ok(state)
    frame.NoError, Serving | frame.NoError, AwaitingShutdownPingAck ->
      Ok(send_final_goaway(state))
    _error, _shutdown -> Error(Quit(state))
  }
}

fn stream_error(
  state: State,
  stream_id: Int,
  error: frame.ErrorCode,
) -> Result(State, Halt) {
  case lookup(state, stream_id) {
    Idle -> Error(Fail(state, error))
    Closed -> Ok(reset_stream(state, stream_id, error))
    Open(stream) -> {
      use state <- result.map(count_reset(state, stream))
      reset_stream(state, stream_id, error)
    }
  }
}

fn reset_stream(state: State, stream_id: Int, error: frame.ErrorCode) -> State {
  let state =
    State(
      ..state,
      reset_streams: list.take(
        [stream_id, ..state.reset_streams],
        remembered_resets,
      ),
    )
    |> queue_wire_bytes(frame.encode(frame.RstStream(stream_id:, error:)))

  case dict.get(state.streams, stream_id) {
    Ok(stream) -> remove_stream(state, stream_id, stream)
    Error(Nil) -> state
  }
}

fn count_reset(state: State, stream: Stream) -> Result(State, Halt) {
  case stream.worker {
    None -> Ok(state)
    Some(_pid) -> {
      let now = monotonic_ms()
      let resets = case
        now - state.resets.window_start > state.options.rapid_reset_window_ms
      {
        True -> ResetBudget(window_start: now, count: 1)
        False -> ResetBudget(..state.resets, count: state.resets.count + 1)
      }

      case resets.count > state.options.rapid_reset_threshold {
        True -> Error(Fail(state, frame.EnhanceYourCalm))
        False -> Ok(State(..state, resets:))
      }
    }
  }
}

fn remove_stream(state: State, stream_id: Int, stream: Stream) -> State {
  case stream.worker {
    Some(pid) -> {
      process.send_abnormal_exit(pid, "stream_reset")
      process.send_after(
        state.connection_messages,
        worker_grace_ms,
        connection.Http2KillWorker(pid),
      )
      Nil
    }
    None -> Nil
  }

  State(..state, streams: dict.delete(state.streams, stream_id))
  |> queue_file_closes(stream.files)
}

fn settle_stream(state: State, stream_id: Int, stream: Stream) -> State {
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

fn handle_command(state: State, command: http2.StreamCommand) -> State {
  case command {
    http2.ReadBody(stream_id:, reply_to:) ->
      case dict.get(state.streams, stream_id) {
        Ok(stream) ->
          feed_reader(
            state,
            stream_id,
            Stream(..stream, reader: Some(reply_to)),
          )
        Error(Nil) -> {
          process.send(reply_to, http2.DoneEvent([]))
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
    http2.WriteData(stream_id:, data:, end_stream:, ack:) ->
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
                end_stream,
                ack,
              )
            True -> refuse_write(state, ack)
          }
        Ok(_stream) | Error(Nil) -> refuse_write(state, ack)
      }
  }
}

fn refuse_write(state: State, ack: process.Subject(http2.WriteAck)) -> State {
  process.send(ack, http2.WriteClosed)
  state
}

fn respond(
  state: State,
  stream_id: Int,
  stream: Stream,
  response: response.Response(connection.Body),
) -> State {
  let status = response.status

  case status {
    _status if status < 200 || status > 599 -> {
      logging.log(
        logging.Error,
        "A handler answered with status " <> int.to_string(status),
      )
      file.release_body(response.body)
      reset_stream(state, stream_id, frame.InternalError)
    }
    204 -> no_content(state, stream_id, stream, response, Omitted)
    205 ->
      no_content(
        state,
        stream_id,
        stream,
        response,
        content_length(stream, status, Length(0)),
      )
    304 -> no_content(state, stream_id, stream, response, Unknown)
    _status if stream.is_head_request ->
      no_content(state, stream_id, stream, response, head_length(response.body))
    _status ->
      case open_body(response.body, state.options.file_read_threshold) {
        Ok(#(pieces, size, files)) ->
          send_response(
            state,
            stream_id,
            Stream(..stream, files:),
            status,
            response.headers,
            pieces,
            content_length(stream, status, Length(size)),
          )
        Error(_file_error) -> {
          logging.log(
            logging.Error,
            "Could not open the file of an HTTP/2 response",
          )
          send_response(state, stream_id, stream, 500, [], [], Length(0))
        }
      }
  }
}

fn content_length(
  stream: Stream,
  status: Int,
  length: ContentLength,
) -> ContentLength {
  case stream.is_connect_request && status >= 200 && status < 300 {
    True -> Omitted
    False -> length
  }
}

fn no_content(
  state: State,
  stream_id: Int,
  stream: Stream,
  response: response.Response(connection.Body),
  length: ContentLength,
) -> State {
  file.release_body(response.body)
  send_response(
    state,
    stream_id,
    stream,
    response.status,
    response.headers,
    [],
    length,
  )
}

fn head_length(body: connection.Body) -> ContentLength {
  case body {
    connection.Bytes(tree) -> Length(bytes_tree.byte_size(tree))
    connection.Text(text) -> Length(string.byte_size(text))
    connection.Empty -> Length(0)
    connection.File(connection.OpenFile(length:, ..))
    | connection.File(connection.PendingFile(length:, ..)) -> Length(length)
    connection.Streaming(_streaming)
    | connection.Sse(_sse)
    | connection.Websocket(_websocket) -> Unknown
  }
}

fn open_body(
  body: connection.Body,
  threshold: Int,
) -> Result(
  #(List(outbox.Piece), Int, List(connection.FileDescriptor)),
  file.FileError,
) {
  case body {
    connection.Bytes(tree) -> {
      let size = bytes_tree.byte_size(tree)
      Ok(#([outbox.Bytes(tree, size)], size, []))
    }
    connection.Text(text) -> {
      let size = string.byte_size(text)
      Ok(#([outbox.Bytes(bytes_tree.from_string(text), size)], size, []))
    }
    connection.Empty -> Ok(#([], 0, []))
    connection.File(connection.OpenFile(descriptor:, offset:, length:)) ->
      Ok(#([outbox.File(descriptor, offset, length)], length, [descriptor]))
    connection.File(connection.PendingFile(path:, offset:, length:))
      if length <= threshold
    -> {
      use bits <- result.map(file.read_range(path, offset, length))
      #([outbox.bytes(bits)], length, [])
    }
    connection.File(connection.PendingFile(path:, offset:, length:)) -> {
      use descriptor <- result.map(file.open(path))
      #([outbox.File(descriptor, offset, length)], length, [descriptor])
    }
    connection.Streaming(_streaming)
    | connection.Sse(_sse)
    | connection.Websocket(_websocket) -> Ok(#([], 0, []))
  }
}

fn send_response(
  state: State,
  stream_id: Int,
  stream: Stream,
  status: Int,
  response_headers: List(#(String, String)),
  pieces: List(outbox.Piece),
  length: ContentLength,
) -> State {
  case response_fields(status, response_headers, length, date()) {
    Error(UnsafeHeader(name)) -> {
      log_unsafe_header(name)

      state
      |> queue_file_closes(stream.files)
      |> send_response(
        stream_id,
        Stream(..stream, files: []),
        500,
        [],
        [],
        Length(0),
      )
    }
    Ok(fields) -> {
      let outbox =
        list.fold(pieces, outbox.new(), outbox.push)
        |> outbox.end_input

      case outbox.queued_bytes(outbox) {
        0 ->
          state
          |> queue_field_block(stream_id, fields, True)
          |> queue_file_closes(stream.files)
          |> settle_stream(
            stream_id,
            Stream(..stream, outbound: EndStreamQueued, files: []),
          )
        _size ->
          state
          |> queue_field_block(stream_id, fields, False)
          |> queue_data_frame_or_schedule(
            stream_id,
            Stream(..stream, outbound: SendingData(outbox)),
          )
      }
    }
  }
}

fn start_streaming(
  state: State,
  stream_id: Int,
  stream: Stream,
  status: Int,
  response_headers: List(#(String, String)),
  lifecycle_signals: option.Option(process.Subject(http2.StreamLifecycleSignal)),
  ack: process.Subject(http2.WriteAck),
) -> State {
  let length = content_length(stream, status, Unknown)

  case response_fields(status, response_headers, length, date()) {
    Error(UnsafeHeader(name)) -> {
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

      state
      |> queue_field_block(stream_id, fields, False)
      |> settle_stream(
        stream_id,
        Stream(
          ..stream,
          outbound: SendingData(outbox.new()),
          lifecycle_signals:,
        ),
      )
    }
  }
}

fn log_unsafe_header(name: String) -> Nil {
  logging.log(
    logging.Error,
    "Handler produced an unsafe response header: " <> name,
  )
}

fn queue_data(
  state: State,
  stream_id: Int,
  stream: Stream,
  outbox: outbox.Outbox,
  data: BitArray,
  end_stream: Bool,
  ack: process.Subject(http2.WriteAck),
) -> State {
  let outbox = outbox.push(outbox, outbox.bytes(data))
  let outbox = case end_stream {
    True -> outbox.end_input(outbox)
    False -> outbox
  }

  Stream(..stream, outbound: SendingData(outbox), pending_write_ack: Some(ack))
  |> release_ack(state.options)
  |> queue_data_frame_or_schedule(state, stream_id, _)
}

fn release_ack(stream: Stream, options: http2.Options) -> Stream {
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

fn handle_exit(state: State, exit: process.ExitMessage) -> Result(State, Halt) {
  case state.parent == Ok(exit.pid), exit.reason {
    True, process.Abnormal(reason) ->
      case http2.is_shutdown(reason) {
        True -> Ok(begin_shutdown(state))
        False -> Error(Quit(state))
      }
    True, process.Normal | True, process.Killed -> Error(Quit(state))
    False, _reason -> Ok(worker_exited(state, exit.pid))
  }
}

fn worker_exited(state: State, pid: process.Pid) -> State {
  case dict.get(state.workers, pid) {
    Error(Nil) -> state
    Ok(stream_id) -> {
      let state = State(..state, workers: dict.delete(state.workers, pid))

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

          case unfinished, stream.is_connect_request {
            True, True -> abort_stream(state, stream_id, stream, frame.Cancel)
            True, False ->
              abort_stream(state, stream_id, stream, frame.InternalError)
            False, _tunnel -> settle_stream(state, stream_id, stream)
          }
        }
        Ok(_stream) | Error(Nil) -> state
      }
    }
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

fn kill_worker(state: State, pid: process.Pid) -> State {
  case dict.has_key(state.workers, pid) {
    True -> process.kill(pid)
    False -> Nil
  }
  state
}

fn schedule(state: State, stream_id: Int, stream: Stream) -> State {
  let sendable = case stream.outbound {
    SendingData(outbox) ->
      case outbox.queued_bytes(outbox) {
        0 -> outbox.is_input_ended(outbox)
        _size -> stream.send_window > 0
      }
    AwaitingResponse | EndStreamQueued -> False
  }

  case sendable && !stream.scheduled {
    True ->
      State(
        ..state,
        ready_stream_ids: queue.push(state.ready_stream_ids, stream_id),
        streams: dict.insert(
          state.streams,
          stream_id,
          Stream(..stream, scheduled: True),
        ),
      )
    False -> settle_stream(state, stream_id, stream)
  }
}

fn queue_data_frame_or_schedule(
  state: State,
  stream_id: Int,
  stream: Stream,
) -> State {
  case queue.is_empty(state.ready_stream_ids), stream.outbound {
    True, SendingData(outbox) ->
      case queue_data_frame(state, stream_id, stream, outbox) {
        Processed(state, _size) -> state
        ConnectionBlocked | StreamBlocked -> schedule(state, stream_id, stream)
      }
    _ready, _outbound -> schedule(state, stream_id, stream)
  }
}

fn transmit(state: State, budget: Int) -> State {
  case budget <= 0, queue.pop(state.ready_stream_ids) {
    _exhausted, Error(Nil) -> state
    True, Ok(_ready) -> resume_later(state)
    False, Ok(#(stream_id, ready_stream_ids)) -> {
      let state = State(..state, ready_stream_ids:)

      case dict.get(state.streams, stream_id) {
        Ok(Stream(outbound: SendingData(outbox), ..) as stream) -> {
          let stream = Stream(..stream, scheduled: False)

          case queue_data_frame(state, stream_id, stream, outbox) {
            Processed(state, size) -> transmit(state, budget - size)
            ConnectionBlocked ->
              State(
                ..state,
                ready_stream_ids: queue.push_front(
                  state.ready_stream_ids,
                  stream_id,
                ),
                streams: dict.insert(
                  state.streams,
                  stream_id,
                  Stream(..stream, scheduled: True),
                ),
              )
            StreamBlocked ->
              State(
                ..state,
                streams: dict.insert(state.streams, stream_id, stream),
              )
              |> transmit(budget)
          }
        }
        Ok(_stream) | Error(Nil) -> transmit(state, budget)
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

  case outbox.queued_bytes(outbox), outbox.is_input_ended(outbox) {
    0, True ->
      state
      |> queue_wire_bytes(frame.data_header(stream_id, True, 0))
      |> finish_response(stream_id, stream)
      |> Processed(0)
    0, False -> StreamBlocked
    _size, _finished if stream.send_window <= 0 -> StreamBlocked
    _size, _finished if limit <= 0 -> ConnectionBlocked
    _size, _finished ->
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
        Ok(#(piece, last, outbox)) -> {
          let size = outbox.piece_size(piece)
          let state =
            State(..state, send_window: state.send_window - size)
            |> queue_wire_bytes(frame.data_header(stream_id, last, size))
            |> queue_payload(piece)
          let stream =
            Stream(
              ..stream,
              outbound: SendingData(outbox),
              send_window: stream.send_window - size,
            )
            |> release_ack(state.options)

          case last {
            True -> finish_response(state, stream_id, stream)
            False -> schedule(state, stream_id, stream)
          }
          |> Processed(size)
        }
      }
  }
}

fn finish_response(state: State, stream_id: Int, stream: Stream) -> State {
  state
  |> queue_file_closes(stream.files)
  |> settle_stream(
    stream_id,
    Stream(
      ..stream,
      outbound: EndStreamQueued,
      files: [],
      pending_write_ack: None,
    ),
  )
}

fn hold_output(state: State) -> Bool {
  state.queued_wire_bytes > 0
  && state.queued_wire_bytes < write_batch_threshold_bytes
  && message_queue_length() > 0
}

fn resume_later(state: State) -> State {
  case state.resuming {
    True -> state
    False -> {
      process.send(state.connection_messages, connection.Http2Resume)
      State(..state, resuming: True)
    }
  }
}

pub type ContentLength {
  Length(Int)
  Unknown
  Omitted
}

pub type UnsafeHeader {
  UnsafeHeader(name: String)
}

pub fn response_fields(
  status: Int,
  headers: List(#(String, String)),
  content_length: ContentLength,
  date: BitArray,
) -> Result(List(alpacki.HeaderField), UnsafeHeader) {
  use fields <- result.map(
    list.try_fold(headers, [], fn(fields, header) {
      case header.0, content_length {
        ":" <> _name, _length
        | "connection", _length
        | "keep-alive", _length
        | "proxy-connection", _length
        | "transfer-encoding", _length
        | "upgrade", _length
        | "te", _length
        | "date", _length
        | "content-length", Length(_length)
        | "content-length", Omitted
        -> Ok(fields)
        name, _length ->
          case
            field.find_forbidden_response_byte(name),
            field.find_forbidden_response_byte(header.1)
          {
            Error(Nil), Error(Nil) ->
              Ok([response_field(name, header.1), ..fields])
            _name, _value -> Error(UnsafeHeader(name))
          }
      }
    }),
  )

  let fields = list.reverse(fields)

  let fields = case content_length {
    Length(length) -> [
      response_field("content-length", int.to_string(length)),
      ..fields
    ]
    Unknown | Omitted -> fields
  }

  [
    response_field(":status", int.to_string(status)),
    alpacki.HeaderField(<<"date">>, date, alpacki.WithIndexing),
    ..fields
  ]
}

fn response_field(name: String, value: String) -> alpacki.HeaderField {
  let indexing = case name {
    ":status"
    | "accept-ranges"
    | "access-control-allow-credentials"
    | "access-control-allow-headers"
    | "access-control-allow-methods"
    | "access-control-allow-origin"
    | "access-control-expose-headers"
    | "access-control-max-age"
    | "allow"
    | "cache-control"
    | "content-encoding"
    | "content-language"
    | "content-security-policy"
    | "content-type"
    | "cross-origin-embedder-policy"
    | "cross-origin-opener-policy"
    | "cross-origin-resource-policy"
    | "link"
    | "location"
    | "permissions-policy"
    | "referrer-policy"
    | "server"
    | "strict-transport-security"
    | "trailer"
    | "vary"
    | "x-content-type-options"
    | "x-frame-options"
    | "x-xss-protection" -> alpacki.WithIndexing
    "set-cookie" -> alpacki.NeverIndexed
    _name -> alpacki.WithoutIndexing
  }

  alpacki.HeaderField(<<name:utf8>>, <<value:utf8>>, indexing)
}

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
  |> list.try_each(fn(segment) {
    case segment {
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

fn begin_shutdown(state: State) -> State {
  case state.shutdown {
    AwaitingShutdownPingAck | Draining(..) -> state
    Serving -> {
      dict.each(state.streams, fn(_stream_id, stream) {
        case stream.lifecycle_signals {
          Some(lifecycle_signals) ->
            process.send(lifecycle_signals, http2.Draining)
          None -> Nil
        }
      })

      process.send_after(
        state.connection_messages,
        state.options.drain_timeout_ms,
        connection.Http2DrainTimeout,
      )

      State(..state, shutdown: AwaitingShutdownPingAck)
      |> queue_wire_bytes(
        frame.encode(
          frame.Goaway(
            last_stream_id: max_stream_id,
            error: frame.NoError,
            debug: <<>>,
          ),
        ),
      )
      |> queue_wire_bytes(
        frame.encode(frame.Ping(ack: False, data: shutdown_ping)),
      )
    }
  }
}

fn idle_timeout(state: State) -> Result(State, Halt) {
  let idle_for = monotonic_ms() - state.last_activity
  let timeout = state.options.idle_timeout_ms
  let quiet = dict.is_empty(state.streams) && dict.is_empty(state.workers)

  case quiet && idle_for >= timeout {
    True -> Error(Fail(state, frame.NoError))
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

fn stop_connection(state: State) -> Next {
  stop_workers(state)
  Close
}

pub fn stop_workers(state: State) -> Nil {
  use pid, _stream_id <- dict.each(state.workers)
  process.send_abnormal_exit(pid, "connection_closed")
}

@external(erlang, "ewe_ffi", "message_queue_length")
fn message_queue_length() -> Int

@external(erlang, "ewe_ffi", "monotonic_ms")
fn monotonic_ms() -> Int

@external(erlang, "gnomon", "date")
fn date() -> BitArray
