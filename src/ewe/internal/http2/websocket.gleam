import ewe/internal/connection
import ewe/internal/http2/connection as http2
import ewe/internal/http2/worker
import ewe/internal/websocket
import gleam/erlang/process
import gleam/http
import gleam/http/request
import gleam/option
import gleam/result
import websocks

// Opening handshake -----------------------------------------------------------

pub type HandshakeError {
  MethodNotConnect
  WrongConnectProtocol
  UnsupportedVersion
}

pub fn handshake_error_to_string(error: HandshakeError) -> String {
  case error {
    MethodNotConnect -> "the handshake must be an extended CONNECT"
    WrongConnectProtocol ->
      "the :protocol pseudo-header does not name websocket"
    UnsupportedVersion -> "only sec-websocket-version 13 is supported"
  }
}

pub type Handshake {
  Handshake(compression: option.Option(websocks.CompressionExtensions))
}

pub fn handshake(
  request: request.Request(connection.Connection),
  protocol: option.Option(String),
) -> Result(Handshake, HandshakeError) {
  use Nil <- result.try(case request.method {
    http.Connect -> Ok(Nil)
    _method -> Error(MethodNotConnect)
  })

  use Nil <- result.try(case protocol {
    option.Some("websocket") -> Ok(Nil)
    option.Some(_other) | option.None -> Error(WrongConnectProtocol)
  })

  use Nil <- result.try(
    case request.get_header(request, "sec-websocket-version") {
      Ok("13") -> Ok(Nil)
      Ok(_other) | Error(Nil) -> Error(UnsupportedVersion)
    },
  )

  request.get_header(request, "sec-websocket-extensions")
  |> option.from_result
  |> websocket.compression
  |> Handshake
  |> Ok
}

// Session transport -----------------------------------------------------------

pub fn run(
  conn: http2.WebsocketStream,
  on_init: fn(connection.WebsocketConnection, process.Selector(user_message)) ->
    #(user_state, process.Selector(user_message)),
  handler: fn(
    connection.WebsocketConnection,
    user_state,
    websocket.Message(user_message),
  ) -> connection.Next(user_state, user_message),
  on_close: fn(user_state) -> Nil,
) -> connection.Outcome {
  request_body_event(conn)

  websocket.run(
    stream_transport(conn),
    conn.context,
    on_init,
    handler,
    on_close,
  )
}

type Event(user_message) {
  UserMessage(user_message)
  Body(http2.BodyEvent)
  LifecycleSignal(http2.StreamLifecycleSignal)
  Exited(connection.Exit)
}

const final_write_timeout_ms: Int = 5000

fn stream_transport(
  conn: http2.WebsocketStream,
) -> websocket.SessionTransport(Event(user_message), user_message) {
  websocket.SessionTransport(
    handle: fn(context) {
      connection.Http2Websocket(http2.WebsocketStream(..conn, context:))
    },
    selector: selector(conn, _),
    receive: receive_stream_event(conn, _),
    send: fn(frame) {
      worker.write(conn.writer, frame, http2.MoreData)
      |> result.map_error(http2.interrupted_to_string)
    },
    finish: fn(frame) {
      worker.write_within(
        conn.writer,
        frame,
        http2.EndStream,
        final_write_timeout_ms,
      )
      |> result.map_error(http2.interrupted_to_string)
    },
  )
}

fn selector(
  conn: http2.WebsocketStream,
  messages: process.Selector(user_message),
) -> process.Selector(Event(user_message)) {
  process.map_selector(messages, UserMessage)
  |> process.select_map(conn.body_events, Body)
  |> process.select_map(conn.lifecycle_signals, LifecycleSignal)
  |> connection.select_exits(Exited)
}

fn receive_stream_event(
  conn: http2.WebsocketStream,
  selector: process.Selector(Event(user_message)),
) -> websocket.Event(user_message) {
  case process.selector_receive_forever(selector) {
    Body(http2.ReadFailed) -> websocket.Gone
    Body(http2.ChunkEvent(data)) -> {
      request_body_event(conn)

      websocket.Data(data, end_of_input: False)
    }

    Body(http2.LastChunkEvent(data, _trailers)) ->
      websocket.Data(data, end_of_input: True)
    Body(http2.DoneEvent(_trailers)) -> websocket.Data(<<>>, end_of_input: True)
    UserMessage(message) -> websocket.User(message)
    LifecycleSignal(http2.Draining) -> websocket.Shutdown
    Exited(connection.LinkedProcessExitedNormally) ->
      receive_stream_event(conn, selector)
    Exited(connection.ParentExited) -> websocket.Gone
    Exited(connection.LinkedProcessFailed(reason)) -> websocket.Failed(reason)
  }
}

fn request_body_event(conn: http2.WebsocketStream) -> Nil {
  process.send(
    conn.writer.commands,
    http2.ReadBody(
      conn.writer.stream_id,
      http2.WebsocketReader(conn.body_events),
    ),
  )
}

// Sending frames --------------------------------------------------------------

pub fn send_text_frame(
  conn: http2.WebsocketStream,
  text: String,
) -> Result(Nil, http2.Interrupted) {
  let frame = websocket.text_frame(conn.context, text)
  worker.write(conn.writer, frame, http2.MoreData)
}

pub fn send_binary_frame(
  conn: http2.WebsocketStream,
  data: BitArray,
) -> Result(Nil, http2.Interrupted) {
  let frame = websocket.binary_frame(conn.context, data)
  worker.write(conn.writer, frame, http2.MoreData)
}

pub fn send_close_frame(
  conn: http2.WebsocketStream,
  reason: websocks.CloseReason,
) -> Result(Nil, http2.Interrupted) {
  let frame = websocket.close_frame(reason)
  worker.write(conn.writer, frame, http2.MoreData)
}
