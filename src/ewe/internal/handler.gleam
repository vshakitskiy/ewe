import ewe/internal/connection
import ewe/internal/http1
import ewe/internal/http1/connection as http1_connection
import ewe/internal/http2
import ewe/internal/http2/connection as http2_connection
import gleam/bit_array
import gleam/erlang/atom
import gleam/erlang/process
import gleam/option
import logging
import tup
import tup/socket

// Connection handling ---------------------------------------------------------

pub type State {
  Detecting(Detection)
  Http1(http1.State)
  Http2(http2.State)
}

pub type Detection {
  Detection(
    allowed_protocols: AllowedProtocols,
    buffer: BitArray,
    idle_timer: process.Timer,
    idle_deadline_ms: Int,
    connection_messages: process.Subject(connection.ConnectionMessage),
    handler: connection.Handler,
    http1_options: http1_connection.Options,
    http2_options: http2_connection.Options,
  )
}

pub type AllowedProtocols {
  OnlyHttp2
  Http1OrHttp2
}

pub fn on_init(
  handler: connection.Handler,
  http1_options: http1_connection.Options,
  http2_options: http2_connection.Options,
) {
  fn(
    connection: tup.Connection,
    selector: process.Selector(connection.ConnectionMessage),
  ) {
    let connection_messages = process.new_subject()
    let idle_deadline_ms =
      connection.monotonic_ms() + http1_options.idle_timeout_ms

    let idle_timer =
      process.send_after(
        connection_messages,
        http1_options.idle_timeout_ms,
        connection.IdleTimeout(idle_deadline_ms),
      )

    let #(transport, socket) = tup.socket(connection)
    let protocol = socket.negotiated_protocol(transport, socket)

    let state = case transport, protocol {
      socket.Tcp, _protocol | socket.Ssl, Ok(<<"h2">>) -> {
        let allowed_protocols = case transport {
          socket.Tcp -> Http1OrHttp2
          socket.Ssl -> OnlyHttp2
        }

        Detecting(Detection(
          allowed_protocols:,
          buffer: <<>>,
          idle_timer:,
          idle_deadline_ms:,
          connection_messages:,
          handler:,
          http1_options:,
          http2_options:,
        ))
      }

      socket.Ssl, _protocol ->
        Http1(http1.State(
          handler:,
          connection_messages:,
          request_buffer: <<>>,
          idle_timer:,
          idle_deadline_ms:,
          options: http1_options,
          date_cache: option.None,
        ))
    }

    #(state, process.select(selector, connection_messages))
  }
}

pub fn handle_message(
  connection: tup.Connection,
  state: State,
  message: tup.Message(connection.ConnectionMessage),
) -> tup.Next(State, connection.ConnectionMessage) {
  case state, message {
    Detecting(detection), tup.Incoming(data) ->
      detect_protocol(detection, data, connection)

    Http1(state), tup.Incoming(data) ->
      http1.State(
        ..state,
        request_buffer: connection.append_buffer(state.request_buffer, data),
      )
      |> http1.handle_message(connection)
      |> from_http1

    Http2(state), message ->
      http2.handle_message(state, message, connection)
      |> from_http2

    Detecting(..), tup.User(connection.IdleTimeout(_deadline)) -> stop_idle()

    Http1(current), tup.User(connection.IdleTimeout(deadline))
      if current.idle_deadline_ms == deadline
    -> stop_idle()
    Http1(current), tup.User(connection.IdleTimeout(_previous_deadline)) ->
      tup.continue(Http1(http1.rearm_idle_timer(current)))

    Detecting(..), tup.User(_message) | Http1(..), tup.User(_message) ->
      tup.continue(state)
  }
}

pub fn on_close(state: State) -> Nil {
  case state {
    Http2(state) -> http2.stop_workers(state)
    Detecting(..) | Http1(..) -> Nil
  }
}

fn stop_idle() -> tup.Next(State, connection.ConnectionMessage) {
  logging.log(logging.Debug, "Connection idled for too long!")
  tup.stop()
}

// Protocol detection ----------------------------------------------------------

fn detect_protocol(
  detection: Detection,
  data: BitArray,
  connection: tup.Connection,
) -> tup.Next(State, connection.ConnectionMessage) {
  let buffer = connection.append_buffer(detection.buffer, data)
  let preface = detect_http2_preface(buffer)

  case detection.allowed_protocols, preface {
    _allowed_protocols, Http2Preface(remaining:) -> {
      let _cancelled = process.cancel_timer(detection.idle_timer)

      start_http2(connection, detection, remaining)
    }

    _allowed_protocols, NeedMoreData ->
      tup.continue(Detecting(Detection(..detection, buffer:)))

    Http1OrHttp2, NotHttp2 ->
      http1.State(
        handler: detection.handler,
        connection_messages: detection.connection_messages,
        request_buffer: buffer,
        idle_timer: detection.idle_timer,
        idle_deadline_ms: detection.idle_deadline_ms,
        options: detection.http1_options,
        date_cache: option.None,
      )
      |> http1.handle_message(connection)
      |> from_http1

    OnlyHttp2, NotHttp2 | _allowed_protocols, InvalidHttp2Preface -> {
      logging.log(
        logging.Debug,
        "Closed a connection with an invalid HTTP/2 preface",
      )

      tup.stop()
    }
  }
}

pub type PrefaceDetection {
  NeedMoreData
  Http2Preface(remaining: BitArray)
  InvalidHttp2Preface
  NotHttp2
}

const client_preface = <<"PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n">>

pub fn detect_http2_preface(buffer: BitArray) -> PrefaceDetection {
  case buffer {
    <<"PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n", remaining:bits>> ->
      Http2Preface(remaining:)

    _buffer ->
      case bit_array.starts_with(client_preface, buffer), buffer {
        True, _buffer -> NeedMoreData
        False, <<"PRI * HTTP/2.0\r\n", _rest:bits>> -> InvalidHttp2Preface
        False, _buffer -> NotHttp2
      }
  }
}

// HTTP/2 startup --------------------------------------------------------------

const http2_active_count = 32

fn start_http2(
  connection: tup.Connection,
  detection: Detection,
  rest: BitArray,
) -> tup.Next(State, connection.ConnectionMessage) {
  process.trap_exits(True)

  let commands = process.new_subject()

  let selector =
    process.new_selector()
    |> process.select(detection.connection_messages)
    |> process.select_map(commands, connection.Http2Command)
    |> process.select_record(
      atom.create("$gen_call"),
      2,
      connection.Http2SupervisorCall,
    )
    |> process.select_trapped_exits(connection.Http2Exit)

  http2.start(
    connection,
    detection.handler,
    detection.http2_options,
    detection.connection_messages,
    commands,
    connection.parent_pid(),
    rest,
  )
  |> from_http2
  |> tup.with_selector(selector)
  |> tup.with_active_state(tup.Count(http2_active_count))
}

// Connection callback results -------------------------------------------------

fn from_http1(
  next: http1.Next,
) -> tup.Next(State, connection.ConnectionMessage) {
  case next {
    http1.Continue(state) -> tup.continue(Http1(state))
    http1.Close -> tup.stop()
    http1.CloseAbnormal(reason:) -> tup.stop_abnormal(reason)
  }
}

fn from_http2(
  next: http2.Next,
) -> tup.Next(State, connection.ConnectionMessage) {
  case next {
    http2.Continue(state) -> tup.continue(Http2(state))
    http2.Close(state) -> tup.stop_with_state(Http2(state))
  }
}
