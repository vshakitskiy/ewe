import ewe/internal/connection
import ewe/internal/http1/connection as http1_connection
import ewe/internal/http1/encoder
import ewe/internal/http1/session as socket_session
import ewe/internal/rescue
import ewe/internal/sse
import gleam/erlang/process
import gleam/option
import tup/socket

// Session handling ------------------------------------------------------------

pub fn run(
  session_connection: http1_connection.SseConnection,
  on_init: fn(connection.SseConnection, process.Selector(user_message)) ->
    #(user_state, process.Selector(user_message)),
  handler: fn(connection.SseConnection, user_state, user_message) ->
    connection.Next(user_state, user_message),
  on_close: fn(user_state) -> Nil,
) -> connection.Outcome {
  let #(state, messages) =
    on_init(connection.Http1Sse(session_connection), process.new_selector())

  let session =
    Session(
      session_connection:,
      handler:,
      on_close:,
      selector: socket_session.selector(session_connection.transport, messages),
      state:,
      input_state: NoInputReceived,
    )

  let activated =
    socket_session.activate(
      session_connection.transport,
      session_connection.socket,
    )

  case activated {
    Ok(Nil) -> loop(session)
    Error(reason) -> {
      let outcome = connection.StoppedAbnormal(socket.describe_error(reason))
      finish_without_keep_alive(session, outcome)
    }
  }
}

type Session(user_state, user_message) {
  Session(
    session_connection: http1_connection.SseConnection,
    handler: fn(connection.SseConnection, user_state, user_message) ->
      connection.Next(user_state, user_message),
    on_close: fn(user_state) -> Nil,
    selector: process.Selector(socket_session.Message(user_message)),
    state: user_state,
    input_state: InputState,
  )
}

type InputState {
  NoInputReceived
  InputDiscarded
}

fn loop(session: Session(user_state, user_message)) -> connection.Outcome {
  let conn = session.session_connection

  case socket_session.receive(conn.transport, conn.socket, session.selector) {
    socket_session.Data(_data) ->
      loop(Session(..session, input_state: InputDiscarded))
    socket_session.Closed | socket_session.Shutdown ->
      finish_without_keep_alive(session, connection.Stopped)
    socket_session.Failed(reason) ->
      finish_without_keep_alive(session, connection.StoppedAbnormal(reason))

    socket_session.User(message) -> {
      let handle = connection.Http1Sse(conn)

      let next = {
        use <- rescue.run_message_handler("server-sent events handler")
        session.handler(handle, session.state, message)
      }

      case next {
        connection.Continue(user_state: state, selector:) -> {
          let selector =
            option.map(selector, socket_session.selector(conn.transport, _))
            |> option.unwrap(session.selector)

          loop(Session(..session, state:, selector:))
        }

        connection.Stop -> {
          let keep_alive = case session.input_state {
            NoInputReceived -> http1_connection.KeepAlive
            InputDiscarded -> http1_connection.CloseAfterResponse
          }

          finish_session(session, connection.Stopped, keep_alive)
        }

        connection.StopAbnormal(reason) ->
          finish_without_keep_alive(session, connection.StoppedAbnormal(reason))
      }
    }
  }
}

// Session shutdown ------------------------------------------------------------

fn finish_without_keep_alive(
  session: Session(user_state, user_message),
  outcome: connection.Outcome,
) -> connection.Outcome {
  finish_session(session, outcome, http1_connection.CloseAfterResponse)
}

fn finish_session(
  session: Session(user_state, user_message),
  outcome: connection.Outcome,
  keep_alive: http1_connection.KeepAlive,
) -> connection.Outcome {
  let session_connection = session.session_connection
  let transport = session_connection.transport
  let socket = session_connection.socket

  let reuse = case keep_alive {
    http1_connection.KeepAlive ->
      socket_session.restore_passive(transport, socket)
    http1_connection.CloseAfterResponse -> http1_connection.CloseAfterResponse
  }

  let sent = encoder.end_stream(transport, socket, session_connection.framing)
  let keep_alive = case sent {
    Ok(Nil) -> reuse
    Error(_reason) -> http1_connection.CloseAfterResponse
  }

  http1_connection.ResponseStreamFinished(keep_alive:)
  |> process.send(session_connection.request_signals, _)

  {
    use <- rescue.run_and_log("server-sent events close handler")
    session.on_close(session.state)
  }

  outcome
}

// Sending events --------------------------------------------------------------

pub fn send(
  session_connection: http1_connection.SseConnection,
  event: sse.Event,
) -> Result(Nil, socket.SocketError) {
  sse.encode(event)
  |> encoder.frame_stream_chunk(session_connection.framing)
  |> socket.send(session_connection.transport, session_connection.socket, _)
}
