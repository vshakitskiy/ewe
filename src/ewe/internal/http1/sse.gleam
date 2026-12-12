import ewe/internal/connection
import ewe/internal/http1
import ewe/internal/http1/connection as http1_connection
import ewe/internal/http1/encoder
import ewe/internal/rescue
import ewe/internal/sse
import gleam/erlang/process
import gleam/option
import tup/socket

type Session(user_state, user_message) {
  Session(
    session_connection: http1_connection.SseConnection,
    handler: fn(connection.SseConnection, user_state, user_message) ->
      connection.Next(user_state, user_message),
    on_close: fn(user_state) -> Nil,
    selector: process.Selector(http1.SocketEvent(user_message)),
    state: user_state,
    input_state: InputState,
  )
}

type InputState {
  NoInputReceived
  InputDiscarded
}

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
      selector: http1.socket_selector(messages),
      state:,
      input_state: NoInputReceived,
    )

  case activate(session_connection) {
    Ok(Nil) -> loop(session)
    Error(reason) -> socket_failed(session, reason)
  }
}

fn loop(session: Session(user_state, user_message)) -> connection.Outcome {
  case process.selector_receive_forever(session.selector) {
    http1.SocketData(_data) ->
      loop(Session(..session, input_state: InputDiscarded))

    http1.SocketPassive ->
      case activate(session.session_connection) {
        Ok(Nil) -> loop(session)
        Error(reason) -> socket_failed(session, reason)
      }

    http1.Closed | http1.Exited(connection.ParentExited) ->
      finish_without_keep_alive(session, connection.Stopped)
    http1.Exited(connection.LinkedProcessExitedNormally) -> loop(session)
    http1.Failed(reason)
    | http1.Exited(connection.LinkedProcessFailed(reason)) ->
      finish_without_keep_alive(session, connection.StoppedAbnormal(reason))

    http1.UserMessage(message) -> {
      let handle = connection.Http1Sse(session.session_connection)

      let next = {
        use <- rescue.run_message_handler("server-sent events handler")
        session.handler(handle, session.state, message)
      }

      case next {
        connection.Continue(user_state: state, selector:) -> {
          let selector =
            option.map(selector, http1.socket_selector)
            |> option.unwrap(session.selector)

          loop(Session(..session, state:, selector:))
        }

        connection.Stop ->
          finish_session(
            session,
            connection.Stopped,
            keep_alive(session.input_state),
          )

        connection.StopAbnormal(reason) ->
          finish_without_keep_alive(session, connection.StoppedAbnormal(reason))
      }
    }
  }
}

fn keep_alive(input_state: InputState) -> http1_connection.KeepAlive {
  case input_state {
    NoInputReceived -> http1_connection.KeepAlive
    InputDiscarded -> http1_connection.CloseAfterResponse
  }
}

fn socket_failed(
  session: Session(user_state, user_message),
  reason: socket.SocketError,
) -> connection.Outcome {
  socket.describe_error(reason)
  |> connection.StoppedAbnormal
  |> finish_without_keep_alive(session, _)
}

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
  let _sent =
    encoder.end_stream(
      session_connection.transport,
      session_connection.socket,
      session_connection.framing,
    )

  http1_connection.ResponseStreamFinished(keep_alive:)
  |> http1_connection.StreamSignal
  |> process.send(session_connection.request_signals, _)

  {
    use <- rescue.run_and_log("server-sent events close handler")
    session.on_close(session.state)
  }

  outcome
}

pub fn send(
  session_connection: http1_connection.SseConnection,
  event: sse.Event,
) -> Result(Nil, socket.SocketError) {
  sse.encode(event)
  |> encoder.frame_stream_chunk(session_connection.framing)
  |> socket.send(session_connection.transport, session_connection.socket, _)
}

fn activate(
  session_connection: http1_connection.SseConnection,
) -> Result(Nil, socket.SocketError) {
  http1.activate_socket_batch(
    session_connection.transport,
    session_connection.socket,
  )
}
