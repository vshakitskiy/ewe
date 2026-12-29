import ewe/internal/connection
import ewe/internal/http2/connection as http2
import ewe/internal/http2/worker
import ewe/internal/rescue
import ewe/internal/sse
import gleam/bytes_tree
import gleam/erlang/process
import gleam/option
import gleam/result

// Session handling ------------------------------------------------------------

pub fn run(
  stream: http2.SseStream,
  on_init: fn(connection.SseConnection, process.Selector(user_message)) ->
    #(user_state, process.Selector(user_message)),
  handler: fn(connection.SseConnection, user_state, user_message) ->
    connection.Next(user_state, user_message),
  on_close: fn(user_state) -> Nil,
) -> connection.Outcome {
  let #(state, messages) =
    on_init(connection.Http2Sse(stream), process.new_selector())

  loop(Session(
    stream:,
    handler:,
    on_close:,
    selector: selector(stream, messages),
    state:,
  ))
}

type Event(user_message) {
  UserMessage(user_message)
  LifecycleSignal(http2.StreamLifecycleSignal)
  Exited(connection.Exit)
}

type Session(user_state, user_message) {
  Session(
    stream: http2.SseStream,
    handler: fn(connection.SseConnection, user_state, user_message) ->
      connection.Next(user_state, user_message),
    on_close: fn(user_state) -> Nil,
    selector: process.Selector(Event(user_message)),
    state: user_state,
  )
}

fn selector(
  stream: http2.SseStream,
  messages: process.Selector(user_message),
) -> process.Selector(Event(user_message)) {
  process.map_selector(messages, UserMessage)
  |> process.select_map(stream.lifecycle_signals, LifecycleSignal)
  |> connection.select_exits(Exited)
}

fn loop(session: Session(user_state, user_message)) -> connection.Outcome {
  case process.selector_receive_forever(session.selector) {
    Exited(connection.ParentExited) ->
      cleanup_session(session, connection.Stopped)
    Exited(connection.LinkedProcessExitedNormally) -> loop(session)
    Exited(connection.LinkedProcessFailed(reason)) ->
      cleanup_session(session, connection.StoppedAbnormal(reason))

    LifecycleSignal(http2.Draining) -> finish_stream(session)

    UserMessage(message) -> {
      let handle = connection.Http2Sse(session.stream)

      let next = {
        use <- rescue.run_message_handler("server-sent events handler")
        session.handler(handle, session.state, message)
      }

      case next {
        connection.Continue(user_state: state, selector: messages) -> {
          let selector =
            option.map(messages, selector(session.stream, _))
            |> option.unwrap(session.selector)

          loop(Session(..session, state:, selector:))
        }

        connection.Stop -> finish_stream(session)
        connection.StopAbnormal(reason) ->
          cleanup_session(session, connection.StoppedAbnormal(reason))
      }
    }
  }
}

// Session shutdown ------------------------------------------------------------

fn finish_stream(
  session: Session(user_state, user_message),
) -> connection.Outcome {
  let _sent = worker.finish_response(session.stream.writer)
  cleanup_session(session, connection.Stopped)
}

fn cleanup_session(
  session: Session(user_state, user_message),
  outcome: connection.Outcome,
) -> connection.Outcome {
  {
    use <- rescue.run_and_log("server-sent events close handler")
    session.on_close(session.state)
  }

  outcome
}

// Sending events --------------------------------------------------------------

pub fn send(
  stream: http2.SseStream,
  event: sse.Event,
) -> Result(Nil, http2.Interrupted) {
  sse.encode(event)
  |> bytes_tree.to_bit_array
  |> worker.send_chunk(stream.writer, _)
  |> result.replace(Nil)
}
