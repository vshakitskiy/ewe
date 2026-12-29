import ewe/internal/connection
import ewe/internal/rescue
import gleam/bit_array
import gleam/erlang/process
import gleam/option
import websocks

// Compression negotiation -----------------------------------------------------

pub fn compression(
  extensions: option.Option(String),
) -> option.Option(websocks.CompressionExtensions) {
  case extensions {
    option.Some(header) ->
      case websocks.has_deflate(header) {
        True -> option.Some(websocks.get_compression_extensions(header))
        False -> option.None
      }

    option.None -> option.None
  }
}

// Session setup ---------------------------------------------------------------

pub type Message(user_message) {
  TextMessage(text: String)
  BinaryMessage(data: BitArray)
  UserMessage(message: user_message)
}

pub type SessionTransport(transport_event, user_message) {
  SessionTransport(
    handle: fn(websocks.Context) -> connection.WebsocketConnection,
    selector: fn(process.Selector(user_message)) ->
      process.Selector(transport_event),
    receive: fn(process.Selector(transport_event)) -> Event(user_message),
    send: fn(BitArray) -> Result(Nil, String),
    finish: fn(BitArray) -> Result(Nil, String),
  )
}

pub type Event(user_message) {
  Data(bytes: BitArray, end_of_input: Bool)
  User(message: user_message)
  Shutdown
  Gone
  Failed(reason: String)
}

pub fn run(
  transport: SessionTransport(transport_event, user_message),
  context: websocks.Context,
  on_init: fn(connection.WebsocketConnection, process.Selector(user_message)) ->
    #(user_state, process.Selector(user_message)),
  handler: fn(connection.WebsocketConnection, user_state, Message(user_message)) ->
    connection.Next(user_state, user_message),
  on_close: fn(user_state) -> Nil,
) -> connection.Outcome {
  let initialized = {
    use <- rescue.run
    on_init(transport.handle(context), process.new_selector())
  }

  case initialized {
    Error(reason) -> {
      websocks.close_context(context)

      connection.StoppedAbnormal(reason)
    }
    Ok(#(state, messages)) ->
      Session(
        transport:,
        handler:,
        on_close:,
        context:,
        selector: transport.selector(messages),
        state:,
      )
      |> loop
  }
}

// Incoming frames and messages ------------------------------------------------

type Session(transport_event, user_state, user_message) {
  Session(
    transport: SessionTransport(transport_event, user_message),
    handler: fn(
      connection.WebsocketConnection,
      user_state,
      Message(user_message),
    ) -> connection.Next(user_state, user_message),
    on_close: fn(user_state) -> Nil,
    context: websocks.Context,
    selector: process.Selector(transport_event),
    state: user_state,
  )
}

fn loop(
  session: Session(transport_event, user_state, user_message),
) -> connection.Outcome {
  case session.transport.receive(session.selector) {
    Data(bytes:, end_of_input:) ->
      Session(..session, context: websocks.push_data(session.context, bytes))
      |> decode_buffered_frames(end_of_input)

    User(message) -> {
      use session <- dispatch_message(session, UserMessage(message))
      loop(session)
    }

    Shutdown ->
      close(
        session,
        websocks.CloseReason(websocks.GoingAway, "server shutting down"),
      )

    Gone -> cleanup_session(session, connection.Stopped)
    Failed(reason) ->
      cleanup_session(session, connection.StoppedAbnormal(reason))
  }
}

fn decode_buffered_frames(
  session: Session(transport_event, user_state, user_message),
  end_of_input: Bool,
) -> connection.Outcome {
  case websocks.next_frame(session.context) {
    Error(violation) -> close(session, close_reason(violation))

    Ok(websocks.MoreData(context:)) -> {
      let session = Session(..session, context:)

      case end_of_input {
        True -> finish(session)
        False -> loop(session)
      }
    }

    Ok(websocks.Decoded(frame:, context:)) -> {
      let session = Session(..session, context:)

      case frame {
        websocks.Control(websocks.Ping(payload)) -> {
          let pong = websocks.encode_pong_frame(payload:, masking: option.None)
          let sent = session.transport.send(pong)

          case sent {
            Ok(Nil) -> decode_buffered_frames(session, end_of_input)
            Error(reason) ->
              cleanup_session(session, connection.StoppedAbnormal(reason))
          }
        }

        websocks.Control(websocks.Pong(_payload))
        | websocks.Continuation(_payload) ->
          decode_buffered_frames(session, end_of_input)
        websocks.Control(websocks.Close(reason)) -> close(session, reason)

        websocks.Text(payload) -> {
          let message = TextMessage(unsafe_to_string(payload))
          use session <- dispatch_message(session, message)
          decode_buffered_frames(session, end_of_input)
        }

        websocks.Binary(payload) -> {
          use session <- dispatch_message(session, BinaryMessage(payload))
          decode_buffered_frames(session, end_of_input)
        }
      }
    }
  }
}

@external(erlang, "ewe_ffi", "identity")
fn unsafe_to_string(payload: BitArray) -> String

fn dispatch_message(
  session: Session(transport_event, user_state, user_message),
  message: Message(user_message),
  next: fn(Session(transport_event, user_state, user_message)) ->
    connection.Outcome,
) -> connection.Outcome {
  let handle = session.transport.handle(session.context)

  let decision = {
    use <- rescue.run_message_handler("websocket handler")
    session.handler(handle, session.state, message)
  }

  case decision {
    connection.Stop -> finish(session)
    connection.StopAbnormal(reason) ->
      cleanup_session(session, connection.StoppedAbnormal(reason))

    connection.Continue(user_state: state, selector:) -> {
      let selector =
        option.map(selector, session.transport.selector)
        |> option.unwrap(session.selector)

      next(Session(..session, state:, selector:))
    }
  }
}

// Session shutdown ------------------------------------------------------------

fn close_reason(error: websocks.ProcessError) -> websocks.CloseReason {
  let code = case error {
    websocks.ResolveFailed(websocks.NotUtf8)
    | websocks.ResolveFailed(websocks.DecompressionFailed) ->
      websocks.InvalidPayloadData

    websocks.ResolveFailed(websocks.MessageTooLarge(..))
    | websocks.DecodeFailed(websocks.FrameTooLarge(..)) ->
      websocks.MessageTooBig

    websocks.ResolveFailed(websocks.OrphanedContinuation)
    | websocks.ResolveFailed(websocks.FragmentationInterrupted)
    | websocks.ResolveFailed(websocks.ConcurrentFragmentation)
    | websocks.DecodeFailed(websocks.InvalidFrame)
    | websocks.DecodeFailed(websocks.NotEnoughData(_data)) ->
      websocks.ProtocolError
  }

  websocks.CloseReason(code, "")
}

fn close(
  session: Session(transport_event, user_state, user_message),
  reason: websocks.CloseReason,
) -> connection.Outcome {
  case session.transport.finish(close_frame(reason)) {
    Ok(Nil) -> cleanup_session(session, connection.Stopped)
    Error(reason) ->
      cleanup_session(session, connection.StoppedAbnormal(reason))
  }
}

fn finish(
  session: Session(transport_event, user_state, user_message),
) -> connection.Outcome {
  let _sent = session.transport.finish(<<>>)
  cleanup_session(session, connection.Stopped)
}

fn cleanup_session(
  session: Session(transport_event, user_state, user_message),
  outcome: connection.Outcome,
) -> connection.Outcome {
  {
    use <- rescue.run_and_log("websocket close handler")
    session.on_close(session.state)
  }

  websocks.close_context(session.context)

  outcome
}

// Outgoing frames -------------------------------------------------------------

pub fn text_frame(context: websocks.Context, text: String) -> BitArray {
  websocks.encode_text_frame(
    payload: bit_array.from_string(text),
    context:,
    masking: option.None,
  )
}

pub fn binary_frame(context: websocks.Context, data: BitArray) -> BitArray {
  websocks.encode_binary_frame(payload: data, context:, masking: option.None)
}

pub fn close_frame(reason: websocks.CloseReason) -> BitArray {
  websocks.encode_close_frame(reason:, masking: option.None)
}
