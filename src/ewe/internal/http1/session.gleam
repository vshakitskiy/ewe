import ewe/internal/connection
import ewe/internal/http1/connection as http1
import gleam/erlang/process
import gleam/result
import tup/socket

// Session messages ------------------------------------------------------------

pub opaque type Message(user_message) {
  FromUser(user_message)
  FromSocket(socket.Message)
  Exited(connection.Exit)
}

pub fn selector(
  transport: socket.Transport,
  messages: process.Selector(user_message),
) -> process.Selector(Message(user_message)) {
  let incoming = socket.selector(transport) |> process.map_selector(FromSocket)

  process.map_selector(messages, FromUser)
  |> process.merge_selector(incoming)
  |> connection.select_exits(Exited)
}

pub type Event(user_message) {
  User(user_message)
  Data(BitArray)
  Closed
  Shutdown
  Failed(String)
}

pub fn receive(
  transport: socket.Transport,
  socket: socket.Socket,
  selector: process.Selector(Message(user_message)),
) -> Event(user_message) {
  case process.selector_receive_forever(selector) {
    FromUser(message) -> User(message)
    FromSocket(socket.Incoming(data)) -> Data(data)
    FromSocket(socket.Disconnected) -> Closed
    FromSocket(socket.Failed(reason)) -> Failed(socket.describe_error(reason))

    FromSocket(socket.Exhausted) ->
      case activate(transport, socket) {
        Ok(Nil) -> receive(transport, socket, selector)
        Error(reason) -> Failed(socket.describe_error(reason))
      }

    Exited(connection.LinkedProcessExitedNormally) ->
      receive(transport, socket, selector)
    Exited(connection.ParentExited) -> Shutdown
    Exited(connection.LinkedProcessFailed(reason)) -> Failed(reason)
  }
}

// Socket mode -----------------------------------------------------------------

const active_count = 100

pub fn activate(
  transport: socket.Transport,
  socket: socket.Socket,
) -> Result(Nil, socket.SocketError) {
  socket.set_options(transport, socket, [
    socket.Active(socket.Packets(active_count)),
  ])
  |> result.replace_error(socket.Closed)
}

pub fn restore_passive(
  transport: socket.Transport,
  socket: socket.Socket,
) -> http1.KeepAlive {
  case socket.set_options(transport, socket, [socket.Active(socket.Passive)]) {
    Error(_reason) -> http1.CloseAfterResponse
    Ok(Nil) -> check_pending_input(socket.selector(transport))
  }
}

fn check_pending_input(
  selector: process.Selector(socket.Message),
) -> http1.KeepAlive {
  case process.selector_receive(selector, 0) {
    Error(Nil) -> http1.KeepAlive
    Ok(socket.Exhausted) -> check_pending_input(selector)
    Ok(socket.Incoming(_data))
    | Ok(socket.Disconnected)
    | Ok(socket.Failed(_reason)) -> http1.CloseAfterResponse
  }
}
