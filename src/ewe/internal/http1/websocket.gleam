import ewe/internal/connection
import ewe/internal/http1/connection as http1_connection
import ewe/internal/http1/session
import ewe/internal/websocket
import gleam/bit_array
import gleam/bytes_tree
import gleam/erlang/process
import gleam/http
import gleam/option
import gleam/result
import tup/socket
import websocks

// Opening handshake -----------------------------------------------------------

pub type HandshakeError {
  MethodNotGet
  MissingUpgradeIntent
  WrongUpgradeProtocol
  UnsupportedVersion
  InvalidKey
}

pub fn handshake_error_to_string(error: HandshakeError) -> String {
  case error {
    MethodNotGet -> "the handshake must be a GET"
    MissingUpgradeIntent -> "the connection header does not request an upgrade"
    WrongUpgradeProtocol -> "the upgrade header does not name websocket"
    UnsupportedVersion -> "only sec-websocket-version 13 is supported"
    InvalidKey -> "expected one base64-encoded 16-byte sec-websocket-key"
  }
}

pub type Handshake {
  Handshake(
    accept_value: String,
    compression: option.Option(websocks.CompressionExtensions),
  )
}

pub fn handshake(
  method: http.Method,
  conn: http1_connection.RequestBodyReader,
) -> Result(Handshake, HandshakeError) {
  use Nil <- result.try(case method {
    http.Get -> Ok(Nil)
    _method -> Error(MethodNotGet)
  })

  case conn.upgrade {
    option.None -> Error(MissingUpgradeIntent)
    option.Some(http1_connection.OtherUpgrade(..)) ->
      Error(WrongUpgradeProtocol)

    option.Some(http1_connection.WebsocketUpgrade(key:, version:, extensions:)) -> {
      use Nil <- result.try(case version {
        option.Some("13") -> Ok(Nil)
        option.Some(_other) | option.None -> Error(UnsupportedVersion)
      })

      use key <- result.try(option.to_result(key, InvalidKey))
      use Nil <- result.map(validate_key(key))

      Handshake(
        accept_value: websocks.compute_accept(key),
        compression: websocket.compression(extensions),
      )
    }
  }
}

fn validate_key(key: String) -> Result(Nil, HandshakeError) {
  case <<key:utf8>> {
    <<_encoded:bytes-size(22), "==">> ->
      case bit_array.base64_decode(key) {
        Ok(<<_nonce:bytes-size(16)>> as nonce) ->
          case bit_array.base64_encode(nonce, True) == key {
            True -> Ok(Nil)
            False -> Error(InvalidKey)
          }
        _invalid -> Error(InvalidKey)
      }
    _invalid -> Error(InvalidKey)
  }
}

// Session transport -----------------------------------------------------------

pub fn run(
  conn: http1_connection.WebsocketConnection,
  on_init: fn(connection.WebsocketConnection, process.Selector(user_message)) ->
    #(user_state, process.Selector(user_message)),
  handler: fn(
    connection.WebsocketConnection,
    user_state,
    websocket.Message(user_message),
  ) -> connection.Next(user_state, user_message),
  on_close: fn(user_state) -> Nil,
) -> connection.Outcome {
  case session.activate(conn.transport, conn.socket) {
    Ok(Nil) ->
      websocket.run(
        socket_transport(conn),
        conn.context,
        on_init,
        handler,
        on_close,
      )

    Error(reason) -> {
      websocks.close_context(conn.context)

      connection.StoppedAbnormal(socket.describe_error(reason))
    }
  }
}

fn socket_transport(
  conn: http1_connection.WebsocketConnection,
) -> websocket.SessionTransport(session.Message(user_message), user_message) {
  let send = send_session_frame(conn, _)

  websocket.SessionTransport(
    handle: fn(context) {
      connection.Http1Websocket(
        http1_connection.WebsocketConnection(..conn, context:),
      )
    },
    selector: session.selector(conn.transport, _),
    receive: receive_socket_event(conn, _),
    send:,
    finish: send,
  )
}

fn send_session_frame(
  conn: http1_connection.WebsocketConnection,
  frame: BitArray,
) -> Result(Nil, String) {
  write(conn, frame) |> result.map_error(socket.describe_error)
}

fn receive_socket_event(
  conn: http1_connection.WebsocketConnection,
  selector: process.Selector(session.Message(user_message)),
) -> websocket.Event(user_message) {
  case session.receive(conn.transport, conn.socket, selector) {
    session.Data(data) -> websocket.Data(data, end_of_input: False)
    session.User(message) -> websocket.User(message)
    session.Shutdown -> websocket.Shutdown
    session.Closed -> websocket.Gone
    session.Failed(reason) -> websocket.Failed(reason)
  }
}

// Sending frames --------------------------------------------------------------

pub fn send_text_frame(
  conn: http1_connection.WebsocketConnection,
  text: String,
) -> Result(Nil, socket.SocketError) {
  write(conn, websocket.text_frame(conn.context, text))
}

pub fn send_binary_frame(
  conn: http1_connection.WebsocketConnection,
  data: BitArray,
) -> Result(Nil, socket.SocketError) {
  write(conn, websocket.binary_frame(conn.context, data))
}

pub fn send_close_frame(
  conn: http1_connection.WebsocketConnection,
  reason: websocks.CloseReason,
) -> Result(Nil, socket.SocketError) {
  write(conn, websocket.close_frame(reason))
}

fn write(
  conn: http1_connection.WebsocketConnection,
  frame: BitArray,
) -> Result(Nil, socket.SocketError) {
  bytes_tree.from_bit_array(frame)
  |> socket.send(conn.transport, conn.socket, _)
}
