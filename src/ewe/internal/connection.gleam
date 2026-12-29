import ewe/internal/http1/connection as http1
import ewe/internal/http2/connection as http2
import gleam/bytes_tree
import gleam/dynamic
import gleam/erlang/process
import gleam/http/request
import gleam/http/response
import gleam/option
import gleam/string
import websocks

// Request handling ------------------------------------------------------------

pub type Connection {
  Http1(http1.RequestBodyReader)
  Http2(http2.RequestStream)
}

pub type Handler {
  Handler(
    respond: fn(request.Request(Connection)) -> response.Response(Body),
    on_crash: response.Response(Body),
  )
}

// Response bodies -------------------------------------------------------------

pub type Body {
  Bytes(bytes_tree.BytesTree)
  Text(String)
  Empty
  File(File)
  Streaming(Streaming)
  Sse(Sse)
  Websocket(Websocket)
}

pub type File {
  OpenFile(descriptor: FileDescriptor, offset: Int, length: Int)
  PendingFile(path: String, offset: Int, length: Int)
}

pub type FileDescriptor

pub type Streaming {
  StreamHandler(handler: fn(ResponseWriter) -> Nil)
}

pub type ResponseWriter {
  Http1Writer(http1.ResponseWriter)
  Http2Writer(http2.ResponseWriter)
}

// Streaming sessions ----------------------------------------------------------

pub type Sse {
  SseHandler(handler: fn(SseConnection) -> Outcome)
}

pub type SseConnection {
  Http1Sse(http1.SseConnection)
  Http2Sse(http2.SseStream)
}

pub type Websocket {
  WebsocketSession(
    compression: option.Option(websocks.CompressionExtensions),
    handler: fn(WebsocketConnection) -> Outcome,
  )
}

pub type WebsocketConnection {
  Http1Websocket(http1.WebsocketConnection)
  Http2Websocket(http2.WebsocketStream)
}

pub type Outcome {
  Stopped
  StoppedAbnormal(reason: String)
}

pub type Next(user_state, user_message) {
  Continue(
    user_state: user_state,
    selector: option.Option(process.Selector(user_message)),
  )
  Stop
  StopAbnormal(reason: String)
}

// Connection messages and exits -----------------------------------------------

pub type ConnectionMessage {
  IdleTimeout(deadline_ms: Int)
  Http2HandshakeTimeout
  Http2IdleTimeout
  Http2SupervisorCall(dynamic.Dynamic)
  Http2Command(http2.StreamCommand)
  Http2Respond(stream_id: Int, response: response.Response(Body))
  Http2Exit(process.ExitMessage)
  Http2DrainTimeout
  Http2ResumeOutput
  Http2KillWorker(pid: process.Pid, stream_id: Int)
}

pub type Exit {
  ParentExited
  LinkedProcessExitedNormally
  LinkedProcessFailed(reason: String)
}

pub fn select_exits(
  selector: process.Selector(a),
  map: fn(Exit) -> a,
) -> process.Selector(a) {
  let parent = parent_pid()

  use exit <- process.select_trapped_exits(selector)
  let event = case parent == Ok(exit.pid), exit.reason {
    True, _reason -> ParentExited
    False, process.Normal -> LinkedProcessExitedNormally
    False, process.Killed -> LinkedProcessFailed("a linked process was killed")
    False, process.Abnormal(reason) ->
      LinkedProcessFailed("a linked process exited: " <> string.inspect(reason))
  }

  map(event)
}

@external(erlang, "ewe_ffi", "parent_pid")
pub fn parent_pid() -> Result(process.Pid, Nil)

// Buffering and timekeeping ---------------------------------------------------

pub fn append_buffer(buffer: BitArray, data: BitArray) -> BitArray {
  case buffer {
    <<>> -> data
    _buffer -> <<buffer:bits, data:bits>>
  }
}

@external(erlang, "ewe_ffi", "monotonic_ms")
pub fn monotonic_ms() -> Int
