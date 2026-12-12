import ewe/internal/connection
import ewe/internal/http2/connection as http2
import ewe/internal/rescue
import gleam/erlang/process
import gleam/erlang/reference
import gleam/http
import gleam/http/request
import gleam/http/response
import gleam/list
import gleam/option.{None, Some}
import gleam/result
import logging

pub fn start(
  connection_messages: process.Subject(connection.ConnectionMessage),
  commands: process.Subject(http2.StreamCommand),
  stream_id: Int,
  request: request.Request(connection.Connection),
  handler: connection.Handler,
) -> process.Pid {
  use <- process.spawn

  let handler_result = {
    use <- rescue.run
    handler.respond(request)
  }

  case handler_result {
    Ok(response) ->
      dispatch_response(
        connection_messages,
        commands,
        stream_id,
        response,
        request.method,
      )

    Error(details) -> {
      logging.log(logging.Error, "Caught a crash in the handler: " <> details)
      process.send(
        connection_messages,
        connection.Http2Respond(stream_id, handler.on_crash),
      )
    }
  }
}

fn dispatch_response(
  connection_messages: process.Subject(connection.ConnectionMessage),
  commands: process.Subject(http2.StreamCommand),
  stream_id: Int,
  response: response.Response(connection.Body),
  method: http.Method,
) -> Nil {
  case response.body, may_send_response_content(response.status, method) {
    _body, False ->
      process.send(
        connection_messages,
        connection.Http2Respond(stream_id, response),
      )

    connection.Websocket(connection.WebsocketSession(context:, handler:)), True
    -> {
      let lifecycle_signals = process.new_subject()
      use writer <- with_stream_writer(
        commands,
        stream_id,
        response,
        Some(lifecycle_signals),
      )

      http2.WebsocketStream(
        writer:,
        context:,
        body_events: process.new_subject(),
        lifecycle_signals:,
      )
      |> connection.Http2Websocket
      |> handler
      |> apply_session_outcome
    }

    connection.Streaming(connection.StreamHandler(handler:)), True -> {
      use writer <- with_stream_writer(commands, stream_id, response, None)
      handler(connection.Http2Writer(writer))
    }

    connection.Sse(connection.SseHandler(handler:)), True -> {
      let lifecycle_signals = process.new_subject()
      let response =
        response.Response(..response, headers: event_stream_headers(response))
      use writer <- with_stream_writer(
        commands,
        stream_id,
        response,
        Some(lifecycle_signals),
      )

      handler(connection.Http2Sse(http2.SseStream(writer:, lifecycle_signals:)))
      |> apply_session_outcome
    }

    connection.Bytes(_tree), True
    | connection.Text(_text), True
    | connection.Empty, True
    | connection.File(_file), True
    ->
      process.send(
        connection_messages,
        connection.Http2Respond(stream_id, response),
      )
  }
}

fn may_send_response_content(status: Int, method: http.Method) -> Bool {
  method != http.Head
  && status >= 200
  && status <= 599
  && status != 204
  && status != 205
  && status != 304
}

fn apply_session_outcome(outcome: connection.Outcome) -> Nil {
  case outcome {
    connection.Stopped -> Nil
    connection.StoppedAbnormal(reason) -> exit_worker(reason)
  }
}

fn event_stream_headers(
  response: response.Response(connection.Body),
) -> List(#(String, String)) {
  let headers =
    list.filter(response.headers, fn(header) {
      header.0 != "content-type" && header.0 != "cache-control"
    })

  [
    #("content-type", "text/event-stream"),
    #("cache-control", "no-cache"),
    ..headers
  ]
}

fn with_stream_writer(
  commands: process.Subject(http2.StreamCommand),
  stream_id: Int,
  response: response.Response(connection.Body),
  lifecycle_signals: option.Option(process.Subject(http2.StreamLifecycleSignal)),
  on_writer_ready: fn(http2.ResponseWriter) -> Nil,
) -> Nil {
  process.trap_exits(True)

  let ack_ref = reference.new()
  let ack =
    process.unsafely_create_subject(
      process.self(),
      http2.reference_to_subject_tag(ack_ref),
    )

  process.send(
    commands,
    http2.WriteHeaders(
      stream_id:,
      ack:,
      status: response.status,
      headers: response.headers,
      lifecycle_signals:,
    ),
  )

  case write_result_from_ack(http2.receive_reply(ack_ref)) {
    Ok(Nil) ->
      on_writer_ready(http2.ResponseWriter(
        commands:,
        stream_id:,
        ack:,
        ack_ref:,
      ))

    Error(_interrupted) -> Nil
  }
}

pub fn write(
  writer: http2.ResponseWriter,
  data: BitArray,
  end_stream: Bool,
) -> Result(Nil, http2.Interrupted) {
  queue_write(writer, data, end_stream)
  write_result_from_ack(http2.receive_reply(writer.ack_ref))
}

pub fn write_within(
  writer: http2.ResponseWriter,
  data: BitArray,
  end_stream: Bool,
  timeout_ms: Int,
) -> Result(Nil, http2.Interrupted) {
  queue_write(writer, data, end_stream)
  write_result_from_ack(http2.receive_reply_within(writer.ack_ref, timeout_ms))
}

fn write_result_from_ack(
  ack: Result(http2.WriteAck, http2.Interrupted),
) -> Result(Nil, http2.Interrupted) {
  case ack {
    Ok(http2.Accepted) -> Ok(Nil)
    Ok(http2.WriteClosed) -> Error(http2.StreamEnded)
    Error(interrupted) -> Error(interrupted)
  }
}

fn queue_write(
  writer: http2.ResponseWriter,
  data: BitArray,
  end_stream: Bool,
) -> Nil {
  process.send(
    writer.commands,
    http2.WriteData(
      stream_id: writer.stream_id,
      data:,
      end_stream:,
      ack: writer.ack,
    ),
  )
}

pub fn send_chunk(
  writer: http2.ResponseWriter,
  chunk: BitArray,
) -> Result(http2.ResponseWriter, http2.Interrupted) {
  case chunk {
    <<>> -> Ok(writer)
    _chunk -> write(writer, chunk, False) |> result.replace(writer)
  }
}

pub fn finish_chunk(
  writer: http2.ResponseWriter,
  chunk: BitArray,
) -> Result(Nil, http2.Interrupted) {
  write(writer, chunk, True)
}

pub fn finish_response(
  writer: http2.ResponseWriter,
) -> Result(Nil, http2.Interrupted) {
  write(writer, <<>>, True)
}

@external(erlang, "ewe_ffi", "exit_self")
fn exit_worker(reason: String) -> a
