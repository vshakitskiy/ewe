import ewe/internal/connection
import ewe/internal/field
import ewe/internal/http2/connection as http2
import ewe/internal/http2/encoder
import ewe/internal/rescue
import gleam/erlang/process
import gleam/erlang/reference
import gleam/http
import gleam/http/request
import gleam/http/response
import gleam/option.{None, Some}
import gleam/result
import logging
import websocks

// Request handling ------------------------------------------------------------

pub fn start(
  connection_messages: process.Subject(connection.ConnectionMessage),
  commands: process.Subject(http2.StreamCommand),
  stream_id: Int,
  request: request.Request(connection.Connection),
  handler: connection.Handler,
  websocket_limits: websocks.Limits,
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
        websocket_limits,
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
  websocket_limits: websocks.Limits,
) -> Nil {
  let plan = encoder.response_plan(response.status, method == http.Head)

  case response.body, plan {
    connection.Websocket(connection.WebsocketSession(compression:, handler:)),
      encoder.SendBody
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
        context: websocks.create_context(compression, websocks.Server)
          |> websocks.with_limits(websocket_limits),
        body_events: process.new_subject(),
        lifecycle_signals:,
      )
      |> connection.Http2Websocket
      |> handler
      |> apply_session_outcome
    }

    connection.Streaming(connection.StreamHandler(handler:)), encoder.SendBody
    -> {
      use writer <- with_stream_writer(commands, stream_id, response, None)
      handler(connection.Http2Writer(writer))
    }

    connection.Sse(connection.SseHandler(handler:)), encoder.SendBody -> {
      let lifecycle_signals = process.new_subject()
      let response =
        response.Response(
          ..response,
          headers: encoder.event_stream_headers(response.headers),
        )

      use writer <- with_stream_writer(
        commands,
        stream_id,
        response,
        Some(lifecycle_signals),
      )

      handler(connection.Http2Sse(http2.SseStream(writer:, lifecycle_signals:)))
      |> apply_session_outcome
    }

    _body, _plan ->
      process.send(
        connection_messages,
        connection.Http2Respond(stream_id, response),
      )
  }
}

fn apply_session_outcome(outcome: connection.Outcome) -> Nil {
  case outcome {
    connection.Stopped -> Nil
    connection.StoppedAbnormal(reason) -> exit_worker(reason)
  }
}

@external(erlang, "ewe_ffi", "exit_self")
fn exit_worker(reason: String) -> a

// Streaming responses ---------------------------------------------------------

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

  let ack_result = http2.receive_reply(ack_ref)
  case write_result_from_ack(ack_result) {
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

pub fn send_chunk(
  writer: http2.ResponseWriter,
  chunk: BitArray,
) -> Result(http2.ResponseWriter, http2.Interrupted) {
  case chunk {
    <<>> -> Ok(writer)
    _chunk -> write(writer, chunk, http2.MoreData) |> result.replace(writer)
  }
}

pub fn finish_chunk(
  writer: http2.ResponseWriter,
  chunk: BitArray,
) -> Result(Nil, http2.Interrupted) {
  write(writer, chunk, http2.EndStream)
}

pub fn finish_with_trailers(
  writer: http2.ResponseWriter,
  fields: List(#(String, String)),
) -> Result(Nil, http2.Interrupted) {
  case field.response_trailers(fields) {
    Ok([]) -> finish_response(writer)
    Ok(trailers) -> write(writer, <<>>, http2.Trailers(trailers))
    Error(Nil) -> {
      process.send(writer.commands, http2.AbortResponse(writer.stream_id))

      Error(http2.EweStreamReset)
    }
  }
}

pub fn finish_response(
  writer: http2.ResponseWriter,
) -> Result(Nil, http2.Interrupted) {
  write(writer, <<>>, http2.EndStream)
}

// Write acknowledgements ------------------------------------------------------

// An acknowledgement lets the worker continue before the socket write finishes.
pub fn write(
  writer: http2.ResponseWriter,
  data: BitArray,
  response_end: http2.ResponseEnd,
) -> Result(Nil, http2.Interrupted) {
  queue_write(writer, data, response_end)
  write_result_from_ack(http2.receive_reply(writer.ack_ref))
}

pub fn write_within(
  writer: http2.ResponseWriter,
  data: BitArray,
  response_end: http2.ResponseEnd,
  timeout_ms: Int,
) -> Result(Nil, http2.Interrupted) {
  queue_write(writer, data, response_end)
  write_result_from_ack(http2.receive_reply_within(writer.ack_ref, timeout_ms))
}

fn queue_write(
  writer: http2.ResponseWriter,
  data: BitArray,
  response_end: http2.ResponseEnd,
) -> Nil {
  process.send(
    writer.commands,
    http2.WriteData(
      stream_id: writer.stream_id,
      data:,
      response_end:,
      ack: writer.ack,
    ),
  )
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
