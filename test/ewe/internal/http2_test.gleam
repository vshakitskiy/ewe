import alpacki
import ewe
import ewe/internal/body
import ewe/internal/connection
import ewe/internal/http2/client
import ewe/internal/http2/connection as stream
import ewe/internal/http2/frame
import ewe/internal/http2/worker
import gleam/bit_array
import gleam/bytes_tree
import gleam/dynamic
import gleam/erlang/process
import gleam/http
import gleam/http/request
import gleam/http/response
import gleam/int
import gleam/list
import gleam/option.{None, Some}
import gleam/otp/actor
import gleam/result
import gleam/string

// Handshake and settings ------------------------------------------------------

pub fn frame_before_client_settings_is_protocol_error_test() -> Nil {
  client.serve(app)
  |> client.connect
  |> client.get(1, "/hello")
  |> expect_goaway(frame.ProtocolError)
}

const empty_priority = frame.Unknown(stream_id: 1, frame_type: 0x2)

pub fn malformed_priority_before_client_settings_is_protocol_error_test() -> Nil {
  client.serve(app)
  |> client.connect
  |> client.send(empty_priority)
  |> expect_goaway(frame.ProtocolError)
}

pub fn malformed_priority_resets_only_the_affected_stream_test() -> Nil {
  let #(received, client) =
    connect_test_client()
    |> client.get(1, "/hang")
    |> client.send(empty_priority)
    |> expect_reset(1, frame.FrameSizeError)
    |> client.get(3, "/hello")
    |> client.response(3)

  let assert client.Response(status: 200, body: <<"hello">>, ..) = received
  client.close(client)
}

pub fn missing_client_settings_times_out_as_protocol_error_test() -> Nil {
  client.serve_with(
    app,
    ewe.Http2Options(..ewe.default_http2_options(), handshake_timeout: 50),
  )
  |> client.connect
  |> expect_goaway(frame.ProtocolError)
}

pub fn unacknowledged_settings_time_out_test() -> Nil {
  let client =
    client.serve_with(
      app,
      ewe.Http2Options(..ewe.default_http2_options(), handshake_timeout: 50),
    )
    |> client.connect
    |> client.send(frame.Settings(ack: False, settings: []))

  expect_goaway(client, frame.SettingsTimeout)
}

pub fn header_table_size_from_client_is_honoured_test() -> Nil {
  let client =
    client.serve(app)
    |> client.handshake([frame.HeaderTableSize(0)])
    |> client.get(1, "/hello")

  let #(received, _client) = client.receive(client)

  let assert frame.Headers(fragment: <<0x20, _rest:bits>>, ..) = received
  Nil
}

// Request body reads ----------------------------------------------------------

pub fn request_body_round_trips_test() -> Nil {
  let chunk = filler(16_000)

  let client =
    client.serve(fn(request) {
      let assert Ok(request) = ewe.read_body(request, 10_000_000)

      response.new(200)
      |> response.set_body(ewe.Bytes(bytes_tree.from_bit_array(request.body)))
    })
    |> client.handshake([])
    |> client.headers(1, client.request_fields("POST", "/"), False)

  let client =
    int.range(from: 0, to: 11, with: client, run: fn(client, _index) {
      client.data(client, 1, chunk, False)
    })
    |> client.data(1, chunk, True)

  let #(received, _client) = client.response(client, 1)
  let assert client.Response(status: 200, body: echoed, ..) = received

  assert echoed == filler(192_000)
}

pub fn buffered_final_data_spans_partial_reads_test() -> Nil {
  let started = process.new_subject()

  let client =
    client.serve(fn(req) {
      let release = process.new_subject()
      process.send(started, release)
      let assert Ok(Nil) = process.receive(release, 2000)
      let assert Ok(ewe.Chunk(<<"abcd">>, req)) = ewe.read_body_chunk(req, 4, 6)
      let assert Ok(ewe.Chunk(<<"ef">>, req)) = ewe.read_body_chunk(req, 4, 6)
      let assert Ok(ewe.Done(_done)) = ewe.read_body_chunk(req, 4, 6)
      text(200, "ok")
    })
    |> client.handshake([])
    |> client.headers(1, client.request_fields("POST", "/"), False)
    |> client.data(1, <<"ab">>, False)
    |> client.data(1, <<"cdef">>, True)
    |> await_processed_frames

  let assert Ok(release) = process.receive(started, 1000)
  process.send(release, Nil)
  let #(received, _client) = client.response(client, 1)
  let assert client.Response(status: 200, ..) = received
  Nil
}

pub fn waiting_reader_and_buffered_trailers_on_concurrent_streams_test() -> Nil {
  let ready = process.new_subject()
  let blocked = process.new_subject()

  let client =
    client.serve(fn(req: request.Request(ewe.Connection)) {
      case req.path {
        "/waiting" -> {
          let assert connection.Http2(input) = req.body
          let events = process.new_subject()
          process.send(
            input.commands,
            stream.ReadBody(input.stream_id, stream.WebsocketReader(events)),
          )
          let assert Ok(owner) = connection.parent_pid()
          let _state = system_state(owner, 1000)
          process.send(ready, Nil)
          let assert Ok(stream.DoneEvent([])) = process.receive(events, 2000)
          text(200, "done")
        }
        _path -> {
          let release = process.new_subject()
          process.send(blocked, release)
          let assert Ok(Nil) = process.receive(release, 2000)
          let assert Ok(req) = ewe.read_body(req, 6)
          assert req.body == <<"abcdef">>
          let assert Ok(trailer) = request.get_header(req, "x-trailer")
          text(200, trailer)
        }
      }
    })
    |> client.handshake([])
    |> client.headers(1, client.request_fields("POST", "/buffered"), False)
    |> client.data(1, <<"abc">>, False)
    |> client.headers(3, client.request_fields("POST", "/waiting"), False)

  let assert Ok(Nil) = process.receive(ready, 1000)
  let #(received, client) =
    client.data(client, 1, <<"def">>, False)
    |> client.headers(1, [#("x-trailer", "present")], True)
    |> client.data(3, <<>>, True)
    |> client.response(3)
  let assert client.Response(status: 200, body: <<"done">>, ..) = received

  let assert Ok(release) = process.receive(blocked, 1000)
  process.send(release, Nil)
  let #(received, _client) = client.response(client, 1)
  let assert client.Response(status: 200, body: <<"present">>, ..) = received
  Nil
}

pub fn trailers_reach_the_handler_test() -> Nil {
  let #(received, _client) =
    client.serve(fn(request) {
      let assert Ok(request) = ewe.read_body(request, 10_000_000)
      let assert Ok(trailer) = request.get_header(request, "x-trailer")
      text(200, trailer)
    })
    |> client.handshake([])
    |> client.headers(1, client.request_fields("POST", "/"), False)
    |> client.data(1, <<"body">>, False)
    |> client.headers(1, [#("x-trailer", "present")], True)
    |> client.response(1)

  let assert client.Response(status: 200, body: <<"present">>, ..) = received
  Nil
}

pub fn final_data_shorter_than_content_length_resets_the_stream_test() -> Nil {
  let fields =
    list.append(client.request_fields("POST", "/hang"), [
      #("content-length", "5"),
    ])
  connect_test_client()
  |> client.headers(1, fields, False)
  |> client.data(1, <<"ab">>, False)
  |> client.data(1, <<"cd">>, True)
  |> expect_reset(1, frame.ProtocolError)
  Nil
}

pub fn end_stream_with_nonzero_content_length_is_reset_test() -> Nil {
  connect_test_client()
  |> client.headers(
    1,
    list.append(client.request_fields("POST", "/hello"), [
      #("content-length", "3"),
    ]),
    True,
  )
  |> expect_reset(1, frame.ProtocolError)
  Nil
}

pub fn reading_the_body_again_after_the_stream_ended_returns_at_once_test() -> Nil {
  let parent = process.new_subject()
  let _client =
    client.serve(fn(req: request.Request(ewe.Connection)) {
      let assert Ok(_read) = ewe.read_body(req, 100)
      use writer <- ewe.stream_response(response.new(200))
      let assert Ok(Nil) = ewe.finish_response(writer)
      process.send(
        parent,
        ewe.read_body(req, 100) |> result.map(fn(req) { req.body }),
      )
      Ok(Nil)
    })
    |> client.handshake([])
    |> client.headers(1, client.request_fields("POST", "/"), False)
    |> client.data(1, <<"body">>, True)
  assert process.receive(parent, 1000) == Ok(Ok(<<>>))
}

// Pending reads ---------------------------------------------------------------

pub fn final_data_satisfies_a_pending_read_test() -> Nil {
  let result =
    with_pending_read(fn(client) {
      client.data(client, 1, <<"final">>, True)
      Nil
    })
  assert result == Ok(<<"final">>)
}

pub fn reset_interrupts_a_pending_read_test() -> Nil {
  let result =
    with_pending_read(fn(client) {
      client.send(client, frame.RstStream(1, frame.Cancel))
      Nil
    })
  assert result == Error(ewe.InvalidBody)
}

pub fn disconnect_interrupts_a_pending_read_test() -> Nil {
  assert with_pending_read(client.close) == Error(ewe.InvalidBody)
}

fn with_pending_read(
  action: fn(client.Client) -> Nil,
) -> Result(BitArray, ewe.BodyError) {
  let commands = process.new_subject()
  let started = process.new_subject()
  let finished = process.new_subject()

  let client =
    client.serve(fn(req: request.Request(ewe.Connection)) {
      process.trap_exits(True)
      let assert connection.Http2(input) = req.body
      process.send(started, input.commands)
      let input = stream.RequestStream(..input, commands:)
      let req = request.set_body(req, connection.Http2(input))
      let result = ewe.read_body(req, 100) |> result.map(fn(read) { read.body })
      process.send(finished, result)
      text(200, "")
    })
    |> client.handshake([])
    |> client.headers(1, client.request_fields("POST", "/"), False)
  let assert Ok(destination) = process.receive(started, 1000)
  let assert Ok(stream.ReadBody(..) as read) = process.receive(commands, 1000)
  process.send(destination, read)
  let assert Ok(owner) = process.subject_owner(destination)
  let _state = system_state(owner, 1000)
  action(client)
  let assert Ok(result) = process.receive(finished, 1000)
  result
}

// Body read timeouts ----------------------------------------------------------

pub fn timed_out_read_rejects_late_body_and_trailers_test() -> Nil {
  let timed_out = process.new_subject()

  let handler = fn(req) {
    let assert Error(ewe.InvalidBody) = ewe.read_body_chunk(req, 4, 32_768)
    let release = process.new_subject()
    process.send(timed_out, release)
    let assert Ok(Nil) = process.receive(release, 2000)
    assert message_queue_length() == 0
    let assert Error(ewe.InvalidBody) = ewe.read_body(req, 32_768)
    let assert Error(ewe.InvalidBody) = ewe.read_body_chunk(req, 4, 32_768)
    text(408, "timeout")
  }

  let options =
    ewe.Http2Options(
      ..ewe.default_http2_options(),
      body_read_timeout: 20,
      initial_window_size: 16_384,
      recv_window_low_water_mark: 8192,
      recv_window_high_water_mark: 16_384,
    )

  let client =
    client.serve_with(handler, options)
    |> client.handshake([])
    |> client.headers(1, client.request_fields("POST", "/"), False)

  let assert Ok(release) = process.receive(timed_out, 1000)
  let client =
    client.data(client, 1, filler(16_384), False)
    |> client.headers(1, [#("x-late", "yes")], True)
    |> await_processed_frames
  process.send(release, Nil)
  let #(received, _client) = client.response(client, 1)
  let assert client.Response(status: 408, body: <<"timeout">>, ..) = received
  Nil
}

pub fn whole_body_timeout_after_a_prefix_is_terminal_test() -> Nil {
  let started = process.new_subject()
  let timed_out = process.new_subject()

  let handler = fn(req) {
    let start = process.new_subject()
    process.send(started, start)
    let assert Ok(Nil) = process.receive(start, 2000)
    let assert Error(ewe.InvalidBody) = ewe.read_body(req, 100)
    let release = process.new_subject()
    process.send(timed_out, release)
    let assert Ok(Nil) = process.receive(release, 2000)
    assert message_queue_length() == 0
    let assert Error(ewe.InvalidBody) = ewe.read_body(req, 100)
    text(408, "")
  }

  let options =
    ewe.Http2Options(..ewe.default_http2_options(), body_read_timeout: 20)
  let client =
    client.serve_with(handler, options)
    |> client.handshake([])
    |> client.headers(1, client.request_fields("POST", "/"), False)
    |> client.data(1, <<"prefix">>, False)
    |> await_processed_frames
  let assert Ok(start) = process.receive(started, 1000)
  process.send(start, Nil)
  let assert Ok(release) = process.receive(timed_out, 1000)
  let client =
    client.data(client, 1, <<"suffix">>, True)
    |> await_processed_frames
  process.send(release, Nil)
  let #(received, _client) = client.response(client, 1)
  let assert client.Response(status: 408, ..) = received
  Nil
}

pub fn timed_out_handler_can_respond_before_end_stream_test() -> Nil {
  let handler = fn(req: request.Request(ewe.Connection)) {
    case req.path {
      "/slow" -> {
        let assert Error(ewe.InvalidBody) = ewe.read_body(req, 100)
        text(408, "timeout")
      }
      _path -> app(req)
    }
  }

  let options =
    ewe.Http2Options(..ewe.default_http2_options(), body_read_timeout: 20)
  let #(received, client) =
    client.serve_with(handler, options)
    |> client.handshake([])
    |> client.headers(1, client.request_fields("POST", "/slow"), False)
    |> client.response(1)
  let assert client.Response(status: 408, body: <<"timeout">>, ..) = received
  let #(received, _client) =
    expect_reset(client, 1, frame.NoError)
    |> client.get(3, "/hello")
    |> client.response(3)
  let assert client.Response(status: 200, body: <<"hello">>, ..) = received
  Nil
}

pub fn delayed_body_command_and_reply_expire_with_the_worker_read_test() -> Nil {
  let commands = process.new_subject()
  let finished = process.new_subject()

  let client =
    client.serve(fn(req: request.Request(ewe.Connection)) {
      let assert connection.Http2(input) = req.body
      let delayed =
        stream.RequestStream(..input, commands:, body_read_timeout_ms: 20)
      let assert Error(body.InvalidBody) = stream.read_body(delayed, 100)
      let release = process.new_subject()
      process.send(finished, #(input.commands, release))
      let assert Ok(Nil) = process.receive(release, 2000)
      assert message_queue_length() == 0
      let assert Error(ewe.InvalidBody) = ewe.read_body(req, 100)
      text(408, "")
    })
    |> client.handshake([])
    |> client.headers(1, client.request_fields("POST", "/"), False)
    |> client.data(1, <<"buffered">>, True)
    |> await_processed_frames
  let assert Ok(stream.ReadBody(1, reader) as read) =
    process.receive(commands, 1000)
  let assert Ok(stream.BodyReadTimedOut(1)) = process.receive(commands, 1000)
  let assert Ok(#(destination, release)) = process.receive(finished, 1000)
  stream.send_body_event(reader, stream.ChunkEvent(filler(16_384)))
  process.send(destination, read)
  let assert Ok(owner) = process.subject_owner(destination)
  let _state = system_state(owner, 1000)
  process.send(release, Nil)
  let #(received, _client) = client.response(client, 1)
  let assert client.Response(status: 408, ..) = received
  Nil
}

@external(erlang, "ewe_ffi", "message_queue_length")
fn message_queue_length() -> Int

// Expectations ----------------------------------------------------------------

pub fn continue_precedes_body_and_final_response_test() -> Nil {
  let client =
    client.serve(fn(req) {
      let assert Ok(read) = ewe.read_body(req, 100)
      assert read.body == <<"ab">>
      text(200, "done")
    })
    |> client.handshake([])
    |> client.headers(1, expect_fields("other, 100-Continue"), False)

  let #(received, client) = client.receive(client)
  let assert frame.Headers(
    stream_id: 1,
    end_stream: False,
    end_headers: True,
    fragment:,
    ..,
  ) = received
  let #(fields, client) = client.decode_block(client, [fragment], True)
  assert fields == [#(":status", "100")]
  let client = client.data(client, 1, <<"a">>, False)
  assert client.is_quiet(client)
  let #(final, _client) =
    client.data(client, 1, <<"b">>, True) |> client.response(1)
  let assert client.Response(status: 200, body: <<"done">>, ..) = final
  Nil
}

pub fn buffered_content_needs_no_continue_test() -> Nil {
  let release = process.new_subject()

  let client =
    client.serve(fn(req) {
      let ready = process.new_subject()
      process.send(release, ready)
      let assert Ok(Nil) = process.receive(ready, 2000)
      let assert Ok(read) = ewe.read_body(req, 100)
      assert read.body == <<"ab">>
      text(200, "done")
    })
    |> client.handshake([])
    |> client.headers(1, expect_fields("100-continue"), False)
    |> client.data(1, <<"a">>, False)
    |> await_processed_frames
  let assert Ok(ready) = process.receive(release, 1000)
  process.send(ready, Nil)
  assert client.is_quiet(client)
  let #(final, _client) =
    client.data(client, 1, <<"b">>, True) |> client.response(1)
  let assert client.Response(status: 200, ..) = final
  Nil
}

pub fn quoted_expectation_needs_no_continue_test() -> Nil {
  let client =
    client.serve(fn(req) {
      let assert Ok(_read) = ewe.read_body(req, 100)
      text(200, "done")
    })
    |> client.handshake([])
    |> client.headers(1, expect_fields("other=\"a,100-continue,foo\""), False)
  assert client.is_quiet(client)
  let #(final, _client) =
    client.data(client, 1, <<"a">>, True) |> client.response(1)
  let assert client.Response(status: 200, ..) = final
  Nil
}

fn expect_fields(value: String) -> List(#(String, String)) {
  list.append(client.request_fields("POST", "/"), [#("expect", value)])
}

// Receive windows -------------------------------------------------------------

pub fn initial_window_increase_does_not_duplicate_stream_credit_test() -> Nil {
  let started = process.new_subject()

  let client =
    client.serve(fn(req) {
      let release = process.new_subject()
      process.send(started, release)
      let assert Ok(Nil) = process.receive(release, 2000)
      let assert Ok(read) = ewe.read_body(req, 2)
      assert read.body == <<"ab">>
      text(200, "ok")
    })
    |> before_settings_ack
    |> client.headers(1, client.request_fields("POST", "/"), False)
    |> client.data(1, <<"a">>, False)
    |> await_processed_frames
    |> client.send(frame.Settings(ack: True, settings: []))
    |> await_processed_frames
  let assert Ok(release) = process.receive(started, 1000)
  process.send(release, Nil)
  let #(received, _client) =
    client.data(client, 1, <<"b">>, True) |> client.response(1)
  let assert client.Response(status: 200, ..) = received
  Nil
}

pub fn initial_window_decrease_refills_a_waiting_reader_test() -> Nil {
  let handler = fn(req) {
    let assert Ok(read) = ewe.read_body(req, 1)
    assert read.body == <<"x">>
    text(200, "ok")
  }

  let options =
    ewe.Http2Options(
      ..ewe.default_http2_options(),
      initial_window_size: 0,
      recv_window_low_water_mark: 8192,
      recv_window_high_water_mark: 16_384,
    )
  let #(head, client) =
    client.serve_with(handler, options)
    |> before_settings_ack
    |> client.headers(1, expect_fields("100-continue"), False)
    |> client.receive_any
  let assert frame.Headers(fragment:, end_headers: True, ..) = head
  let #(fields, client) = client.decode_block(client, [fragment], True)
  assert fields == [#(":status", "100")]
  let #(update, client) =
    client.send(client, frame.Settings(ack: True, settings: []))
    |> client.receive_any
  assert update == frame.WindowUpdate(1, 16_384)
  let #(received, _client) =
    client.data(client, 1, <<"x">>, True) |> client.response(1)
  let assert client.Response(status: 200, ..) = received
  Nil
}

pub fn settings_ack_preserves_buffered_bytes_when_refilling_test() -> Nil {
  let started = process.new_subject()

  let handler = fn(req) {
    let release = process.new_subject()
    process.send(started, release)
    let assert Ok(Nil) = process.receive(release, 2000)
    let assert Ok(read) = ewe.read_body(req, 12_288)
    assert read.body == filler(12_288)
    text(200, "ok")
  }

  let options =
    ewe.Http2Options(
      ..ewe.default_http2_options(),
      initial_window_size: 8192,
      recv_window_low_water_mark: 4096,
      recv_window_high_water_mark: 16_384,
    )
  let #(update, client) =
    client.serve_with(handler, options)
    |> before_settings_ack
    |> client.headers(1, client.request_fields("POST", "/"), False)
    |> client.data(1, filler(12_288), False)
    |> await_processed_frames
    |> client.send(frame.Settings(ack: True, settings: []))
    |> client.receive_any
  assert update == frame.WindowUpdate(1, 8192)
  let assert Ok(release) = process.receive(started, 1000)
  process.send(release, Nil)
  let #(received, _client) =
    client.data(client, 1, <<>>, True) |> client.response(1)
  let assert client.Response(status: 200, ..) = received
  Nil
}

pub fn stream_window_accounts_for_buffered_and_delivered_bytes_test() -> Nil {
  let started = process.new_subject()

  let handler = fn(req) {
    let release = process.new_subject()
    process.send(started, release)
    let assert Ok(Nil) = process.receive(release, 2000)
    let assert Error(ewe.BodyTooLarge) = ewe.read_body(req, 24_576)
    text(413, "")
  }

  let options =
    ewe.Http2Options(
      ..ewe.default_http2_options(),
      initial_window_size: 16_384,
      recv_window_low_water_mark: 8192,
      recv_window_high_water_mark: 24_576,
    )
  let #(update, client) =
    client.serve_with(handler, options)
    |> client.handshake([])
    |> client.headers(1, client.request_fields("POST", "/"), False)
    |> client.data(1, filler(16_384), False)
    |> client.receive_any
  assert update == frame.WindowUpdate(1, 8192)

  let client =
    client.data(client, 1, filler(8192), False)
    |> await_processed_frames
  let assert Ok(release) = process.receive(started, 1000)
  process.send(release, Nil)
  let #(update, client) = client.receive_any(client)
  assert update == frame.WindowUpdate(1, 24_576)

  let #(received, _client) =
    client.data(client, 1, <<"x">>, True)
    |> client.response(1)
  let assert client.Response(status: 413, ..) = received
  Nil
}

pub fn data_beyond_the_stream_window_is_flow_control_error_test() -> Nil {
  connect_test_client_with_options(
    ewe.Http2Options(
      ..ewe.default_http2_options(),
      initial_window_size: 16_384,
      recv_window_low_water_mark: 1,
      recv_window_high_water_mark: 16_384,
    ),
  )
  |> client.headers(1, client.request_fields("POST", "/hang"), False)
  |> client.data(1, filler(16_000), False)
  |> client.data(1, filler(1000), False)
  |> expect_reset(1, frame.FlowControlError)
  Nil
}

fn before_settings_ack(port: Int) -> client.Client {
  let #(_ack, client) =
    client.connect(port)
    |> client.send(frame.Settings(ack: False, settings: []))
    |> client.skip_until(fn(received) {
      received == frame.Settings(ack: True, settings: [])
    })
  client
}

// Response flow control -------------------------------------------------------

pub fn response_waits_for_the_stream_window_test() -> Nil {
  let client =
    client.serve(app)
    |> client.handshake([frame.InitialWindowSize(10)])
    |> client.get(1, "/big/25")

  let #(_headers, client) = client.receive(client)
  let #(first, client) = client.receive(client)
  let assert frame.Data(payload_length: 10, end_stream: False, ..) = first

  assert client.is_quiet(client)

  let #(rest, _client) =
    client.send(client, frame.WindowUpdate(1, 15))
    |> client.receive
  let assert frame.Data(payload_length: 15, end_stream: True, ..) = rest
  Nil
}

pub fn negative_stream_window_blocks_payload_until_positive_test() -> Nil {
  let client =
    client.serve(app)
    |> client.handshake([frame.InitialWindowSize(10)])
    |> request_response_headers(1, "/big/15")
    |> expect_data(1, 10, False)
    |> client.send(
      frame.Settings(ack: False, settings: [frame.InitialWindowSize(0)]),
    )
  let #(ack, client) = client.receive_any(client)
  assert ack == frame.Settings(ack: True, settings: [])
  client.send(client, frame.WindowUpdate(1, 10))
  |> await_processed_frames
  |> client.send(frame.WindowUpdate(1, 5))
  |> expect_data(1, 5, True)
  |> client.close
}

pub fn raised_initial_window_resumes_a_stalled_response_test() -> Nil {
  let client =
    client.serve(app)
    |> client.handshake([frame.InitialWindowSize(10)])
    |> client.get(1, "/big/30")

  let #(_headers, client) = client.receive(client)
  let #(_first, client) = client.receive(client)

  let #(rest, _client) =
    client.send(
      client,
      frame.Settings(ack: False, settings: [frame.InitialWindowSize(30)]),
    )
    |> client.receive
  let assert frame.Data(payload_length: 20, end_stream: True, ..) = rest
  Nil
}

pub fn response_waits_for_the_connection_window_test() -> Nil {
  let client =
    client.serve(app)
    |> client.handshake([frame.InitialWindowSize(1_000_000)])
    |> client.get(1, "/big/70000")

  let #(_headers, client) = client.receive(client)
  let client = receive_data_bytes(client, 65_535)

  assert client.is_quiet(client)

  let #(rest, _client) =
    client.send(client, frame.WindowUpdate(0, 10_000))
    |> client.receive
  let assert frame.Data(payload_length: 4465, end_stream: True, ..) = rest
  Nil
}

pub fn reset_while_connection_blocked_preserves_other_ready_streams_test() -> Nil {
  client.serve(app)
  |> client.handshake([frame.InitialWindowSize(200_000)])
  |> request_response_headers(1, "/big/70000")
  |> receive_data_bytes(65_535)
  |> request_response_headers(3, "/big/8")
  |> client.send(frame.WindowUpdate(3, 1))
  |> client.send(frame.WindowUpdate(3, 1))
  |> client.send(frame.RstStream(1, frame.Cancel))
  |> await_processed_frames
  |> client.send(frame.WindowUpdate(0, 8))
  |> expect_data(3, 8, True)
  |> await_processed_frames
  |> client.close
}

pub fn send_budget_resumes_without_another_window_update_test() -> Nil {
  let size = 1_200_000
  let final_size = { size - 65_535 } % 16_384
  let client =
    client.serve(app)
    |> client.handshake([frame.InitialWindowSize(size)])
    |> request_response_headers(1, "/big/1200000")
    |> receive_data_bytes(65_535)
    |> client.send(frame.WindowUpdate(0, size - 65_535))
    |> receive_data_bytes(size - 65_535 - final_size)
  expect_data(client, 1, final_size, True)
  |> client.close
}

// End of stream ---------------------------------------------------------------

pub fn empty_end_stream_passes_connection_blocked_responses_test() -> Nil {
  let finished = process.new_subject()

  let client =
    client.serve(fn(req: request.Request(ewe.Connection)) {
      case req.path {
        "/empty" -> {
          use writer <- ewe.stream_response(response.new(200))
          let result = ewe.finish_response(writer)
          process.send(finished, result)
          result
        }
        _path -> app(req)
      }
    })
    |> client.handshake([frame.InitialWindowSize(200_000)])
    |> request_response_headers(1, "/big/85535")
    |> receive_data_bytes(65_535)
    |> request_response_headers(3, "/big/20000")
    |> request_response_headers(5, "/empty")

  assert process.receive(finished, 1000) == Ok(Ok(Nil))
  let client =
    client.send(client, frame.Ping(ack: False, data: <<"finished">>))
    |> expect_data(5, 0, True)
  let #(reply, client) = client.receive(client)
  assert reply == frame.Ping(ack: True, data: <<"finished">>)

  client.send(client, frame.WindowUpdate(0, 40_000))
  |> expect_data(1, 16_384, False)
  |> expect_data(3, 16_384, False)
  |> expect_data(1, 3616, True)
  |> expect_data(3, 3616, True)
  |> await_processed_frames
  |> client.close
}

pub fn empty_finish_follows_queued_payload_on_the_same_stream_test() -> Nil {
  let finished = process.new_subject()

  let handler = fn(_req) {
    use writer <- ewe.stream_response(response.new(200))
    use writer <- result.try(ewe.send_chunk(writer, <<"ab">>))
    use writer <- result.try(ewe.send_chunk(writer, <<"cd">>))
    let result = ewe.finish_response(writer)
    process.send(finished, result)
    result
  }

  let options =
    ewe.Http2Options(..ewe.default_http2_options(), send_buffer_limit: 2)
  let client =
    client.serve_with(handler, options)
    |> client.handshake([frame.InitialWindowSize(0)])
    |> request_response_headers(1, "/")
  let #(first, client) =
    client.send(client, frame.WindowUpdate(1, 2))
    |> client.receive
  let assert frame.Data(data: <<"ab">>, end_stream: False, ..) = first
  assert process.receive(finished, 1000) == Ok(Ok(Nil))
  let #(last, client) =
    await_processed_frames(client)
    |> client.send(frame.WindowUpdate(1, 2))
    |> client.receive
  let assert frame.Data(data: <<"cd">>, end_stream: True, ..) = last
  await_processed_frames(client) |> client.close
}

pub fn timed_final_write_drains_after_worker_exit_test() -> Nil {
  let finished = process.new_subject()

  let handler = fn(_req) {
    use writer <- ewe.stream_response(response.new(200))
    let assert connection.Http2Writer(output) = writer
    let assert Ok(owner) = connection.parent_pid()
    let sent = worker.write_within(output, filler(8), stream.EndStream, 20)
    process.send(finished, #(owner, sent))
    Ok(Nil)
  }

  let options =
    ewe.Http2Options(..ewe.default_http2_options(), send_buffer_limit: 1)
  let client =
    client.serve_with(handler, options)
    |> client.handshake([frame.InitialWindowSize(0)])
    |> request_response_headers(1, "/")
  let assert Ok(#(owner, Error(stream.TimedOut))) =
    process.receive(finished, 1000)
  assert client.wait_until(fn() { stream_workers(owner) == [] }, 100)
  client.send(client, frame.WindowUpdate(1, 8))
  |> expect_data(1, 8, True)
  |> await_processed_frames
  |> client.close
}

pub fn empty_end_stream_needs_no_stream_credit_test() -> Nil {
  client.serve(fn(_req) {
    use writer <- ewe.stream_response(response.new(200))
    ewe.finish_response(writer)
  })
  |> client.handshake([frame.InitialWindowSize(0)])
  |> request_response_headers(1, "/")
  |> expect_data(1, 0, True)
  |> client.close
}

pub fn empty_finish_waits_for_negative_stream_credit_to_recover_test() -> Nil {
  let started = process.new_subject()
  let finished = process.new_subject()

  let client =
    client.serve(fn(_req) {
      use writer <- ewe.stream_response(response.new(200))
      use writer <- result.try(ewe.send_chunk(writer, filler(10)))
      let release = process.new_subject()
      process.send(started, release)
      let assert Ok(Nil) = process.receive(release, 2000)
      let result = ewe.finish_response(writer)
      process.send(finished, result)
      result
    })
    |> client.handshake([frame.InitialWindowSize(10)])
    |> request_response_headers(1, "/")
    |> expect_data(1, 10, False)
    |> client.send(
      frame.Settings(ack: False, settings: [frame.InitialWindowSize(0)]),
    )
  let #(ack, client) = client.receive_any(client)
  assert ack == frame.Settings(ack: True, settings: [])
  let assert Ok(release) = process.receive(started, 1000)
  process.send(release, Nil)
  assert process.receive(finished, 1000) == Ok(Ok(Nil))
  await_processed_frames(client)
  |> client.send(frame.WindowUpdate(1, 10))
  |> await_processed_frames
  |> client.send(frame.WindowUpdate(1, 1))
  |> expect_data(1, 0, True)
  |> client.close
}

pub fn write_after_the_response_ended_fails_at_once_test() -> Nil {
  let parent = process.new_subject()
  let #(received, _client) =
    get_root(fn(_req: request.Request(ewe.Connection)) {
      use writer <- ewe.stream_response(response.new(200))
      let assert Ok(Nil) = ewe.finish_response(writer)
      process.send(parent, ewe.send_chunk(writer, <<"late">>))
      Ok(Nil)
    })
    |> client.response(1)
  let assert client.Response(status: 200, body: <<>>, ..) = received

  assert process.receive(parent, 1000) == Ok(Error(ewe.ConnectionClosed))
}

// Response trailers -----------------------------------------------------------

pub fn trailers_follow_flow_controlled_data_test() -> Nil {
  let finished = process.new_subject()

  let client =
    client.serve(fn(_req) {
      let response =
        response.new(200)
        |> response.set_header("content-type", "application/grpc")
      use writer <- ewe.stream_response(response)
      use writer <- result.try(ewe.send_chunk(writer, <<"abcd">>))
      let sent =
        ewe.finish_with_trailers(writer, [
          #("grpc-status", "0"),
          #("x-meta", "one"),
          #("x-meta", "two"),
        ])
      process.send(finished, sent)
      sent
    })
    |> client.handshake([frame.InitialWindowSize(0)])
    |> client.get(1, "/")

  let #(initial, client) = receive_response_fields(client, False)
  assert list.contains(initial, #(":status", "200"))
  assert process.receive(finished, 1000) == Ok(Ok(Nil))
  let client = await_processed_frames(client)
  let #(first, client) =
    client.send(client, frame.WindowUpdate(1, 2)) |> client.receive
  assert first == frame.Data(1, False, <<"ab">>, 2)
  let #(last, client) =
    client.send(client, frame.WindowUpdate(1, 2)) |> client.receive
  assert last == frame.Data(1, False, <<"cd">>, 2)
  let #(fields, client) = receive_response_fields(client, True)
  assert fields
    == [#("grpc-status", "0"), #("x-meta", "one"), #("x-meta", "two")]
  client.close(client)
}

pub fn trailers_without_data_need_no_window_credit_test() -> Nil {
  let client =
    client.serve(fn(_req) {
      use writer <- ewe.stream_response(response.new(200))
      ewe.finish_with_trailers(writer, [
        #(":status", "400"),
        #("content-length", "42"),
        #("connection", "close"),
        #("grpc-status", "13"),
        #("grpc-message", "Internal%20error"),
      ])
    })
    |> client.handshake([frame.InitialWindowSize(0)])
    |> client.get(1, "/")

  let #(_initial, client) = receive_response_fields(client, False)
  let #(fields, client) = receive_response_fields(client, True)
  assert fields
    == [#("grpc-status", "13"), #("grpc-message", "Internal%20error")]
  client.close(client)
}

pub fn unsafe_trailers_reset_only_the_affected_stream_test() -> Nil {
  let finished = process.new_subject()

  let client =
    client.serve(fn(req: request.Request(ewe.Connection)) {
      case req.path {
        "/unsafe" -> {
          use writer <- ewe.stream_response(response.new(200))
          let sent =
            ewe.finish_with_trailers(writer, [
              #("x-first", "ok"),
              #("x-test", "a\r\nb"),
            ])
          process.send(finished, sent)
          sent
        }
        _path -> app(req)
      }
    })
    |> client.handshake([])
    |> client.get(1, "/unsafe")

  let #(_initial, client) = receive_response_fields(client, False)
  let client = expect_reset(client, 1, frame.InternalError)
  assert process.receive(finished, 1000) == Ok(Error(ewe.StreamReset))
  let #(received, client) =
    client.get(client, 3, "/hello") |> client.response(3)
  let assert client.Response(status: 200, body: <<"hello">>, ..) = received
  client.close(client)
}

pub fn large_trailers_span_a_single_header_block_test() -> Nil {
  let trailers = [#("x-large", string.repeat("~", 20_000))]
  let client =
    client.serve(fn(_request) {
      use writer <- ewe.stream_response(response.new(200))
      ewe.finish_with_trailers(writer, trailers)
    })
    |> client.handshake([])
    |> client.get(1, "/")

  let #(_initial, client) = receive_response_fields(client, False)
  let assert #(
    frame.Headers(
      stream_id: 1,
      end_stream: True,
      end_headers: False,
      fragment:,
      ..,
    ),
    client,
  ) = client.receive(client)
  let #(fields, client) = client.decode_block(client, [fragment], False)
  assert fields == trailers
  client.close(client)
}

// HPACK table updates ---------------------------------------------------------

pub fn later_table_update_cannot_hide_an_excessive_size_test() -> Nil {
  let client = table_size_client(128)
  let #(block, client) =
    client.encode_fields(client, client.request_fields("GET", "/hello"))
  let excessive = alpacki.encode_table_size_update(129)
  let allowed = alpacki.encode_table_size_update(128)
  let #(received, client) =
    send_request_block(client, 1, <<excessive:bits, allowed:bits, block:bits>>)
    |> client.response(1)
  assert received == client.GoneAway(frame.CompressionError)
  assert client.is_closed(client)
}

pub fn second_table_update_is_limited_test() -> Nil {
  let excessive = alpacki.encode_table_size_update(4097)
  connect_test_client()
  |> send_request_block(1, <<0x20, excessive:bits>>)
  |> expect_goaway(frame.CompressionError)
}

pub fn valid_table_updates_can_span_frames_test() -> Nil {
  let client = table_size_client(128)
  let #(block, client) =
    client.encode_fields(client, client.request_fields("GET", "/hello"))
  let assert <<first, rest:bits>> = alpacki.encode_table_size_update(128)
  let #(received, _client) =
    client.send(client, frame.Headers(1, True, False, None, <<0x20, first>>))
    |> client.send(frame.Continuation(1, True, <<rest:bits, block:bits>>))
    |> client.response(1)
  let assert client.Response(status: 200, ..) = received
  Nil
}

pub fn decoder_table_limit_changes_on_settings_ack_test() -> Nil {
  let client =
    client.serve_with(
      app,
      ewe.Http2Options(..ewe.default_http2_options(), header_table_size: 0),
    )
    |> client.connect
    |> client.send(frame.Settings(ack: False, settings: []))

  let #(block, client) =
    client.encode_fields(client, client.request_fields("GET", "/hello"))
  let update = alpacki.encode_table_size_update(4096)
  let #(received, client) =
    send_request_block(client, 1, <<update:bits, block:bits>>)
    |> client.response(1)
  let assert client.Response(status: 200, ..) = received
  client.send(client, frame.Settings(ack: True, settings: []))
  |> send_request_block(3, <<update:bits, block:bits>>)
  |> expect_goaway(frame.CompressionError)
}

pub fn acknowledged_table_reduction_requires_an_update_test() -> Nil {
  table_size_client(0)
  |> client.get(1, "/hello")
  |> expect_goaway(frame.CompressionError)
}

pub fn unfinished_table_update_is_a_compression_error_test() -> Nil {
  connect_test_client()
  |> send_request_block(1, <<0x3F>>)
  |> expect_goaway(frame.CompressionError)
}

pub fn table_update_after_a_field_is_a_compression_error_test() -> Nil {
  connect_test_client()
  |> send_request_block(1, <<0x82, 0x20>>)
  |> expect_goaway(frame.CompressionError)
}

fn table_size_client(limit: Int) -> client.Client {
  connect_test_client_with_options(
    ewe.Http2Options(..ewe.default_http2_options(), header_table_size: limit),
  )
}

// Header block limits ---------------------------------------------------------

pub fn compressed_block_limit_counts_all_fragments_test() -> Nil {
  let client =
    connect_test_client_with_options(
      ewe.Http2Options(..ewe.default_http2_options(), max_header_block_bytes: 4),
    )
  client.send(client, frame.Headers(1, True, False, None, <<0x82, 0x86>>))
  |> client.send(frame.Continuation(1, True, <<0x84, 0x01, 0x00>>))
  |> expect_goaway(frame.EnhanceYourCalm)
}

pub fn decoded_limit_includes_each_indexed_field_test() -> Nil {
  let options =
    ewe.Http2Options(
      ..ewe.default_http2_options(),
      max_header_block_bytes: 6,
      max_header_list_size: Some(166),
    )

  let handler = fn(_req) { text(200, "ok") }
  let block = <<0x82, 0x86, 0x84, 0x01, 1, "a":utf8>>

  let #(received, client) =
    client.serve_with(handler, options)
    |> client.handshake([])
    |> send_request_block(1, block)
    |> client.response(1)
  let assert client.Response(status: 200, ..) = received
  client.close(client)

  let #(received, _client) =
    client.serve_with(
      handler,
      ewe.Http2Options(..options, max_header_list_size: Some(165)),
    )
    |> client.handshake([])
    |> send_request_block(1, block)
    |> client.response(1)
  let assert client.Response(status: 431, ..) = received
  Nil
}

pub fn oversized_request_preserves_later_dynamic_entries_test() -> Nil {
  let fields =
    list.append(client.request_fields("GET", "/hello"), oversized_fields())
  let #(received, client) =
    limited_header_client()
    |> client.headers(1, fields, True)
    |> client.response(1)
  let assert client.Response(status: 431, ..) = received
  expect_latest_dynamic_field(client)
}

pub fn oversized_trailers_preserve_later_dynamic_entries_test() -> Nil {
  limited_header_client()
  |> client.headers(1, client.request_fields("POST", "/hang"), False)
  |> client.headers(1, oversized_fields(), True)
  |> expect_reset(1, frame.ProtocolError)
  |> expect_latest_dynamic_field
}

pub fn invalid_index_after_decoded_limit_is_a_compression_error_test() -> Nil {
  let #(block, client) =
    client.encode_fields(limited_header_client(), oversized_fields())
  send_request_block(client, 1, <<block:bits, 0x80>>)
  |> expect_goaway(frame.CompressionError)
}

pub fn discarded_field_block_still_updates_hpack_test() -> Nil {
  let client =
    client.headers(
      connect_test_client(),
      1,
      client.request_fields("GET", "/hang"),
      True,
    )

  let client = client.headers(client, 1, [#("x-indexed", "value")], True)
  let client = expect_reset(client, 1, frame.StreamClosed)

  let #(received, _client) =
    client.headers(
      client,
      3,
      list.append(client.request_fields("GET", "/hello"), [
        #("x-indexed", "value"),
      ]),
      True,
    )
    |> client.response(3)

  let assert client.Response(status: 200, ..) = received
  Nil
}

fn limited_header_client() -> client.Client {
  let handler = fn(req: request.Request(ewe.Connection)) {
    case req.path {
      "/hang" -> app(req)
      _path -> {
        let assert Ok(value) = request.get_header(req, "x-id")
        text(200, value)
      }
    }
  }

  client.serve_with(
    handler,
    ewe.Http2Options(
      ..ewe.default_http2_options(),
      max_header_list_size: Some(220),
    ),
  )
  |> client.handshake([])
}

fn oversized_fields() -> List(#(String, String)) {
  [#("x-big", string.repeat("a", 300)), #("x-id", "next")]
}

fn expect_latest_dynamic_field(client: client.Client) -> Nil {
  let block = <<0x82, 0x86, 0x84, 0x01, 1, "a":utf8, 0xBE>>
  let #(received, _client) =
    send_request_block(client, 3, block)
    |> client.response(3)
  let assert client.Response(status: 200, body: <<"next">>, ..) = received
  Nil
}

fn send_request_block(
  client: client.Client,
  stream_id: Int,
  block: BitArray,
) -> client.Client {
  client.send(client, frame.Headers(stream_id, True, True, None, block))
}

// CONTINUATION frames ---------------------------------------------------------

pub fn priority_interrupting_field_block_is_protocol_error_test() -> Nil {
  expect_interrupted_field_block(frame.Priority(1, 0))
}

pub fn malformed_priority_interrupting_field_block_is_protocol_error_test() -> Nil {
  expect_interrupted_field_block(empty_priority)
}

fn expect_interrupted_field_block(interrupt: frame.Frame) -> Nil {
  let #(received, client) =
    connect_test_client()
    |> client.send(frame.Headers(1, True, False, None, <<>>))
    |> client.send(interrupt)
    |> client.receive

  let assert frame.Goaway(error: frame.ProtocolError, ..) = received
  assert client.is_closed(client)
}

pub fn continuation_limit_is_exact_test() -> Nil {
  let client =
    connect_test_client_with_options(
      ewe.Http2Options(
        ..ewe.default_http2_options(),
        max_continuation_frames: 3,
      ),
    )
  let #(block, client) =
    client.encode_fields(client, client.request_fields("GET", "/hello"))

  let #(received, _client) =
    client.send(client, frame.Headers(1, True, False, None, block))
    |> client.send(frame.Continuation(1, False, <<>>))
    |> client.send(frame.Continuation(1, False, <<>>))
    |> client.send(frame.Continuation(1, True, <<>>))
    |> client.response(1)

  let assert client.Response(status: 200, ..) = received
  Nil
}

pub fn continuation_flood_is_enhance_your_calm_test() -> Nil {
  let client =
    connect_test_client_with_options(
      ewe.Http2Options(
        ..ewe.default_http2_options(),
        max_continuation_frames: 3,
      ),
    )
    |> client.send(frame.Headers(1, True, False, None, <<0x82>>))

  list.repeat(frame.Continuation(1, False, <<>>), 4)
  |> list.fold(client, client.send)
  |> expect_goaway(frame.EnhanceYourCalm)
}

// Stream admission ------------------------------------------------------------

pub fn streams_beyond_the_limit_are_refused_test() -> Nil {
  connect_test_client_with_options(
    ewe.Http2Options(
      ..ewe.default_http2_options(),
      max_concurrent_streams: Some(2),
    ),
  )
  |> client.get(1, "/hang")
  |> client.get(3, "/hang")
  |> client.get(5, "/hang")
  |> expect_reset(5, frame.RefusedStream)
  Nil
}

pub fn oversized_header_list_is_answered_with_431_test() -> Nil {
  let #(received, _client) =
    connect_test_client_with_options(
      ewe.Http2Options(
        ..ewe.default_http2_options(),
        max_header_list_size: Some(200),
      ),
    )
    |> client.headers(
      1,
      list.append(client.request_fields("GET", "/hello"), [
        #("x-big", string.repeat("a", 300)),
      ]),
      True,
    )
    |> client.response(1)

  let assert client.Response(status: 431, ..) = received
  Nil
}

pub fn oversized_request_beyond_the_stream_limit_is_refused_test() -> Nil {
  connect_test_client_with_options(
    ewe.Http2Options(
      ..ewe.default_http2_options(),
      max_concurrent_streams: Some(1),
      max_header_list_size: Some(200),
    ),
  )
  |> client.get(1, "/hang")
  |> client.headers(
    3,
    list.append(client.request_fields("GET", "/hello"), [
      #("x-big", string.repeat("a", 300)),
    ]),
    True,
  )
  |> expect_reset(3, frame.RefusedStream)
  Nil
}

pub fn handlers_still_stopping_count_toward_the_limit_test() -> Nil {
  let parent = process.new_subject()

  let handler = fn(req: request.Request(ewe.Connection)) {
    process.trap_exits(True)
    let release = process.new_subject()
    process.send(parent, release)
    let assert Ok(Nil) = process.receive(release, 2000)
    app(req)
  }

  let client =
    client.serve_with(
      handler,
      ewe.Http2Options(
        ..ewe.default_http2_options(),
        max_concurrent_streams: Some(1),
      ),
    )
    |> client.handshake([])
    |> client.get(1, "/hello")
  let assert Ok(release) = process.receive(parent, 1000)

  let _client =
    client.send(client, frame.RstStream(1, frame.Cancel))
    |> client.get(3, "/hello")
    |> expect_reset(3, frame.RefusedStream)

  process.send(release, Nil)
}

// Worker supervision ----------------------------------------------------------

type SupervisorCall {
  StartChild
  TerminateChild(process.Pid)
  RestartChild(process.Pid)
  DeleteChild(process.Pid)
  Unsupported
}

type SupervisorError {
  StartChildDisabled
  NotFound
}

pub fn supervisor_rejects_external_worker_management_test() -> Nil {
  let #(client, owner, worker) = connect_with_running_worker()
  assert supervisor_call(owner, StartChild) == Error(StartChildDisabled)
  assert supervisor_call(owner, TerminateChild(worker)) == Error(NotFound)
  assert supervisor_call(owner, RestartChild(worker)) == Error(NotFound)
  assert supervisor_call(owner, DeleteChild(worker)) == Error(NotFound)
  assert supervisor_call(owner, Unsupported) == Error(NotFound)
  assert stream_workers(owner) == [worker]
  client.close(client)
}

pub fn malformed_supervisor_call_preserves_system_and_http_requests_test() -> Nil {
  let #(client, owner, _worker) = connect_with_running_worker()
  send_malformed_call(owner)
  let _state = system_state(owner, 1000)
  let #(received, client) =
    client.get(client, 3, "/hello") |> client.response(3)
  let assert client.Response(status: 200, body: <<"hello">>, ..) = received
  client.close(client)
}

type WorkerCounts {
  WorkerCounts(specs: Int, active: Int, supervisors: Int, workers: Int)
}

pub fn supervisor_tracks_workers_until_exit_test() -> Nil {
  let started = process.new_subject()
  let stopping = process.new_subject()

  let client =
    client.serve(fn(req: request.Request(ewe.Connection)) {
      case req.path {
        "/hang" -> {
          process.trap_exits(True)
          let assert Ok(owner) = connection.parent_pid()
          let release = process.new_subject()
          process.send(started, #(owner, process.self(), release))
          let exits =
            process.new_selector()
            |> process.select_trapped_exits(fn(exit) { exit })
          let assert Ok(process.ExitMessage(pid:, ..)) =
            process.selector_receive(exits, 2000)
          assert pid == owner
          process.send(stopping, Nil)
          let assert Ok(Nil) = process.receive(release, 2000)
          text(200, "")
        }
        _path -> app(req)
      }
    })
    |> client.handshake([])
    |> client.get(1, "/hang")
  let assert Ok(#(owner, worker, release)) = process.receive(started, 1000)
  assert stream_workers(owner) == [worker]
  assert worker_counts(owner)
    == WorkerCounts(specs: 1, active: 1, supervisors: 0, workers: 1)

  let client = client.send(client, frame.RstStream(1, frame.Cancel))
  let assert Ok(Nil) = process.receive(stopping, 1000)
  assert stream_workers(owner) == [worker]
  assert worker_counts(owner)
    == WorkerCounts(specs: 1, active: 1, supervisors: 0, workers: 1)

  process.send(release, Nil)
  assert client.wait_until(fn() { stream_workers(owner) == [] }, 100)
  assert worker_counts(owner)
    == WorkerCounts(specs: 1, active: 0, supervisors: 0, workers: 0)
  let #(received, client) =
    client.get(client, 3, "/hello") |> client.response(3)
  let assert client.Response(status: 200, body: <<"hello">>, ..) = received
  client.close(client)
}

fn connect_with_running_worker() -> #(client.Client, process.Pid, process.Pid) {
  let started = process.new_subject()

  let client =
    client.serve(fn(req: request.Request(ewe.Connection)) {
      let assert Ok(owner) = connection.parent_pid()
      process.send(started, #(owner, process.self()))
      app(req)
    })
    |> client.handshake([])
    |> client.get(1, "/hang")
  let assert Ok(#(owner, worker)) = process.receive(started, 1000)

  #(client, owner, worker)
}

@external(erlang, "ewe_test_ffi", "stream_workers")
fn stream_workers(owner: process.Pid) -> List(process.Pid)

@external(erlang, "ewe_test_ffi", "worker_counts")
fn worker_counts(owner: process.Pid) -> WorkerCounts

@external(erlang, "ewe_test_ffi", "supervisor_call")
fn supervisor_call(
  owner: process.Pid,
  call: SupervisorCall,
) -> Result(dynamic.Dynamic, SupervisorError)

@external(erlang, "ewe_test_ffi", "send_malformed_call")
fn send_malformed_call(owner: process.Pid) -> Nil

@external(erlang, "sys", "get_state")
fn system_state(owner: process.Pid, timeout: Int) -> dynamic.Dynamic

// Reset limits ----------------------------------------------------------------

pub fn rapid_client_resets_are_enhance_your_calm_test() -> Nil {
  connect_test_client_with_options(
    ewe.Http2Options(..ewe.default_http2_options(), rapid_reset_threshold: 3),
  )
  |> reset_hanging([1, 3, 5, 7])
  |> expect_goaway(frame.EnhanceYourCalm)
}

pub fn reset_count_starts_over_each_window_test() -> Nil {
  let client =
    connect_test_client_with_options(
      ewe.Http2Options(
        ..ewe.default_http2_options(),
        rapid_reset_window: 100,
        rapid_reset_threshold: 2,
      ),
    )
    |> reset_hanging([1, 3])
  process.sleep(150)

  let #(received, _client) =
    reset_hanging(client, [5, 7])
    |> client.get(9, "/hello")
    |> client.response(9)
  let assert client.Response(status: 200, ..) = received
  Nil
}

pub fn resets_after_the_handler_returned_are_not_counted_test() -> Nil {
  let client =
    connect_test_client_with_options(
      ewe.Http2Options(..ewe.default_http2_options(), rapid_reset_threshold: 1),
    )

  let client =
    list.fold([1, 3], client, fn(client, stream_id) {
      let #(_headers, client) =
        client.get(client, stream_id, "/big/100000")
        |> client.skip_until(fn(received) {
          case received {
            frame.Headers(stream_id: id, ..) -> id == stream_id
            _frame -> False
          }
        })
      client.send(client, frame.RstStream(stream_id, frame.Cancel))
    })

  let #(received, _client) =
    client.send(client, frame.Ping(ack: False, data: <<"no-reset">>))
    |> client.skip_until(fn(received) {
      case received {
        frame.Ping(ack: True, ..) | frame.Goaway(..) -> True
        _frame -> False
      }
    })
  let assert frame.Ping(ack: True, ..) = received
  Nil
}

pub fn provoked_server_resets_are_enhance_your_calm_test() -> Nil {
  let client =
    connect_test_client_with_options(
      ewe.Http2Options(..ewe.default_http2_options(), rapid_reset_threshold: 3),
    )

  let client =
    list.fold([1, 3, 5], client, fn(client, stream_id) {
      client.get(client, stream_id, "/hang")
      |> client.send(frame.WindowUpdate(stream_id, 0))
      |> expect_reset(stream_id, frame.ProtocolError)
    })

  client.get(client, 7, "/hang")
  |> client.send(frame.WindowUpdate(7, 0))
  |> expect_goaway(frame.EnhanceYourCalm)
}

fn reset_hanging(
  client: client.Client,
  stream_ids: List(Int),
) -> client.Client {
  use client, stream_id <- list.fold(stream_ids, client)

  client.get(client, stream_id, "/hang")
  |> client.send(frame.RstStream(stream_id, frame.Cancel))
}

// Stream cancellation ---------------------------------------------------------

pub fn reset_kills_a_handler_that_does_not_stream_test() -> Nil {
  let parent = process.new_subject()

  let client =
    client.serve(fn(req: request.Request(ewe.Connection)) {
      process.send(parent, process.self())
      app(req)
    })
    |> client.handshake([])
    |> client.get(1, "/hang")
  let assert Ok(pid) = process.receive(parent, 1000)
  let _client = client.send(client, frame.RstStream(1, frame.Cancel))

  assert client.wait_until(fn() { !process.is_alive(pid) }, 50)
}

pub fn sse_ends_on_reset_during_a_blocked_write_test() -> Nil {
  let writing = process.new_subject()
  let closed = process.new_subject()

  let handler = fn(_req: request.Request(ewe.Connection)) {
    ewe.sse(
      response.new(200),
      on_init: fn(_conn, selector) {
        let ticks = process.new_subject()
        process.send(ticks, Nil)
        #(ticks, process.select(selector, ticks))
      },
      handler: fn(conn, ticks, _tick) {
        process.send(writing, Nil)
        let _sent = ewe.send_event(conn, ewe.event(string.repeat("x", 10_000)))
        process.send(ticks, Nil)
        ewe.continue(ticks)
      },
      on_close: fn(_ticks) { process.send(closed, Nil) },
    )
  }

  let client =
    client.serve_with(
      handler,
      ewe.Http2Options(..ewe.default_http2_options(), send_buffer_limit: 1000),
    )
    |> client.handshake([frame.InitialWindowSize(0)])
    |> client.get(1, "/")
  let assert Ok(Nil) = process.receive(writing, 1000)
  let _client = client.send(client, frame.RstStream(1, frame.Cancel))

  assert process.receive(closed, 1000) == Ok(Nil)
}

pub fn streaming_writer_learns_of_reset_test() -> Nil {
  let parent = process.new_subject()
  let outcome = process.new_subject()

  let client =
    client.serve(fn(_req: request.Request(ewe.Connection)) {
      use writer <- ewe.stream_response(response.new(200))
      use writer <- result.try(ewe.send_chunk(writer, <<"a">>))
      let resume = process.new_subject()
      process.send(parent, resume)
      let assert Ok(Nil) = process.receive(resume, 2000)
      let sent = ewe.send_chunk(writer, <<"b">>)
      process.send(outcome, result.replace(sent, Nil))
      Ok(Nil)
    })
    |> client.handshake([])
    |> client.get(1, "/")
  let assert Ok(resume) = process.receive(parent, 1000)

  let acknowledgement = frame.Ping(ack: True, data: <<"reset-ok">>)
  let #(_ack, _client) =
    client.send(client, frame.RstStream(1, frame.Cancel))
    |> client.send(frame.Ping(ack: False, data: <<"reset-ok">>))
    |> client.skip_until(fn(received) { received == acknowledgement })

  process.send(resume, Nil)

  assert process.receive(outcome, 1000) == Ok(Error(ewe.StreamReset))
}

// GOAWAY and idle timeout -----------------------------------------------------

pub fn client_goaway_is_answered_and_closes_the_connection_test() -> Nil {
  let #(received, client) =
    connect_test_client()
    |> client.send(frame.Goaway(0, frame.NoError, <<>>))
    |> client.receive

  let assert frame.Goaway(last_stream_id: 0, error: frame.NoError, ..) =
    received
  assert client.is_closed(client)
}

pub fn client_goaway_lets_a_flow_control_stalled_stream_finish_test() -> Nil {
  let client =
    client.serve(app)
    |> client.handshake([frame.InitialWindowSize(0)])
    |> client.get(1, "/big/100")

  let #(headers, client) = client.receive(client)
  let assert frame.Headers(stream_id: 1, end_stream: False, ..) = headers

  let #(goaway, client) =
    client.send(client, frame.Goaway(0, frame.NoError, <<>>))
    |> client.receive
  let assert frame.Goaway(last_stream_id: 1, error: frame.NoError, ..) = goaway

  let #(data, client) =
    client.send(client, frame.WindowUpdate(1, 100))
    |> client.receive

  assert data == frame.Data(1, True, filler(100), 100)
  assert client.is_closed(client)
}

pub fn goaway_error_from_client_closes_at_once_test() -> Nil {
  let client =
    connect_test_client()
    |> client.get(1, "/hang")
    |> client.send(frame.Goaway(0, frame.InternalError, <<>>))

  assert client.is_closed(client)
}

pub fn idle_connection_is_sent_goaway_test() -> Nil {
  connect_test_client_with_options(
    ewe.Http2Options(..ewe.default_http2_options(), idle_timeout: 50),
  )
  |> expect_goaway(frame.NoError)
}

// Disconnects and server shutdown ---------------------------------------------

pub fn closing_the_socket_stops_a_running_handler_test() -> Nil {
  let parent = process.new_subject()

  let client =
    client.serve(fn(req: request.Request(ewe.Connection)) {
      process.send(parent, process.self())
      app(req)
    })
    |> client.handshake([])
    |> client.get(1, "/hang")
  let assert Ok(pid) = process.receive(parent, 1000)
  client.close(client)

  assert client.wait_until(fn() { !process.is_alive(pid) }, 50)
}

pub fn disconnect_waits_for_sse_cleanup_test() -> Nil {
  let started = process.new_subject()
  let cleanup_started = process.new_subject()

  let client =
    client.serve(fn(_req: request.Request(ewe.Connection)) {
      ewe.sse(
        response.new(200),
        on_init: fn(_conn, selector) {
          let assert Ok(owner) = connection.parent_pid()
          process.send(started, #(owner, process.self()))
          #(Nil, selector)
        },
        handler: fn(_conn, _state, _message) { ewe.continue(Nil) },
        on_close: fn(_state) {
          let release = process.new_subject()
          process.send(cleanup_started, release)
          let assert Ok(Nil) = process.receive(release, 1000)
          Nil
        },
      )
    })
    |> client.handshake([])
    |> client.get(1, "/")
  let assert Ok(#(owner, worker)) = process.receive(started, 1000)
  let owner_exit = monitor_exit(owner)
  let worker_exit = monitor_exit(worker)

  client.close(client)
  let assert Ok(release) = process.receive(cleanup_started, 1000)
  assert process.selector_receive(owner_exit, 50) == Error(Nil)
  process.send(release, Nil)
  assert process.selector_receive(worker_exit, 1000) == Ok(process.Normal)
  assert process.selector_receive(owner_exit, 1000) == Ok(process.Normal)
  assert process.receive(cleanup_started, 0) == Error(Nil)
}

const shutdown_timeout_ms = 1000

pub fn disconnect_stops_blocked_streaming_workers_test() -> Nil {
  expect_blocked_workers_killed(fn(_server, client) { client.close(client) })
}

pub fn server_shutdown_stops_blocked_streaming_workers_test() -> Nil {
  expect_blocked_workers_killed(fn(server, client) {
    let _stopped = stop_server(server)
    client.close(client)
  })
}

pub fn server_shutdown_bounds_a_client_initiated_drain_test() -> Nil {
  expect_blocked_workers_killed(fn(server, client) {
    let #(goaway, client) =
      client.send(client, frame.Goaway(0, frame.NoError, <<>>))
      |> client.skip_until(fn(received) {
        case received {
          frame.Goaway(..) -> True
          _frame -> False
        }
      })
    let assert frame.Goaway(last_stream_id: 3, error: frame.NoError, ..) =
      goaway

    let _stopped = stop_server(server)
    assert client.is_closed(client)
  })
}

pub fn server_shutdown_finishes_sse_after_client_goaway_test() -> Nil {
  let ready = process.new_subject()

  let handler = fn(_req: request.Request(ewe.Connection)) {
    ewe.sse(
      response.new(200),
      on_init: fn(_conn, selector) {
        process.send(ready, Nil)
        #(Nil, selector)
      },
      handler: fn(_conn, _state, _message) { ewe.continue(Nil) },
      on_close: fn(_state) { Nil },
    )
  }

  let #(server, client) = start_shutdown_client(handler)
  let #(headers, client) = client.get(client, 1, "/") |> client.receive
  let assert frame.Headers(stream_id: 1, end_stream: False, ..) = headers
  let assert Ok(Nil) = process.receive(ready, 1000)
  let #(goaway, client) =
    client.send(client, frame.Goaway(0, frame.NoError, <<>>))
    |> client.receive
  let assert frame.Goaway(last_stream_id: 1, error: frame.NoError, ..) = goaway

  let _stopped = stop_server(server)
  let #(last, client) = client.receive(client)
  assert last == frame.Data(1, True, <<>>, 0)
  assert client.is_closed(client)
}

fn start_shutdown_client(
  handler: fn(request.Request(ewe.Connection)) -> response.Response(ewe.Body),
) -> #(process.Pid, client.Client) {
  let assert Ok(actor.Started(
    pid: server,
    data: ewe.TcpSocketAddress(port:, ..),
  )) =
    ewe.new(handler)
    |> ewe.shutdown_timeout(shutdown_timeout_ms)
    |> ewe.listening_random
    |> ewe.quiet
    |> ewe.start
  #(server, client.handshake(port, []))
}

fn expect_blocked_workers_killed(
  stop: fn(process.Pid, client.Client) -> Nil,
) -> Nil {
  let started = process.new_subject()

  let handler = fn(_req: request.Request(ewe.Connection)) {
    use _writer <- ewe.stream_response(response.new(200))
    process.send(started, process.self())
    let _timeout = process.receive(process.new_subject(), 4000)
    Ok(Nil)
  }

  let #(server, client) = start_shutdown_client(handler)
  let client =
    client
    |> client.get(1, "/")
    |> client.get(3, "/")

  let assert Ok(first) = process.receive(started, 1000)
  let assert Ok(second) = process.receive(started, 1000)
  let first_exit = monitor_exit(first)
  let second_exit = monitor_exit(second)
  let deadline = connection.monotonic_ms() + shutdown_timeout_ms + 250

  stop(server, client)
  expect_killed_by(first_exit, deadline)
  expect_killed_by(second_exit, deadline)
}

fn expect_killed_by(
  exit: process.Selector(process.ExitReason),
  deadline: Int,
) -> Nil {
  let remaining = deadline - connection.monotonic_ms()
  assert remaining > 0
  assert process.selector_receive(exit, remaining) == Ok(process.Killed)
}

fn monitor_exit(pid: process.Pid) -> process.Selector(process.ExitReason) {
  process.new_selector()
  |> process.select_specific_monitor(process.monitor(pid), fn(down) {
    let assert process.ProcessDown(reason:, ..) = down
    reason
  })
}

@external(erlang, "gen_server", "stop")
fn stop_server(pid: process.Pid) -> dynamic.Dynamic

// Outbound frame sizes --------------------------------------------------------

pub fn response_body_respects_peer_max_frame_size_test() -> Nil {
  let client = connect_test_client() |> client.get(1, "/big/40000")
  let #(_headers, client) = client.receive(client)
  let #(first, client) = client.receive(client)
  let #(second, client) = client.receive(client)
  let #(third, _client) = client.receive(client)

  assert first == frame.Data(1, False, filler(16_384), 16_384)
  assert second == frame.Data(1, False, filler(16_384), 16_384)
  assert third == frame.Data(1, True, filler(7232), 7232)
}

pub fn large_response_field_block_continues_in_continuation_test() -> Nil {
  let field_value = string.repeat("~", 20_000)
  let client =
    client.serve(fn(_request) {
      response.new(200)
      |> response.set_header("x-large", field_value)
      |> response.set_body(ewe.Empty)
    })
    |> client.handshake([])
    |> client.get(1, "/")

  let #(headers, client) = client.receive(client)
  let #(continuation, _client) = client.receive_any(client)

  let assert frame.Headers(
    stream_id: 1,
    end_headers: False,
    end_stream: True,
    fragment: first,
    ..,
  ) = headers
  let assert frame.Continuation(stream_id: 1, end_headers: True, fragment: last) =
    continuation
  let assert Ok(alpacki.DecodedHeaderBlock(headers: fields, remaining: <<>>, ..)) =
    alpacki.decode_header_block(
      <<first:bits, last:bits>>,
      alpacki.new_dynamic(4096),
    )

  let expected_value = bit_array.from_string(field_value)

  assert list.key_find(fields, <<"x-large">>) == Ok(expected_value)
}

// File responses --------------------------------------------------------------

const served_file = "build/ewe_http2_served_file.bin"

pub fn file_body_is_preserved_across_small_frames_test() -> Nil {
  let data = write_served_file()

  let #(received, _client) =
    serve_file()
    |> client.handshake([])
    |> client.get(1, "/file")
    |> client.response(1)

  let assert client.Response(status: 200, body:, ..) = received

  assert body == data
}

pub fn file_body_fits_in_one_data_frame_with_a_large_peer_limit_test() -> Nil {
  let data = write_served_file()

  let client =
    serve_file()
    |> client.handshake([
      frame.MaxFrameSize(1_048_576),
      frame.InitialWindowSize(1_048_576),
    ])
    |> client.send(frame.WindowUpdate(0, 1_048_576))
    |> client.get(1, "/file")

  let #(_headers, client) = client.receive(client)
  let #(received, _client) = client.receive(client)

  assert received == frame.Data(1, True, data, 100_000)
}

fn serve_file() -> Int {
  let handler = fn(request: request.Request(ewe.Connection)) {
    let assert Ok(body) =
      ewe.file(request.body, served_file, offset: None, limit: None)

    response.set_body(response.new(200), body)
  }

  client.serve_with(
    handler,
    ewe.Http2Options(..ewe.default_http2_options(), file_read_threshold: 0),
  )
}

fn write_served_file() -> BitArray {
  let data = countdown_pattern(100_000, <<>>)
  write_file(served_file, data)
  data
}

fn countdown_pattern(size: Int, acc: BitArray) -> BitArray {
  case size {
    0 -> acc
    _size -> countdown_pattern(size - 1, <<acc:bits, { size % 251 }>>)
  }
}

@external(erlang, "ewe_http2_client_ffi", "write_file")
fn write_file(path: String, data: BitArray) -> Nil

// Response handling -----------------------------------------------------------

pub fn get_returns_the_handler_body_and_response_headers_test() -> Nil {
  let #(received, _client) =
    connect_test_client()
    |> client.get(1, "/hello")
    |> client.response(1)

  let assert client.Response(status: 200, headers:, body: <<"hello">>) =
    received

  assert list.key_find(headers, "content-length") == Ok("5")
  assert result.is_ok(list.key_find(headers, "date"))
}

pub fn early_response_asks_the_client_to_stop_sending_test() -> Nil {
  let client =
    connect_test_client()
    |> client.headers(1, client.request_fields("POST", "/hello"), False)

  let #(received, client) = client.response(client, 1)
  let assert client.Response(status: 200, ..) = received

  let client = expect_reset(client, 1, frame.NoError)

  let client = client.data(client, 1, <<"late">>, True)

  assert client.is_quiet(client)
}

pub fn informational_final_status_is_internal_error_test() -> Nil {
  get_root(fn(_request) { text(103, "") })
  |> expect_reset(1, frame.InternalError)
  Nil
}

pub fn streamed_out_of_range_status_is_internal_error_test() -> Nil {
  get_root(fn(_request) {
    use writer <- ewe.stream_response(response.new(600))
    ewe.finish_chunk(writer, <<"never sent">>)
  })
  |> expect_reset(1, frame.InternalError)
  Nil
}

pub fn streamed_response_joins_chunks_without_content_length_test() -> Nil {
  let #(received, _client) =
    get_root(fn(_request) {
      use writer <- ewe.stream_response(response.new(200))
      use writer <- result.try(ewe.send_chunk(writer, <<"a">>))
      use writer <- result.try(ewe.send_chunk(writer, <<"b">>))
      ewe.finish_chunk(writer, <<"c">>)
    })
    |> client.response(1)

  let assert client.Response(status: 200, headers:, body: <<"abc">>) = received

  assert list.key_find(headers, "content-length") == Error(Nil)
}

pub fn unsafe_response_header_is_answered_with_500_test() -> Nil {
  let #(received, _client) =
    get_root(fn(_request) {
      response.set_header(text(200, ""), "x-a", "a\r\nb")
    })
    |> client.response(1)

  let assert client.Response(status: 500, headers:, ..) = received

  assert list.key_find(headers, "x-a") == Error(Nil)
}

pub fn unsafe_streamed_response_header_resets_the_stream_test() -> Nil {
  get_root(fn(_request) {
    let response = response.set_header(response.new(200), "x-a", "a\r\nb")

    use writer <- ewe.stream_response(response)
    ewe.finish_chunk(writer, <<"never sent">>)
  })
  |> expect_reset(1, frame.InternalError)
  Nil
}

pub fn handler_crash_is_answered_with_on_crash_test() -> Nil {
  let #(received, _client) =
    ewe.new(fn(_request) { panic as "Test handler crashed." })
    |> ewe.on_crash(text(500, "custom crash response"))
    |> client.start_server
    |> client.handshake([])
    |> client.get(1, "/")
    |> client.response(1)

  let assert client.Response(status: 500, body: <<"custom crash response">>, ..) =
    received
  Nil
}

pub fn handler_reads_the_request_after_responding_test() -> Nil {
  let parent = process.new_subject()

  let client =
    client.serve(fn(req: request.Request(ewe.Connection)) {
      use writer <- ewe.stream_response(response.new(200))
      let assert Ok(Nil) = ewe.finish_response(writer)
      process.send(
        parent,
        ewe.read_body(req, 100) |> result.map(fn(req) { req.body }),
      )
      Ok(Nil)
    })
    |> client.handshake([])
    |> client.headers(1, expect_fields("100-continue"), False)

  let #(received, client) = client.response(client, 1)
  let assert client.Response(status: 200, ..) = received

  assert client.is_quiet(client)
  let _client = client.data(client, 1, <<"late body">>, True)

  assert process.receive(parent, 1000) == Ok(Ok(<<"late body">>))
}

// Responses without a body ----------------------------------------------------

pub fn head_response_has_length_but_no_body_test() -> Nil {
  let #(received, client) =
    connect_test_client()
    |> client.headers(1, client.request_fields("HEAD", "/big/1234"), True)
    |> client.response(1)

  let assert client.Response(status: 200, headers:, body: <<>>) = received

  assert list.key_find(headers, "content-length") == Ok("1234")
  assert client.is_quiet(client)
}

pub fn no_content_response_drops_body_and_length_test() -> Nil {
  let #(received, _client) =
    get_root(fn(_request) { text(204, "never sent") })
    |> client.response(1)

  let assert client.Response(status: 204, headers:, body: <<>>) = received

  assert list.key_find(headers, "content-length") == Error(Nil)
}

pub fn streamed_no_content_response_sends_no_body_test() -> Nil {
  let #(received, _client) =
    get_root(fn(_request) {
      use writer <- ewe.stream_response(response.new(204))
      ewe.finish_chunk(writer, <<"never sent">>)
    })
    |> client.response(1)

  let assert client.Response(status: 204, body: <<>>, ..) = received
  Nil
}

pub fn reset_content_response_ends_on_headers_test() -> Nil {
  get_root(fn(_request) {
    text(205, "never sent")
    |> response.set_header("content-length", "99")
  })
  |> expect_reset_content
}

pub fn reset_content_response_skips_streaming_callback_test() -> Nil {
  let streamed = process.new_subject()
  get_root(fn(_request) {
    use writer <- ewe.stream_response(response.new(205))
    process.send(streamed, Nil)
    ewe.finish_chunk(writer, <<"never sent">>)
  })
  |> expect_reset_content

  assert process.receive(streamed, 0) == Error(Nil)
}

fn expect_reset_content(client: client.Client) -> Nil {
  let #(received, client) = client.receive(client)
  let assert frame.Headers(
    stream_id: 1,
    end_stream: True,
    end_headers: True,
    fragment:,
    ..,
  ) = received
  let assert Ok(alpacki.DecodedHeaderBlock(headers: fields, remaining: <<>>, ..)) =
    alpacki.decode_header_block(fragment, client.decoder)

  assert list.key_find(fields, <<":status">>) == Ok(<<"205">>)
  assert list.key_find(fields, <<"content-length">>) == Ok(<<"0">>)
  assert client.is_quiet(client)
}

fn get_root(
  handler: fn(request.Request(ewe.Connection)) -> response.Response(ewe.Body),
) -> client.Client {
  client.serve(handler)
  |> client.handshake([])
  |> client.get(1, "/")
}

// CONNECT and WebSocket sessions ----------------------------------------------

pub fn connect_reaches_the_handler_test() -> Nil {
  let #(received, _client) =
    client.serve(fn(request: request.Request(ewe.Connection)) {
      assert request.method == http.Connect
      text(200, "tunnel to " <> request.host)
    })
    |> client.handshake([])
    |> client.headers(
      1,
      [#(":method", "CONNECT"), #(":authority", "example.com:443")],
      True,
    )
    |> client.response(1)

  let assert client.Response(
    status: 200,
    headers:,
    body: <<"tunnel to example.com">>,
  ) = received
  assert list.key_find(headers, "content-length") == Error(Nil)
}

pub fn protocol_is_refused_when_not_advertised_test() -> Nil {
  let _client =
    connect_test_client_with_options(
      ewe.Http2Options(..ewe.default_http2_options(), websocket: False),
    )
    |> client.headers(
      1,
      [#(":protocol", "websocket"), ..client.request_fields("CONNECT", "/")],
      True,
    )
    |> expect_reset(1, frame.ProtocolError)
  Nil
}

pub fn failed_websocket_init_resets_only_its_stream_test() -> Nil {
  let closed = process.new_subject()

  let handler = fn(req: request.Request(ewe.Connection)) {
    case req.method {
      http.Connect ->
        ewe.websocket(
          request: req,
          on_init: fn(_conn, _selector) { panic as "initialization failed" },
          handler: fn(_conn, _state, _message) { ewe.stop() },
          on_close: fn(_state) { process.send(closed, Nil) },
        )
      _method -> app(req)
    }
  }

  let fields =
    list.append(websocket_request(), [
      #("sec-websocket-extensions", "permessage-deflate"),
    ])
  let client =
    client.serve(handler)
    |> client.handshake([])
    |> client.headers(1, fields, False)

  let #(response, client) = client.response(client, 1)
  let assert client.Reset(_reason) = response
  let #(next, _client) = client.get(client, 3, "/hello") |> client.response(3)
  let assert client.Response(status: 200, body: <<"hello">>, ..) = next
  assert process.receive(closed, 0) == Error(Nil)
}

pub fn websocket_limits_apply_to_extended_connect_test() -> Nil {
  let options =
    ewe.Http2Options(
      ..ewe.default_http2_options(),
      max_websocket_frame_size: 2,
      max_websocket_message_size: 3,
    )
  let port = client.serve_with(websocket_echo, options)
  list.each(
    [
      <<0x81, 0x83, 0:32, "abc">>,
      <<0x01, 0x82, 0:32, "ab", 0x80, 0x82, 0:32, "cd">>,
    ],
    fn(data) {
      let client =
        client.handshake(port, [])
        |> client.headers(1, websocket_request(), False)
      let assert #(frame.Headers(stream_id: 1, end_stream: False, ..), client) =
        client.receive(client)
      let #(echoed, client) =
        client.data(
          client,
          1,
          <<0x01, 0x82, 0:32, "ab", 0x80, 0x81, 0:32, "c">>,
          False,
        )
        |> client.receive
      assert echoed == frame.Data(1, False, <<0x81, 3, "abc">>, 5)
      let #(closed, _client) =
        client.data(client, 1, data, False) |> client.receive
      assert closed == frame.Data(1, True, <<0x88, 2, 1009:16>>, 4)
    },
  )
}

pub fn websocket_over_extended_connect_test() -> Nil {
  let client =
    client.serve(websocket_echo)
    |> client.handshake([])
    |> client.headers(1, websocket_request(), False)

  let #(headers, client) = client.receive(client)
  let assert frame.Headers(stream_id: 1, end_stream: False, ..) = headers

  let #(echoed, client) =
    client.data(client, 1, <<0x81, 0x82, 0:32, "hi">>, False)
    |> client.receive
  assert echoed == frame.Data(1, False, <<0x81, 0x02, "hi">>, 4)

  let #(closed, _client) =
    client.data(client, 1, <<0x88, 0x82, 0:32, 1000:16>>, False)
    |> client.receive
  let assert frame.Data(
    stream_id: 1,
    end_stream: True,
    data: <<0x88, _rest:bits>>,
    ..,
  ) = closed
  Nil
}

pub fn websocket_on_close_runs_after_stream_ends_test() -> Nil {
  let closing = process.new_subject()

  let client =
    client.serve(fn(req: request.Request(ewe.Connection)) {
      ewe.websocket(
        request: req,
        on_init: fn(_conn, selector) { #(Nil, selector) },
        handler: fn(_conn, _state, _message) { ewe.stop() },
        on_close: fn(_state) {
          let release = process.new_subject()
          process.send(closing, release)
          process.receive_forever(release)
        },
      )
    })
    |> client.handshake([])
    |> client.headers(1, websocket_request(), False)

  let #(_headers, client) = client.receive(client)

  let #(ended, _client) =
    client.data(client, 1, <<0x81, 0x82, 0:32, "hi">>, False)
    |> client.receive
  assert ended == frame.Data(1, True, <<>>, 0)

  let assert Ok(release) = process.receive(closing, 1000)
  process.send(release, Nil)
}

fn websocket_request() -> List(#(String, String)) {
  [
    #(":method", "CONNECT"),
    #(":protocol", "websocket"),
    #(":scheme", "http"),
    #(":authority", "localhost"),
    #(":path", "/"),
    #("sec-websocket-version", "13"),
  ]
}

fn websocket_echo(
  req: request.Request(ewe.Connection),
) -> response.Response(ewe.Body) {
  ewe.websocket(
    request: req,
    on_init: fn(_conn, selector) { #(Nil, selector) },
    handler: fn(conn, state, message) {
      case message {
        ewe.TextFrame(text) -> {
          let assert Ok(Nil) = ewe.send_text_frame(conn, text)
          ewe.continue(state)
        }

        ewe.BinaryFrame(_data) | ewe.UserMessage(_message) ->
          ewe.continue(state)
      }
    },
    on_close: fn(_state) { Nil },
  )
}

// Test server and client setup ------------------------------------------------

fn connect_test_client() -> client.Client {
  client.serve(app) |> client.handshake([])
}

fn connect_test_client_with_options(
  options: ewe.Http2Options,
) -> client.Client {
  client.serve_with(app, options) |> client.handshake([])
}

fn app(req: request.Request(ewe.Connection)) -> response.Response(ewe.Body) {
  case request.path_segments(req) {
    ["hello"] -> text(200, "hello")

    ["big", size] -> {
      let assert Ok(size) = int.parse(size)
      response.new(200)
      |> response.set_body(ewe.Bytes(bytes_tree.from_bit_array(filler(size))))
    }

    ["hang"] -> {
      process.sleep_forever()
      text(200, "")
    }

    _path -> text(404, "")
  }
}

fn text(status: Int, body: String) -> response.Response(ewe.Body) {
  response.new(status) |> response.set_body(ewe.Text(body))
}

fn filler(size: Int) -> BitArray {
  string.repeat("x", size) |> bit_array.from_string
}

// Frame helpers ---------------------------------------------------------------

fn await_processed_frames(client: client.Client) -> client.Client {
  let data = <<"body-ack">>
  let #(reply, client) =
    client.send(client, frame.Ping(ack: False, data:))
    |> client.receive_any

  assert reply == frame.Ping(ack: True, data:)
  client
}

fn expect_goaway(client: client.Client, error: frame.ErrorCode) -> Nil {
  let #(received, client) =
    client.skip_until(client, fn(received) {
      case received {
        frame.Goaway(..) -> True
        _frame -> False
      }
    })
  let assert frame.Goaway(error: sent, ..) = received

  assert sent == error
  assert client.is_closed(client)
}

fn expect_reset(
  client: client.Client,
  stream_id: Int,
  error: frame.ErrorCode,
) -> client.Client {
  let #(received, client) = client.receive(client)

  assert received == frame.RstStream(stream_id:, error:)
  client
}

fn expect_data(
  client: client.Client,
  stream_id: Int,
  size: Int,
  end_stream: Bool,
) -> client.Client {
  let #(received, client) = client.receive(client)
  let assert frame.Data(stream_id: id, data:, end_stream: last, ..) = received
  assert id == stream_id
  assert last == end_stream
  assert data == filler(size)
  client
}

fn request_response_headers(
  client: client.Client,
  stream_id: Int,
  path: String,
) -> client.Client {
  let #(received, client) =
    client.get(client, stream_id, path) |> client.receive
  let assert frame.Headers(stream_id: id, end_stream: False, ..) = received
  assert id == stream_id
  client
}

fn receive_response_fields(
  client: client.Client,
  end_stream: Bool,
) -> #(List(#(String, String)), client.Client) {
  let #(received, client) = client.receive(client)
  let assert frame.Headers(
    stream_id: 1,
    end_stream: ended,
    end_headers:,
    fragment:,
    ..,
  ) = received
  assert ended == end_stream
  client.decode_block(client, [fragment], end_headers)
}

fn receive_data_bytes(client: client.Client, remaining: Int) -> client.Client {
  case remaining {
    0 -> client

    _remaining -> {
      let #(received, client) = client.receive(client)
      let assert frame.Data(payload_length:, ..) = received
      receive_data_bytes(client, remaining - payload_length)
    }
  }
}
