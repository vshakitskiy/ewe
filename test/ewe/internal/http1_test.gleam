import ewe
import ewe/internal/socket
import gleam/bit_array
import gleam/erlang/atom
import gleam/erlang/process
import gleam/http/request
import gleam/http/response
import gleam/list
import gleam/otp/actor
import gleam/result
import gleam/string

// Request rejection -----------------------------------------------------------

const next = "GET /next HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n"

pub fn fatal_head_errors_close_before_dispatch_test() -> Nil {
  let dispatched = process.new_subject()

  let port =
    ewe.new(fn(req) {
      process.send(dispatched, req.path)
      response.new(200) |> response.set_body(ewe.Empty)
    })
    |> serve

  list.each(
    [
      #("Host: a b", "400"),
      #("Host: a\r\nTransfer-Encoding: chunked, gzip", "400"),
      #("Host: a\r\nTransfer-Encoding: gzip, chunked", "501"),
      #("Host: a\r\nContent-Length: x", "400"),
      #("Host: a\r\nContent-Length: 0\r\nTransfer-Encoding: chunked", "400"),
    ],
    fn(fixture) {
      let #(fields, status) = fixture

      let assert Ok(socket) = socket.connect(port)
      let assert Ok(Nil) =
        socket.send(socket, <<
          "GET / HTTP/1.1\r\n",
          fields:utf8,
          "\r\n\r\n",
          next:utf8,
        >>)

      let wire = receive_to_eof(socket, <<>>)

      assert string.starts_with(wire, "HTTP/1.1 " <> status <> " ")
        as {
          "Unexpected response status for fields: " <> string.inspect(fields)
        }
    },
  )

  assert process.receive(dispatched, 0) == Error(Nil)
}

pub fn request_line_limit_returns_414_test() -> Nil {
  let options =
    ewe.Http1Options(..ewe.default_http1_options(), max_request_line: 24)

  let port =
    ewe.new(fn(_request) { panic as "overlong request reached the handler" })
    |> ewe.with_http1(options)
    |> serve

  let assert Ok(socket) = socket.connect(port)
  let assert Ok(Nil) =
    socket.send(socket, <<
      "GET /long-request-target HTTP/1.1\r\nHost: a\r\n\r\n",
    >>)

  assert string.starts_with(receive_to_eof(socket, <<>>), "HTTP/1.1 414")
}

// Request body reads ----------------------------------------------------------

pub fn truncated_fixed_and_chunked_bodies_return_invalid_body_test() -> Nil {
  let #(port, outcome) = serve_body_reader(1024)

  list.each(
    [
      #("Content-Length: 3", "ab"),
      #("Transfer-Encoding: chunked", "3\r\nab"),
    ],
    fn(fixture) {
      let #(framing, partial_body) = fixture

      let assert Ok(socket) = socket.connect(port)

      let assert Ok(Nil) =
        socket.send(socket, <<
          "POST / HTTP/1.1\r\nHost: a\r\n", framing:utf8, "\r\n\r\n",
          partial_body:utf8,
        >>)
      shutdown_write(socket)

      let result = process.receive(outcome, 2000)
      let _response = receive_to_eof(socket, <<>>)

      assert result == Ok(Error(ewe.InvalidBody))
    },
  )
}

pub fn malformed_chunk_extension_returns_invalid_body_and_400_test() -> Nil {
  let #(port, outcome) = serve_body_reader(1024)
  let assert Ok(socket) = socket.connect(port)

  let assert Ok(Nil) =
    socket.send(socket, <<
      "POST / HTTP/1.1\r\nHost: a\r\nTransfer-Encoding: chunked\r\n\r\n",
      "1;=\r\na\r\n0\r\n\r\n",
    >>)

  let wire = receive_to_eof(socket, <<>>)

  assert process.receive(outcome, 2000) == Ok(Error(ewe.InvalidBody))
  assert string.starts_with(wire, "HTTP/1.1 400 ")
}

pub fn declared_body_above_the_read_limit_returns_body_too_large_test() -> Nil {
  let #(port, outcome) = serve_body_reader(2)
  let assert Ok(socket) = socket.connect(port)

  let assert Ok(Nil) =
    socket.send(socket, <<
      "POST / HTTP/1.1\r\n",
      "Host: a\r\n",
      "Content-Length: 3\r\n",
      "Connection: close\r\n",
      "\r\n",
      "abc",
    >>)

  let wire = receive_to_eof(socket, <<>>)

  assert process.receive(outcome, 2000) == Ok(Error(ewe.BodyTooLarge))
  assert string.starts_with(wire, "HTTP/1.1 413 ")
}

fn serve_body_reader(
  limit: Int,
) -> #(Int, process.Subject(Result(Nil, ewe.BodyError))) {
  let outcome = process.new_subject()

  let port =
    ewe.new(fn(req) {
      let read = ewe.read_body(req, limit:)
      process.send(outcome, result.replace(read, Nil))

      let status = case read {
        Ok(_request) -> 200
        Error(ewe.InvalidBody) -> 400
        Error(ewe.BodyTooLarge) -> 413
      }

      response.new(status) |> response.set_body(ewe.Empty)
    })
    |> serve

  #(port, outcome)
}

pub fn continue_is_sent_before_reading_the_delayed_body_test() -> Nil {
  let port = ewe.new(body_handler) |> serve

  list.each(
    [
      "Expect: 100-continue",
      "Expect: extension=\"one,two\", 100-Continue",
      "Expect: 100-continue\r\nExpect: extension",
    ],
    fn(expectation) {
      let assert Ok(socket) = socket.connect(port)
      let assert Ok(Nil) =
        socket.send(socket, <<
          "POST /read HTTP/1.1\r\nHost: a\r\nContent-Length: 3\r\n",
          expectation:utf8, "\r\n\r\n",
        >>)

      read_prefix(socket, <<"HTTP/1.1 100 Continue\r\n\r\n">>, <<>>)

      let assert Ok(Nil) = socket.send(socket, <<"abc", next:utf8>>)

      let wire = receive_to_eof(socket, <<>>)

      assert string.contains(wire, "read:abcHTTP/1.1 200")
      assert string.ends_with(wire, "/next")
    },
  )
}

pub fn chunked_body_reads_append_trailers_after_original_headers_test() -> Nil {
  let port =
    ewe.new(fn(req) {
      let trailers = [#("x-original", "trailer"), #("x-tail", "done")]
      assert request.get_header(req, "x-tail") == Error(Nil)

      let headers = case req.path {
        "/all" -> {
          let assert Ok(read) = ewe.read_body(req, limit: 3)
          assert read.body == <<"abc">>

          read.headers
        }

        _path -> {
          let assert Ok(ewe.Chunk(<<"abc">>, remaining)) =
            ewe.read_body_chunk(req, max_chunk_bytes: 3, limit: 3)
          let assert Ok(ewe.Done(done)) =
            ewe.read_body_chunk(remaining, max_chunk_bytes: 3, limit: 3)

          done.headers
        }
      }

      assert headers == list.append(req.headers, trailers)

      response.new(200) |> response.set_body(ewe.Text("done"))
    })
    |> serve

  list.each(["/all", "/chunks"], fn(path) {
    let assert Ok(socket) = socket.connect(port)
    let assert Ok(Nil) =
      socket.send(socket, <<
        "POST ", path:utf8, " HTTP/1.1\r\nHost: a\r\nConnection: close\r\n",
        "Transfer-Encoding: chunked\r\nX-Original: head\r\n\r\n",
        "3\r\nabc\r\n0\r\nX-Original: trailer\r\nX-Tail: done\r\n\r\n",
      >>)

    let wire = receive_to_eof(socket, <<>>)

    assert string.starts_with(wire, "HTTP/1.1 200")
    assert string.ends_with(wire, "\r\n\r\ndone")
  })
}

// Connection reuse and pipelining ---------------------------------------------

pub fn pipelined_requests_remain_aligned_after_reading_or_streaming_a_body_test() -> Nil {
  let port = ewe.new(body_handler) |> serve

  list.each(
    [
      #("GET /ignore", "", "", "/ignore"),
      #("GET /stream", "", "", "2\r\nok\r\n0\r\n\r\n"),
      #("POST /partial", "Content-Length: 3\r\n", "abc", "bc"),
      #("GET /read", "", "", "read:"),
      #("POST /read", "Content-Length: 0\r\n", "", "read:"),
      #("POST /read", "Content-Length: 3\r\n", "abc", "read:abc"),
      #(
        "POST /read",
        "Transfer-Encoding: chunked\r\n",
        "3 ; x = \"a;b\"\r\nabc\r\n0\r\nx-tail: done\r\n\r\n",
        "read:abc",
      ),
    ],
    fn(fixture) {
      let #(line, fields, body, expected) = fixture

      let assert Ok(socket) = socket.connect(port)
      let assert Ok(Nil) =
        socket.send(socket, <<
          line:utf8,
          " HTTP/1.1\r\nHost: a\r\n",
          fields:utf8,
          "\r\n",
          body:utf8,
          next:utf8,
        >>)

      let wire = receive_to_eof(socket, <<>>)

      assert string.contains(wire, "\r\n\r\n" <> expected <> "HTTP/1.1 200")
      assert string.ends_with(wire, "\r\n\r\n/next")
    },
  )
}

pub fn connection_close_skips_buffered_request_test() -> Nil {
  let dispatched = process.new_subject()

  let port =
    ewe.new(fn(req) {
      process.send(dispatched, req.path)

      response.new(200) |> response.set_body(ewe.Text(req.path))
    })
    |> serve

  let assert Ok(socket) = socket.connect(port)
  let assert Ok(Nil) =
    socket.send(socket, <<
      "GET /close HTTP/1.1\r\nHost: a\r\nConnection: close\r\n\r\n",
      next:utf8,
    >>)

  let wire = receive_to_eof(socket, <<>>)

  assert string.starts_with(wire, "HTTP/1.1 200")
  assert string.ends_with(wire, "\r\n\r\n/close")
  assert process.receive(dispatched, 0) == Ok("/close")
  assert process.receive(dispatched, 0) == Error(Nil)
}

pub fn auto_drain_limit_after_partial_read_test() -> Nil {
  let options =
    ewe.Http1Options(..ewe.default_http1_options(), auto_drain_limit: 2)

  let port =
    ewe.new(fn(req) {
      case req.path {
        "/" -> {
          let assert Ok(ewe.Chunk(<<"a">>, _rest)) =
            ewe.read_body_chunk(req, 1, 10)
          Nil
        }
        _path -> Nil
      }

      response.new(200) |> response.set_body(ewe.Text(req.path))
    })
    |> ewe.with_http1(options)
    |> serve

  list.each(
    [
      #("Content-Length: 4\r\n\r\nabcd", False),
      #("Transfer-Encoding: chunked\r\n\r\n4\r\nabcd\r\n0\r\n\r\n", False),
      #(
        "Transfer-Encoding: chunked\r\n\r\n1\r\na\r\n3\r\nbcd\r\n0\r\n\r\n",
        False,
      ),
      #("Transfer-Encoding: chunked\r\n\r\n3\r\nabc\r\n0\r\n\r\n", True),
    ],
    fn(fixture) {
      let #(body, reused) = fixture

      let assert Ok(client) = socket.connect(port)
      let assert Ok(Nil) =
        socket.send(client, <<
          "POST / HTTP/1.1\r\nHost: a\r\n",
          body:utf8,
          next:utf8,
        >>)

      let wire = receive_to_eof(client, <<>>)

      assert string.starts_with(wire, "HTTP/1.1 200")
      assert string.ends_with(wire, "/next") == reused
    },
  )
}

pub fn reset_content_keeps_the_next_response_aligned_test() -> Nil {
  let port =
    ewe.new(fn(req) {
      case req.path {
        "/reset" ->
          response.new(205) |> response.set_body(ewe.Text("discard this"))
        _path -> response.new(200) |> response.set_body(ewe.Text("next"))
      }
    })
    |> serve

  let assert Ok(socket) = socket.connect(port)
  let assert Ok(Nil) =
    socket.send(socket, <<
      "GET /reset HTTP/1.1\r\nHost: a\r\n\r\n",
      next:utf8,
    >>)

  let wire = receive_to_eof(socket, <<>>)

  assert string.starts_with(wire, "HTTP/1.1 205")
  assert string.contains(wire, "content-length: 0\r\n")
  assert string.contains(wire, "\r\n\r\nHTTP/1.1 200")
  assert string.ends_with(wire, "\r\n\r\nnext")
}

pub fn sse_completion_restores_passive_reads_for_pipelined_bodies_test() -> Nil {
  let reading = process.new_subject()

  let port =
    ewe.new(fn(req) {
      case req.path {
        "/events" ->
          response.new(200)
          |> ewe.sse(
            on_init: fn(_conn, selector) {
              let stop = process.new_subject()
              process.send(stop, Nil)
              #(Nil, process.select(selector, stop))
            },
            handler: fn(_conn, _state, _stop) { ewe.stop() },
            on_close: fn(_state) { Nil },
          )
        _path -> {
          process.send(reading, Nil)
          body_handler(req)
        }
      }
    })
    |> serve

  let assert Ok(socket) = socket.connect(port)
  let assert Ok(Nil) =
    socket.send(socket, <<
      "GET /events HTTP/1.1\r\nHost: a\r\n\r\n",
      "POST /read HTTP/1.1\r\n",
      "Host: a\r\n",
      "Content-Length: 3\r\n",
      "Connection: close\r\n",
      "\r\n",
      "a",
    >>)

  let assert Ok(Nil) = process.receive(reading, 2000)
  let assert Ok(Nil) = socket.send(socket, <<"bc">>)

  let wire = receive_to_eof(socket, <<>>)

  assert string.contains(wire, "\r\n0\r\n\r\nHTTP/1.1 200")
  assert string.ends_with(wire, "read:abc")
}

pub fn http10_stream_closes_even_with_keep_alive_test() -> Nil {
  let port = ewe.new(body_handler) |> serve

  let assert Ok(client) = socket.connect(port)
  let assert Ok(Nil) =
    socket.send(client, <<
      "GET /stream HTTP/1.0\r\nConnection: keep-alive\r\n\r\n", next:utf8,
    >>)

  let wire = receive_to_eof(client, <<>>)

  assert string.contains(wire, "connection: close\r\n")
  assert !string.contains(wire, "transfer-encoding:")
  assert string.ends_with(wire, "\r\n\r\nok")
}

// Idle timeout ----------------------------------------------------------------

pub fn queued_request_precedes_its_idle_timeout_test() -> Nil {
  let owner = process.new_subject()
  let options =
    ewe.Http1Options(..ewe.default_http1_options(), idle_timeout: 400)

  let port =
    ewe.new(fn(req) {
      case req.path {
        "/" -> {
          process.send(owner, process.self())
          process.sleep(200)
        }
        _path -> Nil
      }

      response.new(200) |> response.set_body(ewe.Text(req.path))
    })
    |> ewe.with_http1(options)
    |> serve

  let assert Ok(client) = socket.connect(port)
  let assert Ok(Nil) =
    socket.send(client, <<"GET / HTTP/1.1\r\nHost: a\r\n\r\n">>)

  let assert Ok(pid) = process.receive(owner, 1000)
  let assert Ok(_response) = socket.receive_bytes(client, 1000)

  // Queue the next request between the original and renewed idle deadlines.
  let _status = suspend(pid)
  process.sleep(260)
  let sent = socket.send(client, <<next:utf8>>)
  process.sleep(210)
  let _status = resume(pid)

  let assert Ok(Nil) = sent
  assert string.ends_with(receive_to_eof(client, <<>>), "/next")

  let assert Ok(idle) = socket.connect(port)
  let assert Ok(Nil) = socket.send(idle, <<"GET / HTTP/1.1\r\n">>)
  assert socket.receive_bytes(idle, 1200) == Error(socket.Closed)
}

@external(erlang, "sys", "suspend")
fn suspend(pid: process.Pid) -> atom.Atom

@external(erlang, "sys", "resume")
fn resume(pid: process.Pid) -> atom.Atom

// Response headers and trailers -----------------------------------------------

pub fn reserved_response_fields_are_generated_by_the_server_test() -> Nil {
  let port = ewe.new(body_handler) |> serve

  let assert Ok(socket) = socket.connect(port)
  let assert Ok(Nil) =
    socket.send(socket, <<"GET /reserved HTTP/1.1\r\nHost: a\r\n\r\n">>)

  let wire = receive_to_eof(socket, <<>>) |> string.lowercase

  let content_lengths =
    string.split(wire, "\r\n")
    |> list.filter(string.starts_with(_, "content-length:"))

  assert content_lengths == ["content-length: 4"]
  assert string.contains(wire, "connection: close\r\n")
  assert !string.contains(wire, "transfer-encoding:")
  assert !string.contains(wire, "yesterday")
}

pub fn chunked_trailers_preserve_the_next_response_test() -> Nil {
  let port =
    ewe.new(fn(req) {
      case req.path {
        "/trailers" -> {
          let response =
            response.new(200) |> response.set_header("trailer", "x-result")

          use writer <- ewe.stream_response(response)
          use writer <- result.try(ewe.send_chunk(writer, <<"ok">>))

          ewe.finish_with_trailers(writer, [
            #("X-Result", "one"),
            #("Content-Length", "3"),
            #("Transfer-Encoding", "chunked"),
            #("x-result", "two"),
          ])
        }
        _path -> body_handler(req)
      }
    })
    |> serve

  let assert Ok(client) = socket.connect(port)
  let assert Ok(Nil) =
    socket.send(client, <<
      "GET /trailers HTTP/1.1\r\n",
      "Host: a\r\n",
      "TE: trailers\r\n",
      "Connection: TE\r\n",
      "\r\n",
      next:utf8,
    >>)

  let wire = receive_to_eof(client, <<>>)

  assert string.contains(wire, "trailer: x-result\r\n")
  assert string.contains(
    wire,
    "\r\n\r\n2\r\nok\r\n0\r\nX-Result: one\r\nx-result: two\r\n\r\nHTTP/1.1 200",
  )
  assert string.ends_with(wire, "\r\n\r\n/next")
}

pub fn unsafe_trailers_close_the_connection_test() -> Nil {
  let finished = process.new_subject()

  list.each(
    [#("x-bad\r", "a"), #("x-test", "a\nx: b"), #("x-test", "a\u{0000}b")],
    fn(field) {
      let port =
        ewe.new(fn(_req) {
          use writer <- ewe.stream_response(response.new(200))
          let sent =
            ewe.finish_with_trailers(writer, [#("x-first", "value"), field])
          process.send(finished, sent)

          sent
        })
        |> serve

      let assert Ok(client) = socket.connect(port)
      let assert Ok(Nil) = socket.send(client, <<next:utf8>>)

      let wire = receive_to_eof(client, <<>>)

      assert process.receive(finished, 1000) == Ok(Error(ewe.ConnectionClosed))
      assert string.ends_with(wire, "\r\n\r\n")
      assert !string.contains(wire, "x-first")
      assert !string.contains(wire, "\r\n0\r\n")
    },
  )
}

pub fn http10_finishes_without_sending_trailers_test() -> Nil {
  let port =
    ewe.new(fn(_req) {
      use writer <- ewe.stream_response(response.new(200))
      use writer <- result.try(ewe.send_chunk(writer, <<"done">>))

      ewe.finish_with_trailers(writer, [#("x-result", "ok")])
    })
    |> serve

  let assert Ok(client) = socket.connect(port)
  let assert Ok(Nil) = socket.send(client, <<"GET / HTTP/1.0\r\n\r\n">>)

  assert string.ends_with(receive_to_eof(client, <<>>), "\r\n\r\ndone")
}

// CONNECT and WebSocket upgrades ----------------------------------------------

pub fn successful_connect_requires_tunnel_support_test() -> Nil {
  let port =
    ewe.new(fn(req) {
      let status = case req.host {
        "refused.example" -> 403
        _host -> 200
      }

      response.new(status) |> response.set_body(ewe.Text("handler response"))
    })
    |> serve

  list.each(
    [#("tunnel.example", "501", False), #("refused.example", "403", True)],
    fn(fixture) {
      let #(host, status, keeps_body) = fixture

      let assert Ok(socket) = socket.connect(port)
      let assert Ok(Nil) =
        socket.send(socket, <<
          "CONNECT ", host:utf8, ":443 HTTP/1.1\r\nHost: ", host:utf8,
          ":443\r\nConnection: close\r\n\r\n",
        >>)

      let wire = receive_to_eof(socket, <<>>)

      assert string.starts_with(wire, "HTTP/1.1 " <> status)
      assert string.ends_with(wire, "handler response") == keeps_body
    },
  )
}

pub fn websocket_upgrade_requires_http11_and_one_valid_key_test() -> Nil {
  let port = ewe.new(body_handler) |> serve
  let key = "dGhlIHNhbXBsZSBub25jZQ=="

  list.each(
    [
      #("1.0", key),
      #("1.1", "YQ=="),
      #("1.1", "dGhlIHNhbXBsZSBub25jZQ"),
      #("1.1", "!GhlIHNhbXBsZSBub25jZQ=="),
      #("1.1", key <> "\r\nSec-WebSocket-Key: " <> key),
    ],
    fn(fixture) {
      let #(version, value) = fixture

      let assert Ok(socket) = socket.connect(port)
      let assert Ok(Nil) =
        socket.send(socket, <<
          "GET /upgrade HTTP/", version:utf8, "\r\n", "Host: localhost\r\n",
          "Connection: Upgrade, close\r\n", "Upgrade: websocket\r\n",
          "Sec-WebSocket-Key: ", value:utf8,
          "\r\nSec-WebSocket-Version: 13\r\n\r\n",
        >>)

      let wire = receive_to_eof(socket, <<>>)

      assert string.starts_with(wire, "HTTP/1.1 400")
    },
  )
}

pub fn websocket_upgrade_without_a_request_body_returns_101_test() -> Nil {
  let port = ewe.new(body_handler) |> serve
  let socket = upgrade_websocket(port)
  shutdown_write(socket)
}

pub fn websocket_limits_close_oversized_frames_and_messages_test() -> Nil {
  let options =
    ewe.Http1Options(
      ..ewe.default_http1_options(),
      max_websocket_frame_size: 2,
      max_websocket_message_size: 3,
    )

  let port =
    ewe.new(body_handler)
    |> ewe.with_http1(options)
    |> serve

  list.each(
    [
      <<0x81, 0x83, 0:32, "abc">>,
      <<0x01, 0x82, 0:32, "ab", 0x80, 0x82, 0:32, "cd">>,
    ],
    fn(data) {
      let client = upgrade_websocket(port)
      let assert Ok(Nil) = socket.send(client, data)
      read_prefix(client, <<0x88, 2, 1009:16>>, <<>>)
      socket.close(client)
    },
  )
}

fn upgrade_websocket(port: Int) -> socket.Socket {
  let assert Ok(socket) = socket.connect(port)
  let assert Ok(Nil) =
    socket.send(socket, <<
      "GET /upgrade HTTP/1.1\r\n",
      "Host: localhost\r\n",
      "Connection: Upgrade\r\n",
      "Upgrade: websocket\r\n",
      "Sec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\n",
      "Sec-WebSocket-Version: 13\r\n",
      "\r\n",
    >>)

  let head = read_upgrade_response(socket, <<>>)
  assert string.starts_with(head, "HTTP/1.1 101 Switching Protocols\r\n")

  socket
}

fn read_upgrade_response(socket: socket.Socket, acc: BitArray) -> String {
  let assert Ok(data) = socket.receive_bytes(socket, 2000)
  let buffer = bit_array.append(acc, data)
  let assert Ok(head) = bit_array.to_string(buffer)

  case string.ends_with(head, "\r\n\r\n") {
    True -> head
    False -> read_upgrade_response(socket, buffer)
  }
}

// Test server -----------------------------------------------------------------

fn body_handler(
  req: request.Request(ewe.Connection),
) -> response.Response(ewe.Body) {
  case req.path {
    "/read" ->
      case ewe.read_body(req, limit: 1024) {
        Ok(read) -> {
          let assert Ok(body) = bit_array.to_string(read.body)
          response.new(200) |> response.set_body(ewe.Text("read:" <> body))
        }

        Error(_error) -> response.new(400) |> response.set_body(ewe.Empty)
      }

    "/stream" ->
      response.new(200)
      |> ewe.stream_response(fn(writer) { ewe.finish_chunk(writer, <<"ok">>) })

    "/upgrade" ->
      ewe.websocket(
        request: req,
        on_init: fn(_conn, selector) { #(Nil, selector) },
        handler: fn(_conn, state, _message) { ewe.continue(state) },
        on_close: fn(_state) { Nil },
      )

    "/partial" -> {
      let assert Ok(ewe.Chunk(<<"a">>, rest)) =
        ewe.read_body_chunk(req, max_chunk_bytes: 1, limit: 3)
      let assert Ok(read) = ewe.read_body(rest, limit: 3)
      let assert Ok(text) = bit_array.to_string(read.body)

      response.new(200) |> response.set_body(ewe.Text(text))
    }

    "/reserved" ->
      response.Response(
        status: 200,
        headers: [
          #("Content-Length", "999"),
          #("Transfer-Encoding", "chunked"),
          #("CoNNection", "close"),
          #("Date", "yesterday"),
        ],
        body: ewe.Text("done"),
      )

    path -> response.new(200) |> response.set_body(ewe.Text(path))
  }
}

fn serve(builder: ewe.Builder) -> Int {
  let assert Ok(actor.Started(data: ewe.TcpSocketAddress(port:, ..), ..)) =
    builder |> ewe.listening_random |> ewe.quiet |> ewe.start

  port
}

// Socket reads and shutdown ---------------------------------------------------

fn read_prefix(socket: socket.Socket, prefix: BitArray, acc: BitArray) -> Nil {
  case bit_array.byte_size(acc) >= bit_array.byte_size(prefix) {
    True -> {
      assert bit_array.starts_with(acc, prefix)
    }

    False -> {
      let assert Ok(data) = socket.receive_bytes(socket, 2000)

      read_prefix(socket, prefix, bit_array.append(acc, data))
    }
  }
}

fn receive_to_eof(socket: socket.Socket, acc: BitArray) -> String {
  case socket.receive_bytes(socket, 2000) {
    Ok(bytes) -> receive_to_eof(socket, bit_array.append(acc, bytes))

    Error(socket.Closed) -> {
      let assert Ok(text) = bit_array.to_string(acc)
      text
    }

    Error(socket.Timeout) -> panic as "connection stayed open"
    Error(socket.UnexpectedSocketError) -> panic as "socket receive failed"
  }
}

@external(erlang, "ewe_test_ffi", "shutdown_write")
fn shutdown_write(socket: socket.Socket) -> Nil
