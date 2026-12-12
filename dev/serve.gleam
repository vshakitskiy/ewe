import ewe
import gleam/bytes_tree
import gleam/erlang/process
import gleam/http
import gleam/http/request
import gleam/http/response
import gleam/option
import gleam/result
import logging

pub fn main() -> Nil {
  logging.configure()
  logging.set_level(logging.Debug)

  let assert Ok(_started) =
    ewe.new(handler: handle_request)
    |> ewe.start

  process.sleep_forever()
}

fn handle_request(
  request: request.Request(ewe.Connection),
) -> response.Response(ewe.Body) {
  case request.method, request.path {
    http.Get, "/hello" ->
      response.new(200)
      |> response.set_body(ewe.Text("Hello, Joe!"))

    http.Post, "/echo" ->
      case ewe.read_body(request, 10_000_000) {
        Ok(req) ->
          response.new(200)
          |> response.set_body(ewe.Bytes(bytes_tree.from_bit_array(req.body)))
        Error(_error) -> response.new(400) |> response.set_body(ewe.Empty)
      }

    http.Post, "/echo/chunked" -> echo_chunked(request, bytes_tree.new())

    // h2spec -h 127.0.0.1 -p 3000 -P /h2spec
    _method, "/h2spec" ->
      case ewe.read_body(request, 1_000_000) {
        Ok(_request) ->
          response.new(200) |> response.set_body(ewe.Text("h2spec"))
        Error(_error) -> response.new(400) |> response.set_body(ewe.Empty)
      }

    http.Get, "/stream" -> {
      use writer <- ewe.stream_response(response.new(200))
      use writer <- result.try(ewe.send_chunk(writer, <<"hello, ">>))
      ewe.finish_chunk(writer, <<"Joe!">>)
    }

    http.Get, "/file/small" -> {
      // head -c 100K /dev/urandom > file_100kb.bin
      let assert Ok(file) =
        ewe.file(
          request.body,
          "./dev/priv/file_100kb.bin",
          offset: option.None,
          limit: option.None,
        )

      response.Response(
        status: 200,
        headers: [#("content-type", "application/octet-stream")],
        body: file,
      )
    }

    http.Get, "/file/big" -> {
      // head -c 1G /dev/urandom > file_1gb.bin
      let assert Ok(file) =
        ewe.file(
          request.body,
          "./dev/priv/file_1gb.bin",
          offset: option.None,
          limit: option.None,
        )

      response.Response(
        status: 200,
        headers: [#("content-type", "application/octet-stream")],
        body: file,
      )
    }

    _method, _path ->
      response.new(404)
      |> response.set_body(ewe.Empty)
  }
}

fn echo_chunked(
  request: request.Request(ewe.Connection),
  acc: bytes_tree.BytesTree,
) -> response.Response(ewe.Body) {
  let body_read =
    echo ewe.read_body_chunk(request, max_chunk_bytes: 4096, limit: 10_000_000)

  case body_read {
    Ok(ewe.Chunk(data, request)) ->
      echo_chunked(request, bytes_tree.append(acc, data))
    Ok(ewe.Done(_request)) ->
      response.new(200) |> response.set_body(ewe.Bytes(acc))
    Error(_error) -> response.new(400) |> response.set_body(ewe.Empty)
  }
}
