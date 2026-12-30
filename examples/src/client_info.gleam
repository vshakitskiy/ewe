import ewe
import gleam/erlang/process
import gleam/http
import gleam/http/request
import gleam/http/response
import gleam/int
import logging

pub fn main() {
  logging.configure()
  logging.set_level(logging.Info)

  // This will be a server that logs the client address.
  let assert Ok(_) =
    ewe.new(handler: handle_request)
    |> ewe.bind(to: "0.0.0.0")
    |> ewe.listening(on: 8080)
    |> ewe.start

  process.sleep_forever()
}

fn handle_request(
  request: request.Request(ewe.Connection),
) -> response.Response(ewe.Body) {
  // The request body is the Connection that is used to get the client's
  // address.
  let client = describe_client(request.body)

  logging.log(
    logging.Info,
    http.method_to_string(request.method)
      <> " "
      <> request.path
      <> " "
      <> client,
  )

  response.new(200)
  |> response.set_header("content-type", "text/plain; charset=utf-8")
  |> response.set_body(ewe.Text(client <> "\n"))
}

// Behind a proxy there will be the proxy's address instead! Proxies put the
// actual address in headers like `x-forwarded-for`.
//
// See https://developer.mozilla.org/en-US/docs/Web/HTTP/Reference/Headers/X-Forwarded-For
fn describe_client(connection: ewe.Connection) -> String {
  case ewe.get_client_info(connection) {
    ewe.TcpSocketAddress(ip_address:, port:) -> {
      let host = case ip_address {
        ewe.IpV6(..) -> "[" <> ewe.ip_address_to_string(ip_address) <> "]"
        ewe.IpV4(..) -> ewe.ip_address_to_string(ip_address)
      }

      host <> ":" <> int.to_string(port)
    }

    // A unix socket client is usually unnamed, so mostly we will receive the
    // no path case.
    ewe.UnixSocketAddress(path: "") -> "unix socket"
    ewe.UnixSocketAddress(path:) -> "unix:" <> path
  }
}
