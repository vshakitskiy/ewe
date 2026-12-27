import alpacki
import ewe/internal/connection
import ewe/internal/field
import gleam/bytes_tree
import gleam/int
import gleam/list
import gleam/result
import gleam/string

pub type ContentLength {
  Length(Int)
  Unknown
  Omitted
}

pub type ResponsePlan {
  InvalidStatus
  HeadersOnly(ContentLength)
  HeadResponse
  SendBody
}

pub fn response_plan(status: Int, is_head: Bool) -> ResponsePlan {
  case status {
    _status if status < 200 || status > 599 -> InvalidStatus
    204 -> HeadersOnly(Omitted)
    205 -> HeadersOnly(Length(0))
    304 -> HeadersOnly(Unknown)
    _status if is_head -> HeadResponse
    _status -> SendBody
  }
}

pub fn head_length(body: connection.Body) -> ContentLength {
  case body {
    connection.Bytes(tree) -> Length(bytes_tree.byte_size(tree))
    connection.Text(text) -> Length(string.byte_size(text))
    connection.Empty -> Length(0)
    connection.File(connection.OpenFile(length:, ..))
    | connection.File(connection.PendingFile(length:, ..)) -> Length(length)
    connection.Streaming(_streaming)
    | connection.Sse(_sse)
    | connection.Websocket(_websocket) -> Unknown
  }
}

pub fn event_stream_headers(
  headers: List(#(String, String)),
) -> List(#(String, String)) {
  let headers =
    list.filter(headers, fn(header) {
      header.0 != "content-type" && header.0 != "cache-control"
    })

  [
    #("content-type", "text/event-stream"),
    #("cache-control", "no-cache"),
    ..headers
  ]
}

pub fn continue_fields() -> List(alpacki.HeaderField) {
  [response_field(":status", "100")]
}

pub type UnsafeHeader {
  UnsafeHeader(name: String)
}

pub fn response_fields(
  status: Int,
  headers: List(#(String, String)),
  content_length: ContentLength,
  is_connect: Bool,
  date: BitArray,
) -> Result(List(alpacki.HeaderField), UnsafeHeader) {
  let content_length = case is_connect && status >= 200 && status < 300 {
    True -> Omitted
    False -> content_length
  }
  use fields <- result.map(
    list.try_fold(headers, [], fn(fields, header) {
      case header.0, content_length {
        ":" <> _name, _length
        | "connection", _length
        | "keep-alive", _length
        | "proxy-connection", _length
        | "transfer-encoding", _length
        | "upgrade", _length
        | "te", _length
        | "date", _length
        | "content-length", Length(_length)
        | "content-length", Omitted
        -> Ok(fields)

        name, _length -> {
          let name_check = field.find_forbidden_response_byte(name)
          let value_check = field.find_forbidden_response_byte(header.1)

          case name_check, value_check {
            Error(Nil), Error(Nil) ->
              Ok([response_field(name, header.1), ..fields])
            _name, _value -> Error(UnsafeHeader(name))
          }
        }
      }
    }),
  )

  let fields = list.reverse(fields)

  let fields = case content_length {
    Length(length) -> [
      response_field("content-length", int.to_string(length)),
      ..fields
    ]

    Unknown | Omitted -> fields
  }

  [
    response_field(":status", int.to_string(status)),
    alpacki.HeaderField(<<"date">>, date, alpacki.WithIndexing),
    ..fields
  ]
}

fn response_field(name: String, value: String) -> alpacki.HeaderField {
  let indexing = case name {
    ":status"
    | "accept-ranges"
    | "access-control-allow-credentials"
    | "access-control-allow-headers"
    | "access-control-allow-methods"
    | "access-control-allow-origin"
    | "access-control-expose-headers"
    | "access-control-max-age"
    | "allow"
    | "cache-control"
    | "content-encoding"
    | "content-language"
    | "content-security-policy"
    | "content-type"
    | "cross-origin-embedder-policy"
    | "cross-origin-opener-policy"
    | "cross-origin-resource-policy"
    | "link"
    | "location"
    | "permissions-policy"
    | "referrer-policy"
    | "server"
    | "strict-transport-security"
    | "trailer"
    | "vary"
    | "x-content-type-options"
    | "x-frame-options"
    | "x-xss-protection" -> alpacki.WithIndexing
    "set-cookie" -> alpacki.NeverIndexed
    _name -> alpacki.WithoutIndexing
  }

  alpacki.HeaderField(<<name:utf8>>, <<value:utf8>>, indexing)
}
