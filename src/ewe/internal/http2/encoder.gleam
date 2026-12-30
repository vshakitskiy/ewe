import alpacki
import ewe/internal/connection
import ewe/internal/field
import gleam/bytes_tree
import gleam/int
import gleam/list
import gleam/result
import gleam/string

// Response planning -----------------------------------------------------------

pub type ContentLengthPolicy {
  SetLength(Int)
  PreserveLength
  OmitLength
}

pub type ResponsePlan {
  InvalidStatus
  HeadersOnly(ContentLengthPolicy)
  HeadResponse
  SendBody
}

pub fn response_plan(status: Int, is_head: Bool) -> ResponsePlan {
  case status {
    _status if status < 200 || status > 599 -> InvalidStatus
    204 -> HeadersOnly(OmitLength)
    205 -> HeadersOnly(SetLength(0))
    304 -> HeadersOnly(PreserveLength)
    _status if is_head -> HeadResponse
    _status -> SendBody
  }
}

pub fn head_length(body: connection.Body) -> ContentLengthPolicy {
  case body {
    connection.Bytes(tree) -> SetLength(bytes_tree.byte_size(tree))
    connection.Text(text) -> SetLength(string.code_unit_size(text))
    connection.Empty -> SetLength(0)
    connection.File(connection.OpenFile(length:, ..))
    | connection.File(connection.PendingFile(length:, ..)) -> SetLength(length)
    connection.Streaming(_streaming)
    | connection.Sse(_sse)
    | connection.Websocket(_websocket) -> PreserveLength
  }
}

// Response fields -------------------------------------------------------------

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
  content_length: ContentLengthPolicy,
  is_connect: Bool,
  date: BitArray,
) -> Result(List(alpacki.HeaderField), UnsafeHeader) {
  let content_length = case is_connect && status >= 200 && status < 300 {
    True -> OmitLength
    False -> content_length
  }

  use fields <- result.map(
    list.try_fold(headers, [], fn(fields, header) {
      let #(name, value) = header

      case name, content_length {
        ":" <> _name, _length
        | "connection", _length
        | "keep-alive", _length
        | "proxy-connection", _length
        | "transfer-encoding", _length
        | "upgrade", _length
        | "te", _length
        | "date", _length
        | "content-length", SetLength(_length)
        | "content-length", OmitLength
        -> Ok(fields)

        _name, _length -> {
          let name_check = field.find_forbidden_response_byte(name)
          let value_check = field.find_forbidden_response_byte(value)

          case name_check, value_check {
            Error(Nil), Error(Nil) ->
              Ok([response_field(name, value), ..fields])
            _name, _value -> Error(UnsafeHeader(name))
          }
        }
      }
    }),
  )

  let fields = list.reverse(fields)

  let fields = case content_length {
    SetLength(length) -> [
      response_field("content-length", int.to_string(length)),
      ..fields
    ]

    PreserveLength | OmitLength -> fields
  }

  [
    response_field(":status", int.to_string(status)),
    alpacki.HeaderField(<<"date">>, date, alpacki.WithIndexing),
    ..fields
  ]
}

pub fn trailer_fields(
  trailers: List(#(String, String)),
) -> List(alpacki.HeaderField) {
  list.map(trailers, fn(trailer) { response_field(trailer.0, trailer.1) })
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
