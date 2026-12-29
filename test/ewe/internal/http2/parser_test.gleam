import ewe/internal/http2/parser
import gleam/bit_array
import gleam/http
import gleam/http/request
import gleam/list
import gleam/option.{None, Some}
import gleam/result

// Request method, scheme and target -------------------------------------------

pub fn request_fields_build_a_request_with_path_and_query_test() -> Nil {
  assert build(list.append(get("/a/b?x=1"), [#("accept", "*/*")]))
    == Ok(parser.DecodedRequest(
      request: request.Request(
        method: http.Get,
        headers: [#("accept", "*/*")],
        body: Nil,
        scheme: http.Https,
        host: "example.com",
        port: None,
        path: "/a/b",
        query: Some("x=1"),
      ),
      content_length: None,
      protocol: None,
    ))
}

pub fn method_that_is_not_a_token_is_malformed_test() -> Nil {
  let request_fields = [
    #(":method", "GE T"),
    #(":scheme", "https"),
    #(":authority", "example.com"),
    #(":path", "/"),
  ]

  assert build(request_fields) == Error(parser.InvalidMethod)
}

pub fn unsupported_scheme_is_malformed_test() -> Nil {
  let request_fields = [
    #(":method", "GET"),
    #(":scheme", "ftp"),
    #(":authority", "example.com"),
    #(":path", "/"),
  ]

  assert build(request_fields) == Error(parser.UnsupportedScheme)
}

pub fn path_must_be_origin_form_test() -> Nil {
  assert build(get("relative")) == Error(parser.InvalidPath)
  assert build(get("*")) == Error(parser.InvalidPath)
}

pub fn asterisk_path_for_options_test() -> Nil {
  let assert Ok(parser.DecodedRequest(request:, ..)) =
    build([
      #(":method", "OPTIONS"),
      #(":scheme", "https"),
      #(":authority", "example.com"),
      #(":path", "*"),
    ])

  assert request.path == "*"
}

pub fn path_and_query_reject_invalid_target_bytes_test() -> Nil {
  list.each(["/a b", "/a#b", "/a?b#c", "/a?b c", "/a\tq", "/a\u{7f}"], fn(path) {
    assert build(get(path)) == Error(parser.InvalidPath)
  })

  assert build(get("/a%20b?q=%23")) |> result.is_ok

  let request_fields = [
    #(":method", "OPTIONS"),
    #(":scheme", "https"),
    #(":authority", "example.com"),
    #(":path", "*?q"),
  ]

  assert build(request_fields) == Error(parser.InvalidPath)
}

// Authority and Host ----------------------------------------------------------

pub fn ipv6_authority_test() -> Nil {
  let assert Ok(parser.DecodedRequest(request:, ..)) =
    build([
      #(":method", "GET"),
      #(":scheme", "https"),
      #(":authority", "[2001:db8::1]:8443"),
      #(":path", "/"),
    ])

  assert request.host == "[2001:db8::1]"
  assert request.port == Some(8443)
}

pub fn host_field_without_authority_test() -> Nil {
  let assert Ok(parser.DecodedRequest(request:, ..)) =
    build([
      #(":method", "GET"),
      #(":scheme", "https"),
      #(":path", "/"),
      #("host", "example.com"),
    ])

  assert request.host == "example.com"
}

pub fn host_and_authority_must_agree_test() -> Nil {
  let matching = list.append(get("/"), [#("host", "EXAMPLE.com:443")])
  let conflicting = list.append(get("/"), [#("host", "example.com:80")])

  assert result.is_ok(build(matching))
  assert build(conflicting) == Error(parser.InvalidAuthority)
}

pub fn duplicate_host_is_malformed_test() -> Nil {
  let request_fields = [
    #(":method", "GET"),
    #(":scheme", "https"),
    #(":path", "/"),
    #("host", "example.com"),
    #("host", "other.com"),
  ]

  assert build(request_fields) == Error(parser.InvalidAuthority)
}

pub fn missing_authority_and_host_is_malformed_test() -> Nil {
  assert build([#(":method", "GET"), #(":scheme", "https"), #(":path", "/")])
    == Error(parser.InvalidAuthority)
}

pub fn invalid_uri_hosts_are_rejected_test() -> Nil {
  list.each(["a b", "a/b", "[bad]", "a%zz"], fn(host) {
    let base = [#(":method", "GET"), #(":scheme", "https"), #(":path", "/")]

    assert build(list.append(base, [#(":authority", host)]))
      == Error(parser.InvalidAuthority)
    assert build(list.append(base, [#("host", host)]))
      == Error(parser.InvalidAuthority)
  })
}

pub fn userinfo_is_malformed_test() -> Nil {
  let request_fields = [
    #(":method", "GET"),
    #(":scheme", "https"),
    #(":authority", "user:pass@example.com"),
    #(":path", "/"),
  ]

  assert build(request_fields) == Error(parser.InvalidAuthority)
}

pub fn bad_port_is_malformed_test() -> Nil {
  let request_fields = [
    #(":method", "GET"),
    #(":scheme", "https"),
    #(":authority", "example.com:99999"),
    #(":path", "/"),
  ]

  assert build(request_fields) == Error(parser.InvalidAuthority)
}

// CONNECT ---------------------------------------------------------------------

pub fn connect_uses_authority_as_the_request_target_test() -> Nil {
  let assert Ok(parser.DecodedRequest(request:, ..)) =
    build([#(":method", "CONNECT"), #(":authority", "example.com:443")])

  assert request.method == http.Connect
  assert request.host == "example.com"
  assert request.port == Some(443)
  assert request.path == ""
}

pub fn connect_needs_a_port_test() -> Nil {
  assert build([#(":method", "CONNECT"), #(":authority", "example.com")])
    == Error(parser.InvalidAuthority)
}

pub fn connect_must_omit_scheme_and_path_test() -> Nil {
  let request_fields = [
    #(":method", "CONNECT"),
    #(":scheme", "https"),
    #(":authority", "example.com:443"),
  ]

  assert build(request_fields) == Error(parser.UnexpectedPseudoHeader)
}

pub fn connect_has_no_content_test() -> Nil {
  let request_fields = [
    #(":method", "CONNECT"),
    #(":authority", "example.com:443"),
    #("content-length", "0"),
  ]

  assert build(request_fields) == Error(parser.ContentLengthOnConnect)
}

pub fn connect_authority_must_agree_with_host_test() -> Nil {
  let connect = [#(":method", "CONNECT"), #(":authority", "example.com:8443")]

  assert build(list.append(connect, [#("host", "example.com:443")]))
    == Error(parser.InvalidAuthority)
  assert build(list.append(connect, [#("host", "EXAMPLE.COM:8443")]))
    |> result.is_ok
}

// Extended CONNECT ------------------------------------------------------------

pub fn extended_connect_preserves_protocol_and_path_test() -> Nil {
  let assert Ok(parser.DecodedRequest(request:, protocol:, ..)) =
    build([
      #(":method", "CONNECT"),
      #(":protocol", "websocket"),
      #(":scheme", "https"),
      #(":authority", "example.com"),
      #(":path", "/chat"),
    ])

  assert protocol == Some("websocket")
  assert request.path == "/chat"
}

pub fn extended_connect_needs_scheme_and_path_test() -> Nil {
  let request_fields = [
    #(":method", "CONNECT"),
    #(":protocol", "websocket"),
    #(":authority", "example.com"),
  ]

  assert build(request_fields) == Error(parser.MissingPseudoHeader)
}

pub fn extended_connect_requires_authority_even_with_host_test() -> Nil {
  let request_fields = [
    #(":method", "CONNECT"),
    #(":protocol", "websocket"),
    #(":scheme", "https"),
    #(":path", "/chat"),
    #("host", "example.com"),
  ]

  assert build(request_fields) == Error(parser.MissingPseudoHeader)
}

pub fn protocol_needs_connect_test() -> Nil {
  assert build([#(":protocol", "websocket"), ..get("/")])
    == Error(parser.UnexpectedProtocol)
}

pub fn protocol_needs_the_setting_test() -> Nil {
  let request_fields =
    fields([
      #(":method", "CONNECT"),
      #(":protocol", "websocket"),
      #(":scheme", "https"),
      #(":authority", "example.com"),
      #(":path", "/chat"),
    ])

  assert parser.parse_request_fields(request_fields, http.Https, False)
    == Error(parser.UnexpectedProtocol)
}

// Pseudo-headers --------------------------------------------------------------

pub fn pseudo_header_after_regular_is_malformed_test() -> Nil {
  assert build([#("accept", "*/*"), ..get("/")])
    == Error(parser.PseudoHeaderAfterRegular)
}

pub fn duplicate_pseudo_header_is_malformed_test() -> Nil {
  assert build([#(":method", "GET"), ..get("/")])
    == Error(parser.DuplicatePseudoHeader)
}

pub fn unknown_pseudo_header_is_malformed_test() -> Nil {
  assert build([#(":status", "200"), ..get("/")])
    == Error(parser.UnknownPseudoHeader)
}

// Request fields --------------------------------------------------------------

pub fn request_headers_require_lowercase_tokens_test() -> Nil {
  list.each(
    [
      "",
      "Upper",
      "with space",
      "colon:name",
      "déjà",
      "x/y",
      "x,y",
      "x=y",
      "x@y",
      "x(y)",
    ],
    fn(name) {
      assert build(list.append(get("/"), [#(name, "v")]))
        == Error(parser.InvalidFieldName)
    },
  )

  assert build(list.append(get("/"), [#("az09!#$%&'*+-.^_`|~", "v")]))
    |> result.is_ok
}

pub fn request_headers_reject_controls_and_preserve_utf8_test() -> Nil {
  list.each(
    [
      " a",
      "a\t",
      "a\r\nb",
      "a\u{0}b",
      "a\u{1}b",
      "a\u{b}b",
      "a\u{1f}b",
      "a\u{7f}b",
      "é\u{7f}",
    ],
    fn(value) {
      assert build(list.append(get("/"), [#("x", value)]))
        == Error(parser.InvalidFieldValue)
    },
  )

  let headers = [#("x", "café\t東京"), #("y", "inner space"), #("z", "")]
  let assert Ok(parser.DecodedRequest(request:, ..)) =
    build(list.append(get("/"), headers))

  assert request.headers == headers
}

pub fn invalid_utf8_value_is_malformed_test() -> Nil {
  let request_fields = list.append(fields(get("/")), [#(<<"x">>, <<0xff>>)])

  assert parser.parse_request_fields(request_fields, http.Https, True)
    == Error(parser.InvalidFieldValue)
}

pub fn cookies_are_joined_test() -> Nil {
  let assert Ok(parser.DecodedRequest(request:, ..)) =
    build(
      list.append(get("/"), [
        #("cookie", "a=1"),
        #("accept", "*/*"),
        #("cookie", "b=2"),
      ]),
    )

  assert request.headers == [#("accept", "*/*"), #("cookie", "a=1; b=2")]
}

pub fn repeated_fields_are_kept_in_order_test() -> Nil {
  let assert Ok(parser.DecodedRequest(request:, ..)) =
    build(list.append(get("/"), [#("x", "1"), #("y", "2"), #("x", "3")]))

  assert request.headers == [#("x", "1"), #("y", "2"), #("x", "3")]
}

pub fn content_length_accepts_decimal_and_rejects_signs_and_duplicates_test() -> Nil {
  let assert Ok(parser.DecodedRequest(content_length:, ..)) =
    build(list.append(get("/"), [#("content-length", "42")]))

  assert content_length == Some(42)
  assert build(list.append(get("/"), [#("content-length", "-1")]))
    == Error(parser.InvalidContentLength)
  assert build(list.append(get("/"), [#("content-length", "+1")]))
    == Error(parser.InvalidContentLength)

  let duplicate = [#("content-length", "1"), #("content-length", "1")]

  assert build(list.append(get("/"), duplicate))
    == Error(parser.InvalidContentLength)
}

pub fn connection_specific_fields_are_malformed_test() -> Nil {
  list.each(
    [
      "connection",
      "keep-alive",
      "proxy-connection",
      "transfer-encoding",
      "upgrade",
    ],
    fn(name) {
      assert build(list.append(get("/"), [#(name, "x")]))
        == Error(parser.ConnectionSpecificField)
    },
  )
}

pub fn te_accepts_trailers_and_rejects_other_values_test() -> Nil {
  assert build(list.append(get("/"), [#("te", "trailers")])) |> result.is_ok
  assert build(list.append(get("/"), [#("te", "Trailers")])) |> result.is_ok
  assert build(list.append(get("/"), [#("te", "TRAILERS")])) |> result.is_ok

  assert build(list.append(get("/"), [#("te", "trailers, gzip")]))
    == Error(parser.ConnectionSpecificField)
  assert build(list.append(get("/"), [#("te", "gzip")]))
    == Error(parser.ConnectionSpecificField)
}

// Trailers --------------------------------------------------------------------

pub fn regular_trailer_fields_are_returned_in_order_test() -> Nil {
  assert parser.parse_trailer_fields(fields([#("x-checksum", "abc")]))
    == Ok([#("x-checksum", "abc")])
}

pub fn trailers_with_pseudo_header_are_malformed_test() -> Nil {
  assert parser.parse_trailer_fields(fields([#(":path", "/")]))
    == Error(parser.UnknownPseudoHeader)
}

// Request fixtures ------------------------------------------------------------

fn get(path: String) -> List(#(String, String)) {
  [
    #(":method", "GET"),
    #(":scheme", "https"),
    #(":authority", "example.com"),
    #(":path", path),
  ]
}

fn build(
  request_fields: List(#(String, String)),
) -> Result(parser.DecodedRequest, parser.Malformed) {
  parser.parse_request_fields(fields(request_fields), http.Https, True)
}

fn fields(fields: List(#(String, String))) -> List(#(BitArray, BitArray)) {
  use #(name, value) <- list.map(fields)
  #(bit_array.from_string(name), bit_array.from_string(value))
}
