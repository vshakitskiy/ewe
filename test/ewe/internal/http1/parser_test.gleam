import ewe/internal/http1/connection as http1
import ewe/internal/http1/parser
import gleam/bit_array
import gleam/http
import gleam/int
import gleam/list
import gleam/option.{None, Some}
import gleam/string

// Request lines and body boundaries -------------------------------------------

pub fn get_request_preserves_target_headers_and_framing_test() -> Nil {
  let buffer = <<
    "GET /foo?a=1 HTTP/1.1\r\nHost: example.com\r\n\r\n",
  >>

  let assert Ok(parser.Complete(head, metadata, remaining)) = parse(buffer)

  assert head.method == http.Get
  assert head.host == "example.com"
  assert head.port == None
  assert head.path == "/foo"
  assert head.query == Some("a=1")
  assert head.version == parser.Http11
  assert head.headers == [#("host", "example.com")]
  assert metadata.keep_alive == http1.KeepAlive
  assert metadata.framing == http1.NoBody
  assert remaining == <<>>
}

pub fn each_head_prefix_preserves_the_body_boundary_test() -> Nil {
  let head = <<
    "POST / HTTP/1.1\r\nhOsT: a\r\nHostess: café\r\nContent-Length: 3\r\n\r\n",
  >>
  let body_and_next = <<"abcGET /next HTTP/1.1\r\nHost: a\r\n\r\n">>
  let wire = <<head:bits, body_and_next:bits>>
  let head_size = bit_array.byte_size(head)

  let assert Ok(parser.Complete(expected, metadata, _empty)) = parse(head)

  int.range(
    from: 0,
    to: bit_array.byte_size(wire) + 1,
    with: Nil,
    run: fn(_state, size) {
      let assert <<prefix:bytes-size(size), _suffix:bits>> = wire

      case size < head_size {
        True -> {
          assert parse(prefix) == Ok(parser.Incomplete)
        }

        False -> {
          let assert <<_head:bytes-size(head_size), remaining:bits>> = prefix

          assert parse(prefix)
            == Ok(parser.Complete(expected, metadata, remaining))
        }
      }
    },
  )
}

pub fn empty_line_before_request_line_ignored_test() -> Nil {
  let buffer = <<"\r\nGET / HTTP/1.1\r\nHost: example.com\r\n\r\n">>
  let assert Ok(parser.Complete(head, _metadata, remaining)) = parse(buffer)

  assert head.path == "/"
  assert remaining == <<>>
}

pub fn configured_max_request_line_is_applied_test() -> Nil {
  let buffer = <<
    "GET /a/fairly/long/path HTTP/1.1\r\nHost: example.com\r\n",
  >>

  let options =
    http1.Options(..http1.default_options(), max_request_line_bytes: 8)

  assert parser.parse(buffer, options) == Error(parser.RequestLineTooLong)
}

pub fn unsupported_version_test() -> Nil {
  let buffer = <<"GET /foo HTTP/9.9\r\n\r\n">>

  assert parse(buffer) == Error(parser.UnsupportedVersion)
}

pub fn malformed_version_test() -> Nil {
  let buffer = <<"INVALID CONNECTION PREFACE\r\n\r\n">>

  assert parse(buffer) == Error(parser.BadVersion)
}

pub fn bare_lf_rejected_test() -> Nil {
  let buffer = <<"GET / HTTP/1.1\nHost: example.com\r\n\r\n">>

  assert parse(buffer) == Error(parser.BadRequestLine)
}

// Request targets -------------------------------------------------------------

pub fn relative_path_rejected_test() -> Nil {
  let buffer = <<"GET foo HTTP/1.1\r\nHost: example.com\r\n\r\n">>

  assert parse(buffer) == Error(parser.BadTarget)
}

pub fn request_targets_reject_carriage_returns_spaces_and_fragments_test() -> Nil {
  list.each(["/a\rb", "/bad path", "/path#fragment"], fn(path) {
    assert parse(<<"GET ", path:utf8, " HTTP/1.1\r\nHost: a\r\n\r\n">>)
      == Error(parser.BadTarget)
  })
}

pub fn asterisk_form_allowed_for_options_test() -> Nil {
  let buffer = <<"OPTIONS * HTTP/1.1\r\nHost: example.com\r\n\r\n">>
  let assert Ok(parser.Complete(head, _metadata, _remaining)) = parse(buffer)

  assert head.path == "*"
}

pub fn asterisk_form_rejected_for_get_test() -> Nil {
  let buffer = <<"GET * HTTP/1.1\r\nHost: example.com\r\n\r\n">>

  assert parse(buffer) == Error(parser.BadTarget)
}

pub fn connect_authority_form_test() -> Nil {
  let buffer = <<
    "CONNECT example.com:443 HTTP/1.1\r\nHost: example.com\r\n\r\n",
  >>

  let assert Ok(parser.Complete(head, _metadata, _remaining)) = parse(buffer)

  assert head.host == "example.com"
  assert head.port == Some(443)
  assert head.path == ""
  assert head.query == None
}

pub fn connect_without_port_rejected_test() -> Nil {
  let buffer = <<"CONNECT example.com HTTP/1.1\r\n\r\n">>

  assert parse(buffer) == Error(parser.BadTarget)
}

pub fn connect_requires_host_on_http11_test() -> Nil {
  assert parse(<<"CONNECT example.com:443 HTTP/1.1\r\n\r\n">>)
    == Error(parser.MissingHost)
}

pub fn absolute_form_authority_replaces_host_test() -> Nil {
  let buffer = <<
    "GET HTTP://api.example.com:8080/users?id=1 HTTP/1.1\r\n",
    "Host: other.com\r\n",
    "\r\n",
  >>

  let assert Ok(parser.Complete(head, _metadata, _remaining)) = parse(buffer)

  assert head.host == "api.example.com"
  assert head.port == Some(8080)
  assert head.path == "/users"
  assert head.query == Some("id=1")
}

pub fn absolute_form_without_path_test() -> Nil {
  let buffer = <<
    "GET https://example.com?id=1 HTTP/1.1\r\nHost: example.com\r\n\r\n",
  >>

  let assert Ok(parser.Complete(head, _metadata, _remaining)) = parse(buffer)

  assert head.host == "example.com"
  assert head.port == None
  assert head.path == "/"
  assert head.query == Some("id=1")
}

pub fn absolute_form_still_requires_host_on_http11_test() -> Nil {
  let buffer = <<"GET http://example.com/ HTTP/1.1\r\n\r\n">>

  assert parse(buffer) == Error(parser.MissingHost)
}

pub fn absolute_http_targets_require_a_host_test() -> Nil {
  list.each(["http", "https"], fn(scheme) {
    assert parse(<<"GET ", scheme:utf8, ":///path HTTP/1.1\r\nHost: a\r\n\r\n">>)
      == Error(parser.BadTarget)
  })
}

pub fn absolute_uris_can_have_other_schemes_or_no_authority_test() -> Nil {
  list.each(
    [
      #(
        "ftp://files.example:21/archive?q=1",
        "files.example",
        Some(21),
        "/archive",
        Some("q=1"),
      ),
      #("ftp://[::1]/archive", "[::1]", None, "/archive", None),
      #("urn:example:book", "", None, "example:book", None),
    ],
    fn(fixture) {
      let #(target, host, port, path, query) = fixture
      let assert Ok(parser.Complete(head, _metadata, <<>>)) =
        parse(<<
          "GET ", target:utf8, " HTTP/1.1\r\nHost: ignored.example\r\n\r\n",
        >>)

      assert head.host == host
      assert head.port == port
      assert head.path == path
      assert head.query == query
    },
  )
}

// Host and authority ----------------------------------------------------------

pub fn http11_request_without_host_is_rejected_test() -> Nil {
  let buffer = <<"GET / HTTP/1.1\r\n\r\n">>

  assert parse(buffer) == Error(parser.MissingHost)
}

pub fn http10_defaults_to_empty_host_and_close_test() -> Nil {
  let assert Ok(parser.Complete(head, metadata, _remaining)) =
    parse(<<"GET / HTTP/1.0\r\n\r\n">>)

  assert head.host == ""
  assert head.port == None

  assert metadata.keep_alive == http1.CloseAfterResponse
}

pub fn duplicate_host_rejected_test() -> Nil {
  let buffer = <<"GET / HTTP/1.1\r\nHost: a.com\r\nHost: b.com\r\n\r\n">>

  assert parse(buffer) == Error(parser.DuplicateHost)
}

pub fn ipv6_host_preserves_brackets_and_extracts_port_test() -> Nil {
  let buffer = <<"GET / HTTP/1.1\r\nHost: [::1]:8080\r\n\r\n">>
  let assert Ok(parser.Complete(head, _metadata, _remaining)) = parse(buffer)

  assert head.host == "[::1]"
  assert head.port == Some(8080)
}

pub fn host_fields_accept_valid_authorities_and_reject_invalid_ones_test() -> Nil {
  list.each(
    [
      "a b",
      "a/b",
      "[xyz]",
      "x%3",
      "x%xx",
      "a@b",
      "[v.a]",
      "[v1.]",
      "[vG.a]",
      "[v1.a%20]",
    ],
    fn(host) {
      assert parse(<<"GET / HTTP/1.1\r\nHost: ", host:utf8, "\r\n\r\n">>)
        == Error(parser.BadHost)
    },
  )

  list.each(
    [
      "",
      "a%3Ab",
      "[v1.a:b]:443",
      "[VAb.a!$&'()*+,;=._~:-]",
      "[2001:db8::1]",
      "127.0.0.1:65535",
    ],
    fn(host) {
      let assert Ok(parser.Complete(_head, _metadata, <<>>)) =
        parse(<<"GET / HTTP/1.1\r\nHost: ", host:utf8, "\r\n\r\n">>)
    },
  )
}

// Header fields and limits ----------------------------------------------------

pub fn mixed_case_and_ows_headers_test() -> Nil {
  let buffer = <<
    "POST /submit HTTP/1.1\r\n",
    "Host: example.com\r\n",
    "Content-Length:  13  \r\n",
    "Connection: close\r\n",
    "\r\n",
    "HELLO WORLD!!",
  >>

  let assert Ok(parser.Complete(head, metadata, remaining)) = parse(buffer)

  assert head.headers
    == [
      #("host", "example.com"),
      #("content-length", "13"),
      #("connection", "close"),
    ]
  assert metadata.framing == http1.Fixed(13)
  assert metadata.keep_alive == http1.CloseAfterResponse
  assert remaining == <<"HELLO WORLD!!">>
}

pub fn whitespace_before_header_colon_rejected_test() -> Nil {
  let buffer = <<
    "POST / HTTP/1.1\r\nHost: example.com\r\nContent-Length : 5\r\n\r\nhello",
  >>

  assert parse(buffer) == Error(parser.BadHeader)
}

pub fn bare_cr_in_header_value_rejected_test() -> Nil {
  let buffer = <<
    "GET / HTTP/1.1\r\nHost: example.com\r\nX-Name: a\rb\r\n\r\n",
  >>

  assert parse(buffer) == Error(parser.BadHeader)
}

pub fn invalid_utf8_header_value_rejected_test() -> Nil {
  let buffer = <<
    "GET / HTTP/1.1\r\nHost: example.com\r\nX-Name: caf",
    255,
    "\r\n\r\n",
  >>

  assert parse(buffer) == Error(parser.BadHeader)
}

pub fn request_fields_accept_token_names_and_reject_control_bytes_test() -> Nil {
  let prefix = <<"GET / HTTP/1.1\r\nHost: example.com\r\n">>

  assert parse(<<prefix:bits, "x@y: a\r\n\r\n">>) == Error(parser.BadHeader)
  assert parse(<<prefix:bits, "x: abcdef", 127, "\r\n\r\n">>)
    == Error(parser.BadHeader)
  assert parse(<<prefix:bits, "x: café", 31, "\r\n\r\n">>)
    == Error(parser.BadHeader)

  let assert Ok(parser.Complete(head, _metadata, <<"next">>)) =
    parse(<<prefix:bits, "x!#$%&'*+-.^`_|~: a\tbé\r\n\r\nnext">>)

  assert head.headers
    == [#("host", "example.com"), #("x!#$%&'*+-.^`_|~", "a\tbé")]
}

pub fn configured_max_headers_is_applied_test() -> Nil {
  let buffer = <<
    "GET / HTTP/1.1\r\nHost: example.com\r\nX-A: 1\r\nX-B: 2\r\n\r\n",
  >>

  let options = http1.Options(..http1.default_options(), max_headers: 2)

  assert parser.parse(buffer, options) == Error(parser.TooManyHeaders)

  let assert Ok(parser.Complete(..)) = parse(buffer)
  Nil
}

pub fn configured_max_header_line_is_applied_test() -> Nil {
  let buffer = <<"GET / HTTP/1.1\r\nHost: example.com\r\n">>
  let options =
    http1.Options(..http1.default_options(), max_header_line_bytes: 4)

  assert parser.parse(buffer, options) == Error(parser.HeaderLineTooLong)
}

pub fn strict_values_preserve_partial_input_and_limit_precedence_test() -> Nil {
  list.each(
    [<<"x@name: value">>, <<"x: a", 1, "b">>, <<"x: a", 127, "b">>],
    fn(line) {
      let prefix = <<"GET / HTTP/1.0\r\n", line:bits>>

      assert parse(prefix) == Ok(parser.Incomplete)
      assert parse(<<prefix:bits, "\r">>) == Ok(parser.Incomplete)
      assert parse(<<prefix:bits, "\r\n">>) == Error(parser.BadHeader)

      assert parse_trailers(line) == parser.NeedMoreData
      assert parse_trailers(<<line:bits, "\r">>) == parser.NeedMoreData
      assert parse_trailers(<<line:bits, "\r\n">>)
        == parser.ParseError(parser.BadHeader)

      let options = http1.Options(..http1.default_options(), max_headers: 0)

      assert parser.parse(<<prefix:bits, "\r\n\r\n">>, options)
        == Error(parser.TooManyHeaders)

      let options =
        http1.Options(
          ..options,
          max_header_line_bytes: bit_array.byte_size(line) - 1,
        )

      assert parser.parse(<<prefix:bits, "\r\n\r\n">>, options)
        == Error(parser.HeaderLineTooLong)
    },
  )
}

pub fn exact_field_line_limit_with_split_crlf_test() -> Nil {
  let options =
    http1.Options(..http1.default_options(), max_header_line_bytes: 4)
  let prefix = <<"GET / HTTP/1.0\r\nx: a\r">>

  assert parser.parse(prefix, options) == Ok(parser.Incomplete)

  let assert Ok(parser.Complete(_head, _metadata, <<"next">>)) =
    parser.parse(<<prefix:bits, "\n\r\nnext">>, options)
  Nil
}

// Request body framing --------------------------------------------------------

pub fn duplicate_content_length_test() -> Nil {
  let buffer = <<
    "GET / HTTP/1.1\r\nContent-Length: 1\r\nContent-Length: 2\r\n\r\n",
  >>

  assert parse(buffer) == Error(parser.DuplicateContentLength)
}

pub fn chunked_transfer_encoding_test() -> Nil {
  let buffer = <<
    "PUT /x HTTP/1.1\r\n",
    "Host: example.com\r\n",
    "Transfer-Encoding: chunked\r\n",
    "\r\n",
  >>

  let assert Ok(parser.Complete(_head, metadata, _remaining)) = parse(buffer)

  assert metadata.framing == http1.Chunked
}

pub fn empty_transfer_encoding_members_are_ignored_test() -> Nil {
  let assert Ok(parser.Complete(_head, metadata, _remaining)) =
    parse(<<
      "POST / HTTP/1.1\r\nHost: a\r\nTransfer-Encoding: ,chunked,\r\n\r\n",
    >>)

  assert metadata.framing == http1.Chunked
}

pub fn transfer_encoding_alongside_another_coding_rejected_test() -> Nil {
  let buffer = <<
    "PUT /x HTTP/1.1\r\n",
    "Host: example.com\r\n",
    "Transfer-Encoding: gzip, chunked\r\n",
    "\r\n",
  >>

  assert parse(buffer) == Error(parser.UnsupportedTransferEncoding)
}

pub fn chunked_after_another_coding_across_headers_rejected_test() -> Nil {
  let buffer = <<
    "PUT /x HTTP/1.1\r\n",
    "Host: example.com\r\n",
    "Transfer-Encoding: gzip\r\n",
    "Transfer-Encoding: chunked\r\n",
    "\r\n",
  >>

  assert parse(buffer) == Error(parser.UnsupportedTransferEncoding)
}

pub fn transfer_encoding_without_chunked_rejected_test() -> Nil {
  let buffer = <<
    "PUT /x HTTP/1.1\r\n",
    "Host: example.com\r\n",
    "Transfer-Encoding: gzip\r\n",
    "\r\n",
    "hello",
  >>

  assert parse(buffer) == Error(parser.AmbiguousFraming)
}

pub fn chunked_rejected_on_http_1_0_test() -> Nil {
  let buffer = <<
    "PUT /x HTTP/1.0\r\n",
    "Host: example.com\r\n",
    "Transfer-Encoding: chunked\r\n",
    "\r\n",
  >>

  assert parse(buffer) == Error(parser.AmbiguousFraming)
}

pub fn conflicting_content_length_and_chunked_rejected_test() -> Nil {
  let buffer = <<
    "POST / HTTP/1.1\r\n",
    "Host: example.com\r\n",
    "Content-Length: 5\r\n",
    "Transfer-Encoding: chunked\r\n",
    "\r\n",
    "hello",
  >>

  assert parse(buffer) == Error(parser.AmbiguousFraming)
}

// Connection reuse and upgrades -----------------------------------------------

pub fn http10_explicit_keep_alive_test() -> Nil {
  let buffer = <<"GET / HTTP/1.0\r\nConnection: keep-alive\r\n\r\n">>
  let assert Ok(parser.Complete(_head, metadata, _remaining)) = parse(buffer)

  assert metadata.keep_alive == http1.KeepAlive
}

pub fn connection_close_among_multiple_tokens_test() -> Nil {
  let buffer = <<
    "GET / HTTP/1.1\r\n",
    "Host: example.com\r\n",
    "Connection: Upgrade, Close\r\n",
    "\r\n",
  >>

  let assert Ok(parser.Complete(_head, metadata, _remaining)) = parse(buffer)

  assert metadata.keep_alive == http1.CloseAfterResponse
}

pub fn close_option_survives_later_connection_fields_test() -> Nil {
  let assert Ok(parser.Complete(_head, metadata, _remaining)) =
    parse(<<
      "GET / HTTP/1.1\r\n",
      "Host: a\r\n",
      "Connection: close\r\n",
      "Connection: keep-alive\r\n",
      "\r\n",
    >>)

  assert metadata.keep_alive == http1.CloseAfterResponse
}

pub fn upgrade_header_without_connection_token_ignored_test() -> Nil {
  let buffer = <<
    "GET /ws HTTP/1.1\r\nHost: example.com\r\nUpgrade: websocket\r\n\r\n",
  >>

  let assert Ok(parser.Complete(_head, metadata, _remaining)) = parse(buffer)

  assert metadata.upgrade == None
}

pub fn websocket_upgrade_requested_test() -> Nil {
  let buffer = <<
    "GET /ws HTTP/1.1\r\n",
    "Host: example.com\r\n",
    "Connection: Upgrade\r\n",
    "Upgrade: websocket\r\n",
    "\r\n",
  >>

  let assert Ok(parser.Complete(_head, metadata, _remaining)) = parse(buffer)

  assert metadata.upgrade
    == Some(http1.WebsocketUpgrade(key: None, version: None, extensions: None))
}

pub fn websocket_handshake_fields_collected_test() -> Nil {
  let buffer = <<
    "GET /ws HTTP/1.1\r\n",
    "Host: example.com\r\n",
    "Connection: Upgrade\r\n",
    "Upgrade: websocket\r\n",
    "Sec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\n",
    "Sec-WebSocket-Version: 13\r\n",
    "Sec-WebSocket-Extensions: Permessage-Deflate; client_max_window_bits\r\n",
    "\r\n",
  >>

  let assert Ok(parser.Complete(_head, metadata, _remaining)) = parse(buffer)

  assert metadata.upgrade
    == Some(http1.WebsocketUpgrade(
      key: Some("dGhlIHNhbXBsZSBub25jZQ=="),
      version: Some("13"),
      extensions: Some("permessage-deflate; client_max_window_bits"),
    ))
}

pub fn upgrade_among_multiple_connection_tokens_test() -> Nil {
  let buffer = <<
    "GET /h2c HTTP/1.1\r\n",
    "Host: example.com\r\n",
    "Connection: keep-alive, Upgrade\r\n",
    "Upgrade: h2c\r\n",
    "\r\n",
  >>

  let assert Ok(parser.Complete(_head, metadata, _remaining)) = parse(buffer)

  assert metadata.upgrade == Some(http1.OtherUpgrade("h2c"))
}

// Expectations ----------------------------------------------------------------

pub fn expect_continue_with_body_test() -> Nil {
  let buffer = <<
    "POST / HTTP/1.1\r\n",
    "Host: example.com\r\n",
    "Expect: 100-Continue\r\n",
    "Content-Length: 5\r\n",
    "\r\n",
  >>

  let assert Ok(parser.Complete(_head, metadata, _remaining)) = parse(buffer)

  assert metadata.expect_continue
}

pub fn expect_continue_on_http10_ignored_test() -> Nil {
  let buffer = <<
    "POST / HTTP/1.0\r\nExpect: 100-continue\r\nContent-Length: 5\r\n\r\n",
  >>

  let assert Ok(parser.Complete(_head, metadata, _remaining)) = parse(buffer)

  assert !metadata.expect_continue
}

pub fn quoted_expectation_value_does_not_trigger_continue_test() -> Nil {
  let assert Ok(parser.Complete(_head, metadata, _remaining)) =
    parse(<<
      "POST / HTTP/1.1\r\nHost: example.com\r\nContent-Length: 3\r\n",
      "Expect: extension=\"one,100-continue,two\"\r\n\r\n",
    >>)

  assert !metadata.expect_continue
}

// Trailers --------------------------------------------------------------------

pub fn trailer_names_follow_header_token_rules_test() -> Nil {
  let assert parser.StepDone(#(headers, _state, <<>>)) =
    parse_trailers(<<"X!#$%&'*+-.^`_|~: a\r\n\r\n">>)

  assert headers == [#("x!#$%&'*+-.^`_|~", "a")]
  assert parse_trailers(<<"x@y: a\r\n\r\n">>)
    == parser.ParseError(parser.BadHeader)
}

pub fn trailer_values_preserve_inner_tabs_and_trim_whitespace_test() -> Nil {
  let assert parser.StepDone(#(headers, _state, <<"next">>)) =
    parse_trailers(<<"X-Test: \tcafé\ttea \t\r\nEmpty: \t \r\n\r\nnext">>)

  assert headers == [#("x-test", "café\ttea"), #("empty", "")]
}

pub fn invalid_trailer_bytes_at_scan_boundaries_test() -> Nil {
  list.each([6, 7], fn(size) {
    let prefix = string.repeat("a", size)

    list.each([0, 31, 127, 255], fn(byte) {
      assert parse_trailers(<<"x: ", prefix:utf8, byte, "z\r\n\r\n">>)
        == parser.ParseError(parser.BadHeader)
    })
  })
}

// Parsing helpers -------------------------------------------------------------

fn parse(buffer: BitArray) -> Result(parser.HeadParse, parser.ParseError) {
  parser.parse(buffer, http1.default_options())
}

fn parse_trailers(
  buffer: BitArray,
) -> parser.ParseStep(#(List(#(String, String)), parser.HeaderState, BitArray)) {
  parser.parse_headers(
    buffer,
    [],
    0,
    parser.initial_header_state(),
    http1.default_options(),
  )
}
