import ewe/internal/http1/connection as http1
import ewe/internal/target
import gleam/bit_array
import gleam/http
import gleam/list
import gleam/option
import gleam/result
import gleam/string
import gleam/uri

const ascii_zero = 48

const ascii_nine = 57

const ascii_upper_a = 65

const ascii_upper_z = 90

const ascii_lower_a = 97

const ascii_lower_z = 122

const ascii_space = 32

const ascii_delete = 127

// Space plus the fixed-width HTTP-version.
const version_suffix_size = 9

pub type Version {
  Http10
  Http11
}

pub type RequestHead {
  RequestHead(
    method: http.Method,
    host: String,
    port: option.Option(Int),
    path: String,
    query: option.Option(String),
    version: Version,
    headers: List(#(String, String)),
  )
}

pub type RequestMetadata {
  RequestMetadata(
    framing: http1.RequestBodyFraming,
    keep_alive: http1.KeepAlive,
    upgrade: option.Option(http1.Upgrade),
    expect_continue: Bool,
  )
}

pub type ParseError {
  RequestLineTooLong
  BadRequestLine
  BadMethod
  BadTarget
  BadVersion
  UnsupportedVersion
  HeaderLineTooLong
  BadHeader
  TooManyHeaders
  DuplicateContentLength
  BadContentLength
  DuplicateHost
  BadHost
  MissingHost
  AmbiguousFraming
  UnsupportedTransferEncoding
  ChunkSizeLineTooLong
  BadChunkSize
  BadChunkFraming
  ChunkTooLarge
  BodyReadFailed
}

pub fn error_to_string(error: ParseError) -> String {
  case error {
    RequestLineTooLong -> "request line exceeds the configured limit"
    BadRequestLine -> "malformed request line"
    BadMethod -> "invalid request method"
    BadTarget -> "invalid request target"
    BadVersion -> "malformed HTTP version"
    UnsupportedVersion -> "unsupported HTTP version"
    HeaderLineTooLong -> "header line exceeds the configured limit"
    BadHeader -> "malformed header line"
    TooManyHeaders -> "too many headers"
    DuplicateContentLength -> "duplicate Content-Length header"
    BadContentLength -> "invalid Content-Length value"
    DuplicateHost -> "duplicate Host header"
    BadHost -> "invalid Host header"
    MissingHost -> "missing required Host header"
    AmbiguousFraming ->
      "conflicting Content-Length and Transfer-Encoding headers"
    UnsupportedTransferEncoding -> "unsupported transfer coding"
    ChunkSizeLineTooLong -> "chunk size line exceeds the configured limit"
    BadChunkSize -> "malformed chunk size"
    BadChunkFraming -> "malformed chunk data framing"
    ChunkTooLarge -> "chunked body exceeds size limit"
    BodyReadFailed -> "failed to read request body from the socket"
  }
}

pub fn error_to_status(error: ParseError) -> Int {
  case error {
    RequestLineTooLong -> 414
    HeaderLineTooLong | TooManyHeaders -> 431
    ChunkTooLarge -> 413
    UnsupportedVersion -> 505
    UnsupportedTransferEncoding -> 501
    BadRequestLine
    | BadVersion
    | BadMethod
    | BadTarget
    | BadHeader
    | DuplicateContentLength
    | BadContentLength
    | DuplicateHost
    | BadHost
    | MissingHost
    | AmbiguousFraming
    | ChunkSizeLineTooLong
    | BadChunkSize
    | BadChunkFraming
    | BodyReadFailed -> 400
  }
}

pub type HeadParse {
  Complete(head: RequestHead, metadata: RequestMetadata, remaining: BitArray)
  Incomplete
}

pub fn parse(
  buffer: BitArray,
  options: http1.Options,
) -> Result(HeadParse, ParseError) {
  let step = {
    use #(method, target, version, remaining) <- try_step(parse_request_line(
      buffer,
      options,
    ))

    use #(headers, state, remaining) <- try_step(parse_headers(
      remaining,
      [],
      0,
      initial_header_state(),
      options,
    ))

    use #(host, port, path, query) <- try_step(resolve_target(
      method,
      target,
      version,
      state.host,
    ))

    use metadata <- try_step(resolve_metadata(state, version))

    StepDone(Complete(
      RequestHead(method:, host:, port:, path:, query:, version:, headers:),
      metadata,
      remaining,
    ))
  }

  case step {
    StepDone(parsed) -> Ok(parsed)
    NeedMoreData -> Ok(Incomplete)
    ParseError(error) -> Error(error)
  }
}

pub type ParseStep(a) {
  StepDone(a)
  NeedMoreData
  ParseError(ParseError)
}

pub fn try_step(
  step: ParseStep(a),
  next: fn(a) -> ParseStep(b),
) -> ParseStep(b) {
  case step {
    StepDone(value) -> next(value)
    NeedMoreData -> NeedMoreData
    ParseError(error) -> ParseError(error)
  }
}

fn parse_request_line(
  buffer: BitArray,
  options: http1.Options,
) -> ParseStep(#(http.Method, BitArray, Version, BitArray)) {
  use #(line, remaining) <- try_step(extract_line(
    skip_empty_line(buffer),
    options.max_request_line_bytes,
    RequestLineTooLong,
    BadRequestLine,
  ))

  use #(method, target_and_version) <- try_step(parse_method(line))

  use #(target, version) <- try_step(parse_target_version(target_and_version))

  case valid_request_target(target) {
    True -> StepDone(#(method, target, version, remaining))
    False -> ParseError(BadTarget)
  }
}

fn skip_empty_line(buffer: BitArray) -> BitArray {
  case buffer {
    <<"\r\n", remaining:bits>> -> remaining
    _buffer -> buffer
  }
}

fn parse_method(line: BitArray) -> ParseStep(#(http.Method, BitArray)) {
  case line {
    <<"GET ", remaining:bits>> -> StepDone(#(http.Get, remaining))
    <<"POST ", remaining:bits>> -> StepDone(#(http.Post, remaining))
    <<"PUT ", remaining:bits>> -> StepDone(#(http.Put, remaining))
    <<"DELETE ", remaining:bits>> -> StepDone(#(http.Delete, remaining))
    <<"HEAD ", remaining:bits>> -> StepDone(#(http.Head, remaining))
    <<"OPTIONS ", remaining:bits>> -> StepDone(#(http.Options, remaining))
    <<"PATCH ", remaining:bits>> -> StepDone(#(http.Patch, remaining))
    <<"TRACE ", remaining:bits>> -> StepDone(#(http.Trace, remaining))
    <<"CONNECT ", remaining:bits>> -> StepDone(#(http.Connect, remaining))
    _other -> parse_other_method(line)
  }
}

fn parse_other_method(line: BitArray) -> ParseStep(#(http.Method, BitArray)) {
  case find_space(line) {
    Error(Nil) -> ParseError(BadRequestLine)
    Ok(position) ->
      case line {
        <<name:bytes-size(position), " ", remaining:bits>> ->
          case bit_array.to_string(name) {
            Error(Nil) -> ParseError(BadMethod)
            Ok(name) ->
              case http.parse_method(name) {
                Ok(method) -> StepDone(#(method, remaining))
                Error(Nil) -> ParseError(BadMethod)
              }
          }
        _line -> ParseError(BadRequestLine)
      }
  }
}

fn parse_target_version(bits: BitArray) -> ParseStep(#(BitArray, Version)) {
  let size = bit_array.byte_size(bits)

  case size <= version_suffix_size {
    True -> ParseError(BadRequestLine)
    False -> {
      let target_size = size - version_suffix_size
      case bits {
        <<target:bytes-size(target_size), " HTTP/1.1">> ->
          StepDone(#(target, Http11))
        <<target:bytes-size(target_size), " HTTP/1.0">> ->
          StepDone(#(target, Http10))
        <<_target:bytes-size(target_size), " HTTP/", major, ".", minor>>
          if major >= ascii_zero
          && major <= ascii_nine
          && minor >= ascii_zero
          && minor <= ascii_nine
        -> ParseError(UnsupportedVersion)
        _bits -> ParseError(BadVersion)
      }
    }
  }
}

fn split_target(
  target: BitArray,
) -> ParseStep(#(String, option.Option(String))) {
  case find_question(target) {
    Error(Nil) -> {
      use path <- try_step(decode_utf8_component(target, BadTarget))
      StepDone(#(path, option.None))
    }
    Ok(position) -> {
      let size = bit_array.byte_size(target)

      case target {
        <<
          path:bytes-size(position),
          "?",
          query:bytes-size(size - position - 1),
        >> -> {
          use path <- try_step(decode_utf8_component(path, BadTarget))
          use query <- try_step(decode_utf8_component(query, BadTarget))
          StepDone(#(path, option.Some(query)))
        }
        _target -> ParseError(BadTarget)
      }
    }
  }
}

fn decode_utf8_component(
  bits: BitArray,
  on_error: ParseError,
) -> ParseStep(String) {
  case bit_array.to_string(bits) {
    Ok(value) -> StepDone(value)
    Error(Nil) -> ParseError(on_error)
  }
}

fn validate_path(method: http.Method, path: String) -> ParseStep(String) {
  case target.has_request_path_form(method, path) {
    True -> StepDone(path)
    False -> ParseError(BadTarget)
  }
}

fn resolve_target(
  method: http.Method,
  target: BitArray,
  version: Version,
  header_host: option.Option(#(String, option.Option(Int))),
) -> ParseStep(#(String, option.Option(Int), String, option.Option(String))) {
  case method {
    http.Connect ->
      case split_authority_host(target) {
        Ok(#(host, option.Some(_port) as port)) if host != <<>> -> {
          use _header_host <- try_step(resolve_host(version, header_host))
          case bit_array.to_string(host) {
            Ok(host) -> StepDone(#(host, port, "", option.None))
            Error(Nil) -> ParseError(BadTarget)
          }
        }
        Ok(_invalid_authority) -> ParseError(BadTarget)
        Error(Nil) -> ParseError(BadTarget)
      }
    _method -> {
      use #(authority, path, query) <- try_step(resolve_path(target, method))
      use header_host <- try_step(resolve_host(version, header_host))
      let #(host, port) = option.unwrap(authority, header_host)
      StepDone(#(host, port, path, query))
    }
  }
}

fn resolve_path(
  target: BitArray,
  method: http.Method,
) -> ParseStep(
  #(option.Option(#(String, option.Option(Int))), String, option.Option(String)),
) {
  let http_scheme_size = 4
  let https_scheme_size = 5

  case target {
    <<"/", _path:bits>> | <<"*">> ->
      resolve_origin_path(target, method, option.None)
    <<scheme:bytes-size(http_scheme_size), "://", remaining:bits>>
    | <<scheme:bytes-size(https_scheme_size), "://", remaining:bits>> ->
      case lowercase_ascii(scheme) {
        <<"http">> | <<"https">> -> {
          use #(authority, origin) <- try_step(split_authority(remaining))
          resolve_origin_path(origin, method, authority)
        }
        _scheme -> resolve_other_absolute_uri(target)
      }
    _target -> resolve_other_absolute_uri(target)
  }
}

fn resolve_origin_path(
  origin: BitArray,
  method: http.Method,
  authority: option.Option(#(String, option.Option(Int))),
) -> ParseStep(
  #(option.Option(#(String, option.Option(Int))), String, option.Option(String)),
) {
  use #(path, query) <- try_step(split_target(origin))
  use path <- try_step(validate_path(method, path))
  StepDone(#(authority, path, query))
}

fn resolve_other_absolute_uri(
  target: BitArray,
) -> ParseStep(
  #(option.Option(#(String, option.Option(Int))), String, option.Option(String)),
) {
  use text <- try_step(decode_utf8_component(target, BadTarget))
  case uri.parse(text) {
    Ok(uri.Uri(
      scheme: option.Some(scheme),
      userinfo: option.None,
      fragment: option.None,
      host:,
      port:,
      path:,
      query:,
    ))
      if scheme != "http" && scheme != "https"
    -> {
      let host = option.unwrap(host, "")
      let host = case string.contains(host, ":") {
        True -> "[" <> host <> "]"
        False -> host
      }
      StepDone(#(option.Some(#(host, port)), path, query))
    }
    Ok(_uri) | Error(Nil) -> ParseError(BadTarget)
  }
}

fn split_authority(
  bits: BitArray,
) -> ParseStep(#(option.Option(#(String, option.Option(Int))), BitArray)) {
  let position =
    find_authority_end(bits) |> result.unwrap(bit_array.byte_size(bits))

  case bits {
    <<authority:bytes-size(position), origin:bits>> ->
      case split_authority_host(authority) {
        Ok(#(host, port)) if host != <<>> -> {
          use host <- try_step(decode_utf8_component(host, BadTarget))
          StepDone(#(option.Some(#(host, port)), origin_form(origin)))
        }
        Ok(_empty_host) | Error(Nil) -> ParseError(BadTarget)
      }
    _bits -> ParseError(BadTarget)
  }
}

fn origin_form(origin: BitArray) -> BitArray {
  case origin {
    <<"/", _path:bits>> -> origin
    _query -> <<"/", origin:bits>>
  }
}

fn resolve_host(
  version: Version,
  header_host: option.Option(#(String, option.Option(Int))),
) -> ParseStep(#(String, option.Option(Int))) {
  case header_host, version {
    option.Some(host_port), _version -> StepDone(host_port)
    option.None, Http10 -> StepDone(#("", option.None))
    option.None, Http11 -> ParseError(MissingHost)
  }
}

pub type ConnectionIntent {
  RequestedKeepAlive
  RequestedClose
  NothingRequested
}

pub type TransferCodingStatus {
  NoTransferEncoding
  ChunkedFinal
  AdditionalCodingBeforeFinalChunked
  UnsupportedFinal
}

pub type HeaderState {
  HeaderState(
    content_length: option.Option(Int),
    transfer_encoding: TransferCodingStatus,
    connection: ConnectionIntent,
    connection_upgrade: Bool,
    upgrade: option.Option(String),
    websocket_key: option.Option(String),
    websocket_version: option.Option(String),
    websocket_extensions: option.Option(String),
    host: option.Option(#(String, option.Option(Int))),
    expect_continue: Bool,
  )
}

pub fn initial_header_state() -> HeaderState {
  HeaderState(
    content_length: option.None,
    transfer_encoding: NoTransferEncoding,
    connection: NothingRequested,
    connection_upgrade: False,
    upgrade: option.None,
    websocket_key: option.None,
    websocket_version: option.None,
    websocket_extensions: option.None,
    host: option.None,
    expect_continue: False,
  )
}

fn resolve_metadata(
  state: HeaderState,
  version: Version,
) -> ParseStep(RequestMetadata) {
  case state.content_length, state.transfer_encoding {
    _length, UnsupportedFinal -> ParseError(AmbiguousFraming)
    option.Some(_length), AdditionalCodingBeforeFinalChunked ->
      ParseError(AmbiguousFraming)
    option.None, AdditionalCodingBeforeFinalChunked ->
      ParseError(UnsupportedTransferEncoding)
    option.Some(_length), ChunkedFinal -> ParseError(AmbiguousFraming)
    option.Some(length), NoTransferEncoding ->
      StepDone(complete_metadata(state, version, http1.Fixed(length)))
    option.None, ChunkedFinal ->
      case version {
        Http11 -> StepDone(complete_metadata(state, version, http1.Chunked))
        Http10 -> ParseError(AmbiguousFraming)
      }
    option.None, NoTransferEncoding ->
      StepDone(complete_metadata(state, version, http1.NoBody))
  }
}

fn complete_metadata(
  state: HeaderState,
  version: Version,
  framing: http1.RequestBodyFraming,
) -> RequestMetadata {
  let keep_alive = case state.connection, version {
    RequestedKeepAlive, _version -> http1.KeepAlive
    RequestedClose, _version -> http1.CloseAfterResponse
    NothingRequested, Http11 -> http1.KeepAlive
    NothingRequested, Http10 -> http1.CloseAfterResponse
  }
  let expect_continue = case framing, version {
    http1.NoBody, _version | http1.Fixed(0), _version | _framing, Http10 ->
      False
    http1.Fixed(_length), Http11 | http1.Chunked, Http11 ->
      state.expect_continue
  }
  RequestMetadata(
    framing:,
    keep_alive:,
    upgrade: resolve_upgrade(state),
    expect_continue:,
  )
}

fn resolve_upgrade(state: HeaderState) -> option.Option(http1.Upgrade) {
  case state.connection_upgrade, state.upgrade {
    True, option.Some("websocket") ->
      option.Some(http1.WebsocketUpgrade(
        key: state.websocket_key,
        version: state.websocket_version,
        extensions: state.websocket_extensions,
      ))
    True, option.Some(name) -> option.Some(http1.OtherUpgrade(name))
    True, option.None | False, _upgrade -> option.None
  }
}

pub fn parse_headers(
  buffer: BitArray,
  acc: List(#(String, String)),
  count: Int,
  state: HeaderState,
  options: http1.Options,
) -> ParseStep(#(List(#(String, String)), HeaderState, BitArray)) {
  case
    extract_line(
      buffer,
      options.max_header_line_bytes,
      HeaderLineTooLong,
      BadHeader,
    )
  {
    StepDone(#(<<>>, rest)) -> StepDone(#(list.reverse(acc), state, rest))
    StepDone(_line) if count >= options.max_headers -> ParseError(TooManyHeaders)
    StepDone(#(line, rest)) ->
      case split_field(line) {
        Ok(#(name, value)) ->
          case is_request_field_value(value) {
            True -> {
              let name = unsafe_to_string(name)
              case record_header_metadata(name, value, state) {
                StepDone(state) -> {
                  let header = #(name, unsafe_to_string(value))
                  parse_headers(
                    rest,
                    [header, ..acc],
                    count + 1,
                    state,
                    options,
                  )
                }
                NeedMoreData -> NeedMoreData
                ParseError(error) -> ParseError(error)
              }
            }
            False -> ParseError(BadHeader)
          }
        Error(Nil) -> ParseError(BadHeader)
      }
    NeedMoreData -> NeedMoreData
    ParseError(error) -> ParseError(error)
  }
}

fn record_header_metadata(
  name: String,
  value: BitArray,
  state: HeaderState,
) -> ParseStep(HeaderState) {
  case name {
    "content-length" ->
      case state.content_length {
        option.Some(_length) -> ParseError(DuplicateContentLength)
        option.None ->
          case target.parse_decimal(value) {
            Ok(length) ->
              StepDone(
                HeaderState(..state, content_length: option.Some(length)),
              )
            Error(Nil) -> ParseError(BadContentLength)
          }
      }
    "transfer-encoding" -> {
      let transfer_encoding = case
        state.transfer_encoding,
        value
        |> lowercase_ascii
        |> split_comma_list
        |> list.filter(fn(token) { token != <<>> })
        |> list.reverse
      {
        NoTransferEncoding, [<<"chunked">>] -> ChunkedFinal
        _previous, [<<"chunked">>, ..] -> AdditionalCodingBeforeFinalChunked
        _transfer_encoding, _codings -> UnsupportedFinal
      }
      StepDone(HeaderState(..state, transfer_encoding:))
    }
    "connection" -> {
      let requested = value |> lowercase_ascii |> split_comma_list
      let connection = case
        list.contains(requested, <<"close">>),
        list.contains(requested, <<"keep-alive">>)
      {
        True, _keep_alive -> RequestedClose
        False, True if state.connection != RequestedClose -> RequestedKeepAlive
        False, True -> RequestedClose
        False, False -> state.connection
      }
      let connection_upgrade =
        state.connection_upgrade || list.contains(requested, <<"upgrade">>)
      StepDone(HeaderState(..state, connection:, connection_upgrade:))
    }
    "upgrade" -> {
      let lowered = value |> lowercase_ascii |> unsafe_to_string
      StepDone(HeaderState(..state, upgrade: option.Some(lowered)))
    }
    "sec-websocket-key" ->
      StepDone(
        HeaderState(
          ..state,
          websocket_key: option.Some(unsafe_to_string(value)),
        ),
      )
    "sec-websocket-version" ->
      StepDone(
        HeaderState(
          ..state,
          websocket_version: option.Some(unsafe_to_string(value)),
        ),
      )
    "sec-websocket-extensions" -> {
      let lowered = value |> lowercase_ascii |> unsafe_to_string
      StepDone(HeaderState(..state, websocket_extensions: option.Some(lowered)))
    }
    "expect" -> {
      let expect_continue =
        state.expect_continue
        || has_continue_expectation(lowercase_ascii(value))
      StepDone(HeaderState(..state, expect_continue:))
    }
    "host" ->
      case state.host {
        option.Some(_host) -> ParseError(DuplicateHost)
        option.None ->
          case split_authority_host(value) {
            Ok(#(host, port)) -> {
              let host = option.Some(#(unsafe_to_string(host), port))
              StepDone(HeaderState(..state, host:))
            }
            Error(Nil) -> ParseError(BadHost)
          }
      }
    _other -> StepDone(state)
  }
}

type Line {
  Line(content: BitArray, rest: BitArray)
  NeedMore
  LineTooLong
  BadFraming
}

pub fn extract_line(
  buffer: BitArray,
  max_len: Int,
  too_long: ParseError,
  malformed: ParseError,
) -> ParseStep(#(BitArray, BitArray)) {
  case split_line(buffer, max_len) {
    Line(content:, rest:) -> StepDone(#(content, rest))
    NeedMore -> NeedMoreData
    LineTooLong -> ParseError(too_long)
    BadFraming -> ParseError(malformed)
  }
}

fn has_continue_expectation(value: BitArray) -> Bool {
  case value {
    <<" ", rest:bits>> | <<"\t", rest:bits>> -> has_continue_expectation(rest)
    <<"100-continue", rest:bits>> ->
      case trim_ows(rest) {
        <<>> | <<",", _remaining:bits>> -> True
        remaining -> next_expectation(remaining, False)
      }
    _other -> next_expectation(value, False)
  }
}

// Extension expectations can contain commas inside quoted values.
fn next_expectation(value: BitArray, quoted: Bool) -> Bool {
  case value {
    <<",", rest:bits>> if !quoted -> has_continue_expectation(rest)
    <<"\\", _escaped, rest:bits>> if quoted -> next_expectation(rest, quoted)
    <<"\"", rest:bits>> -> next_expectation(rest, !quoted)
    <<_byte, rest:bits>> -> next_expectation(rest, quoted)
    _end -> False
  }
}

pub fn split_comma_list(value: BitArray) -> List(BitArray) {
  split_comma(value) |> list.map(trim_ows)
}

pub fn has_token(value: BitArray, token: BitArray) -> Bool {
  value == token || list.contains(split_comma_list(value), token)
}

@external(erlang, "ewe_ffi", "find_space")
fn find_space(bits: BitArray) -> Result(Int, Nil)

@external(erlang, "ewe_ffi", "find_question")
fn find_question(bits: BitArray) -> Result(Int, Nil)

@external(erlang, "ewe_ffi", "find_authority_end")
fn find_authority_end(bits: BitArray) -> Result(Int, Nil)

@external(erlang, "ewe_ffi", "split_line")
fn split_line(buffer: BitArray, max_len: Int) -> Line

fn split_field(line: BitArray) -> Result(#(BitArray, BitArray), Nil) {
  case line {
    <<"Host:", value:bits>> | <<"host:", value:bits>> ->
      Ok(#(<<"host">>, trim_ows(value)))
    <<"Connection:", value:bits>> | <<"connection:", value:bits>> ->
      Ok(#(<<"connection">>, trim_ows(value)))
    <<"User-Agent:", value:bits>> | <<"user-agent:", value:bits>> ->
      Ok(#(<<"user-agent">>, trim_ows(value)))
    <<"Accept:", value:bits>> | <<"accept:", value:bits>> ->
      Ok(#(<<"accept">>, trim_ows(value)))
    <<"Accept-Encoding:", value:bits>> | <<"accept-encoding:", value:bits>> ->
      Ok(#(<<"accept-encoding">>, trim_ows(value)))
    <<"Accept-Language:", value:bits>> | <<"accept-language:", value:bits>> ->
      Ok(#(<<"accept-language">>, trim_ows(value)))
    <<"Cache-Control:", value:bits>> | <<"cache-control:", value:bits>> ->
      Ok(#(<<"cache-control">>, trim_ows(value)))
    <<"Referer:", value:bits>> | <<"referer:", value:bits>> ->
      Ok(#(<<"referer">>, trim_ows(value)))
    <<"Cookie:", value:bits>> | <<"cookie:", value:bits>> ->
      Ok(#(<<"cookie">>, trim_ows(value)))
    <<"Transfer-Encoding:", value:bits>>
    | <<"transfer-encoding:", value:bits>> ->
      Ok(#(<<"transfer-encoding">>, trim_ows(value)))
    <<"Content-Length:", value:bits>> | <<"content-length:", value:bits>> ->
      Ok(#(<<"content-length">>, trim_ows(value)))
    _other -> scan_field_name(line, line, 0)
  }
}

fn scan_field_name(
  tail: BitArray,
  source_line: BitArray,
  name_bytes: Int,
) -> Result(#(BitArray, BitArray), Nil) {
  case tail {
    <<":", value:bits>> if name_bytes > 0 -> {
      let assert Ok(name) = bit_array.slice(source_line, 0, name_bytes)
      Ok(#(lowercase_ascii(name), trim_ows(value)))
    }
    <<byte, next:bits>>
      if byte >= ascii_zero
      && byte <= ascii_nine
      || byte >= ascii_upper_a
      && byte <= ascii_upper_z
      || byte >= ascii_lower_a
      && byte <= ascii_lower_z
    -> scan_field_name(next, source_line, name_bytes + 1)
    <<"!", next:bits>>
    | <<"#", next:bits>>
    | <<"$", next:bits>>
    | <<"%", next:bits>>
    | <<"&", next:bits>>
    | <<"'", next:bits>>
    | <<"*", next:bits>>
    | <<"+", next:bits>>
    | <<"-", next:bits>>
    | <<".", next:bits>>
    | <<"^", next:bits>>
    | <<"`", next:bits>>
    | <<"_", next:bits>>
    | <<"|", next:bits>>
    | <<"~", next:bits>> -> scan_field_name(next, source_line, name_bytes + 1)
    _invalid -> Error(Nil)
  }
}

@external(erlang, "ewe_ffi", "is_request_field_value")
fn is_request_field_value(value: BitArray) -> Bool

@external(erlang, "ewe_ffi", "trim_whitespace")
pub fn trim_ows(bits: BitArray) -> BitArray

@external(erlang, "ewe_ffi", "find_unsafe_header_byte")
pub fn find_forbidden_response_byte(value: String) -> Result(Int, Nil)

@external(erlang, "ewe_ffi", "split_comma")
fn split_comma(bits: BitArray) -> List(BitArray)

@external(erlang, "ewe_ffi", "lowercase_ascii")
pub fn lowercase_ascii(bits: BitArray) -> BitArray

@external(erlang, "ewe_ffi", "identity")
fn unsafe_to_string(bits: BitArray) -> String

fn valid_request_target(target: BitArray) -> Bool {
  case target {
    <<"#", _fragment:bits>> -> False
    <<byte, rest:bits>> if byte > ascii_space && byte != ascii_delete ->
      valid_request_target(rest)
    <<>> -> True
    _invalid -> False
  }
}

fn split_authority_host(
  value: BitArray,
) -> Result(#(BitArray, option.Option(Int)), Nil) {
  use parsed <- result.try(target.split_host_port(value))
  case target.is_valid_uri_host(parsed.0) {
    True -> Ok(parsed)
    False -> Error(Nil)
  }
}
