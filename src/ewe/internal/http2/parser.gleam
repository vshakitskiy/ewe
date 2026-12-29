import ewe/internal/field
import ewe/internal/target
import gleam/http
import gleam/http/request
import gleam/list
import gleam/option.{None, Some}
import gleam/result
import gleam/string

// Request fields --------------------------------------------------------------

pub type Malformed {
  InvalidFieldName
  InvalidFieldValue
  PseudoHeaderAfterRegular
  UnknownPseudoHeader
  DuplicatePseudoHeader
  MissingPseudoHeader
  UnexpectedPseudoHeader
  ConnectionSpecificField
  InvalidMethod
  UnsupportedScheme
  InvalidAuthority
  InvalidPath
  InvalidContentLength
  UnexpectedProtocol
  ContentLengthOnConnect
}

pub type DecodedRequest {
  DecodedRequest(
    request: request.Request(Nil),
    content_length: option.Option(Int),
    protocol: option.Option(String),
  )
}

pub fn parse_request_fields(
  fields: List(#(BitArray, BitArray)),
  scheme: http.Scheme,
  extended_connect: Bool,
) -> Result(DecodedRequest, Malformed) {
  use section <- result.try(list.try_fold(fields, empty_section(), add_field))
  use method <- result.try(required(section.method))
  use method <- result.try(parse_method(method))
  let protocol = option.map(section.protocol, unsafe_to_string)

  case method, protocol {
    http.Connect, None -> {
      use Nil <- result.try(case section.scheme, section.path_and_query {
        None, None -> Ok(Nil)
        _scheme, _path -> Error(UnexpectedPseudoHeader)
      })

      use _authority <- result.try(required(section.authority))
      use #(host, port) <- result.try(resolve_authority(section, scheme))
      use Nil <- result.try(reject_content_length(section.content_length))

      case port {
        None -> Error(InvalidAuthority)

        Some(_port) ->
          request.Request(
            method:,
            headers: headers(section),
            body: Nil,
            scheme:,
            host:,
            port:,
            path: "",
            query: None,
          )
          |> DecodedRequest(content_length: None, protocol: None)
          |> Ok
      }
    }

    http.Connect, Some(_protocol) if extended_connect -> {
      use _authority <- result.try(required(section.authority))
      use Nil <- result.try(reject_content_length(section.content_length))
      use request <- result.map(build_request_from_fields(section, method))

      DecodedRequest(request:, content_length: None, protocol:)
    }

    _method, Some(_protocol) -> Error(UnexpectedProtocol)

    _method, None -> {
      use request <- result.map(build_request_from_fields(section, method))

      DecodedRequest(
        request:,
        content_length: section.content_length,
        protocol:,
      )
    }
  }
}

fn parse_method(value: BitArray) -> Result(http.Method, Malformed) {
  case value {
    <<"GET">> -> Ok(http.Get)
    <<"POST">> -> Ok(http.Post)
    <<"PUT">> -> Ok(http.Put)
    <<"DELETE">> -> Ok(http.Delete)
    <<"HEAD">> -> Ok(http.Head)
    <<"OPTIONS">> -> Ok(http.Options)
    <<"PATCH">> -> Ok(http.Patch)
    <<"CONNECT">> -> Ok(http.Connect)
    <<"TRACE">> -> Ok(http.Trace)

    _method ->
      unsafe_to_string(value)
      |> http.parse_method
      |> result.replace_error(InvalidMethod)
  }
}

fn reject_content_length(
  content_length: option.Option(Int),
) -> Result(Nil, Malformed) {
  case content_length {
    None -> Ok(Nil)
    Some(_length) -> Error(ContentLengthOnConnect)
  }
}

type FieldSection {
  FieldSection(
    method: option.Option(BitArray),
    scheme: option.Option(BitArray),
    authority: option.Option(BitArray),
    path_and_query: option.Option(BitArray),
    protocol: option.Option(BitArray),
    seen_regular_field: Bool,
    headers: List(#(String, String)),
    cookies: List(String),
    host: option.Option(String),
    content_length: option.Option(Int),
  )
}

fn build_request_from_fields(
  section: FieldSection,
  method: http.Method,
) -> Result(request.Request(Nil), Malformed) {
  use scheme <- result.try(required(section.scheme))
  use scheme <- result.try(case scheme {
    <<"https">> -> Ok(http.Https)
    <<"http">> -> Ok(http.Http)
    _scheme -> Error(UnsupportedScheme)
  })

  use path_and_query <- result.try(required(section.path_and_query))
  let origin = unsafe_to_string(path_and_query)

  let valid_path =
    target.has_request_path_form(method, origin)
    && target.has_valid_target_bytes(path_and_query)

  use Nil <- result.try(case valid_path {
    True -> Ok(Nil)
    False -> Error(InvalidPath)
  })

  let #(path, query) = case split_query(origin) {
    Ok(#(path, query)) -> #(path, Some(query))
    Error(Nil) -> #(origin, None)
  }

  use #(host, port) <- result.map(resolve_authority(section, scheme))

  request.Request(
    method:,
    headers: headers(section),
    body: Nil,
    scheme:,
    host:,
    port:,
    path:,
    query:,
  )
}

@external(erlang, "ewe_ffi", "split_query")
fn split_query(path: String) -> Result(#(String, String), Nil)

fn required(value: option.Option(a)) -> Result(a, Malformed) {
  option.to_result(value, MissingPseudoHeader)
}

// Authority -------------------------------------------------------------------

fn resolve_authority(
  section: FieldSection,
  scheme: http.Scheme,
) -> Result(#(String, option.Option(Int)), Malformed) {
  case section.authority, section.host {
    Some(authority), None -> parse_authority(authority)
    None, Some(host) -> parse_authority(<<host:utf8>>)

    Some(authority), Some(host_header) -> {
      use #(host, port) <- result.try(parse_authority(authority))
      use #(header_host, header_port) <- result.try(
        parse_authority(<<host_header:utf8>>),
      )

      let default_port = case scheme {
        http.Https -> 443
        http.Http -> 80
      }

      let authority_matches =
        string.lowercase(host) == string.lowercase(header_host)
        && option.unwrap(port, default_port)
        == option.unwrap(header_port, default_port)

      case authority_matches {
        True -> Ok(#(host, port))
        False -> Error(InvalidAuthority)
      }
    }

    None, None -> Error(InvalidAuthority)
  }
}

fn parse_authority(
  authority: BitArray,
) -> Result(#(String, option.Option(Int)), Malformed) {
  case target.parse_authority(authority) {
    Ok(#(host, port)) if host != <<>> -> Ok(#(unsafe_to_string(host), port))
    Ok(_empty_host) | Error(Nil) -> Error(InvalidAuthority)
  }
}

// Trailers and field collection -----------------------------------------------

pub fn parse_trailer_fields(
  fields: List(#(BitArray, BitArray)),
) -> Result(List(#(String, String)), Malformed) {
  use section <- result.map(
    list.try_fold(fields, empty_section(), fn(section, field) {
      case field {
        #(<<":", _pseudo:bits>>, _value) -> Error(UnknownPseudoHeader)
        #(name, value) -> add_regular_field(section, name, value, Trailer)
      }
    }),
  )

  headers(section)
}

fn empty_section() -> FieldSection {
  FieldSection(
    method: None,
    scheme: None,
    authority: None,
    path_and_query: None,
    protocol: None,
    seen_regular_field: False,
    headers: [],
    cookies: [],
    host: None,
    content_length: None,
  )
}

fn headers(section: FieldSection) -> List(#(String, String)) {
  case section.cookies {
    [] -> list.reverse(section.headers)

    cookies ->
      list.reverse([
        #("cookie", string.join(list.reverse(cookies), "; ")),
        ..section.headers
      ])
  }
}

fn add_field(
  section: FieldSection,
  field: #(BitArray, BitArray),
) -> Result(FieldSection, Malformed) {
  let #(name, value) = field

  case name {
    <<":", _pseudo:bits>> -> add_pseudo_field(section, name, value)
    _regular -> add_regular_field(section, name, value, Header)
  }
}

// Pseudo-headers --------------------------------------------------------------

fn add_pseudo_field(
  section: FieldSection,
  name: BitArray,
  value: BitArray,
) -> Result(FieldSection, Malformed) {
  case section.seen_regular_field, name {
    True, _name -> Error(PseudoHeaderAfterRegular)

    False, <<":method">> -> {
      use method <- set_unique_pseudo_field(section.method, value, False)
      Ok(FieldSection(..section, method:))
    }

    False, <<":scheme">> -> {
      use scheme <- set_unique_pseudo_field(section.scheme, value, False)
      Ok(FieldSection(..section, scheme:))
    }

    False, <<":authority">> -> {
      use authority <- set_unique_pseudo_field(section.authority, value, True)
      Ok(FieldSection(..section, authority:))
    }

    False, <<":path">> -> {
      use path_and_query <- set_unique_pseudo_field(
        section.path_and_query,
        value,
        True,
      )
      Ok(FieldSection(..section, path_and_query:))
    }

    False, <<":protocol">> -> {
      use protocol <- set_unique_pseudo_field(section.protocol, value, True)
      Ok(FieldSection(..section, protocol:))
    }

    False, _unknown -> Error(UnknownPseudoHeader)
  }
}

fn set_unique_pseudo_field(
  current: option.Option(BitArray),
  value: BitArray,
  validate_value_bytes: Bool,
  set: fn(option.Option(BitArray)) -> Result(FieldSection, Malformed),
) -> Result(FieldSection, Malformed) {
  case current, value {
    Some(_current), _value -> Error(DuplicatePseudoHeader)
    None, <<>> -> Error(MissingPseudoHeader)

    None, _value ->
      case !validate_value_bytes || valid_field_value(value) {
        True -> set(Some(value))
        False -> Error(InvalidFieldValue)
      }
  }
}

// Regular fields --------------------------------------------------------------

type FieldKind {
  Header
  Trailer
}

fn add_regular_field(
  section: FieldSection,
  name: BitArray,
  value: BitArray,
  kind: FieldKind,
) -> Result(FieldSection, Malformed) {
  use #(name, value) <- result.try(validate_field(name, value, kind))
  let section = FieldSection(..section, seen_regular_field: True)

  case name {
    "connection"
    | "keep-alive"
    | "proxy-connection"
    | "transfer-encoding"
    | "upgrade" -> Error(ConnectionSpecificField)
    "te" if value != "trailers" -> {
      let valid_te =
        kind == Header
        && field.lowercase_ascii(<<value:utf8>>) == <<"trailers">>

      case valid_te {
        True -> Ok(push_header(section, name, value))
        False -> Error(ConnectionSpecificField)
      }
    }

    "cookie" -> Ok(FieldSection(..section, cookies: [value, ..section.cookies]))

    "content-length" ->
      case section.content_length, target.parse_decimal(<<value:utf8>>) {
        None, Ok(length) ->
          FieldSection(..section, content_length: Some(length))
          |> push_header(name, value)
          |> Ok

        _duplicate, _parsed -> Error(InvalidContentLength)
      }

    "host" ->
      case section.host {
        None ->
          Ok(push_header(
            FieldSection(..section, host: Some(value)),
            name,
            value,
          ))

        Some(_host) -> Error(InvalidAuthority)
      }

    _name -> Ok(push_header(section, name, value))
  }
}

fn push_header(
  section: FieldSection,
  name: String,
  value: String,
) -> FieldSection {
  FieldSection(..section, headers: [#(name, value), ..section.headers])
}

fn validate_field(
  name: BitArray,
  value: BitArray,
  kind: FieldKind,
) -> Result(#(String, String), Malformed) {
  let valid_name = case kind {
    Header -> valid_initial_header_name(name)
    Trailer -> valid_field_name(name)
  }

  let valid_value = case kind {
    Header -> valid_initial_header_value(value)
    Trailer -> valid_field_value(value)
  }

  case valid_name, valid_value {
    True, True -> Ok(#(unsafe_to_string(name), unsafe_to_string(value)))
    False, _value -> Error(InvalidFieldName)
    True, False -> Error(InvalidFieldValue)
  }
}

@external(erlang, "ewe_ffi", "is_field_name")
fn valid_field_name(name: BitArray) -> Bool

@external(erlang, "ewe_ffi", "is_field_value")
fn valid_field_value(value: BitArray) -> Bool

@external(erlang, "ewe_ffi", "is_http2_header_name")
fn valid_initial_header_name(name: BitArray) -> Bool

@external(erlang, "ewe_ffi", "is_http2_header_value")
fn valid_initial_header_value(value: BitArray) -> Bool

@external(erlang, "ewe_ffi", "identity")
fn unsafe_to_string(bytes: BitArray) -> String
