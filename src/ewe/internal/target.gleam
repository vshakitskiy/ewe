import gleam/bit_array
import gleam/http
import gleam/option.{None, Some}
import gleam/result

const ascii_zero = 48

const ascii_nine = 57

const ascii_upper_a = 65

const ascii_upper_z = 90

const ascii_lower_a = 97

const ascii_lower_z = 122

const ascii_upper_f = 70

const ascii_lower_f = 102

const ascii_colon = 58

const max_port = 65_535

const ascii_exclamation = 33

const ascii_dollar = 36

const ascii_ampersand = 38

const ascii_apostrophe = 39

const ascii_open_paren = 40

const ascii_close_paren = 41

const ascii_asterisk = 42

const ascii_plus = 43

const ascii_comma = 44

const ascii_semicolon = 59

const ascii_equals = 61

const ascii_dot = 46

const ascii_underscore = 95

const ascii_tilde = 126

const ascii_hyphen = 45

pub fn split_authority_host(
  value: BitArray,
) -> Result(#(BitArray, option.Option(Int)), Nil) {
  use parsed <- result.try(split_host_port(value))
  case is_valid_uri_host(parsed.0) {
    True -> Ok(parsed)
    False -> Error(Nil)
  }
}

fn split_host_port(
  value: BitArray,
) -> Result(#(BitArray, option.Option(Int)), Nil) {
  case value {
    <<"[", _remaining:bits>> -> split_bracketed_host(value)

    _value ->
      case find_colon(value) {
        Error(Nil) -> Ok(#(value, None))

        Ok(position) -> {
          let size = bit_array.byte_size(value)
          let assert <<
            host:bytes-size(position),
            ":",
            port:bytes-size(size - position - 1),
          >> = value

          case parse_port(port) {
            Ok(port) -> Ok(#(host, Some(port)))
            Error(Nil) -> Error(Nil)
          }
        }
      }
  }
}

fn split_bracketed_host(
  value: BitArray,
) -> Result(#(BitArray, option.Option(Int)), Nil) {
  case find_close_bracket(value) {
    Error(Nil) -> Error(Nil)

    Ok(position) -> {
      let size = bit_array.byte_size(value)
      let assert <<
        host:bytes-size(position + 1),
        remaining:bytes-size(size - position - 1),
      >> = value

      case remaining {
        <<>> -> Ok(#(host, None))

        <<":", port:bits>> ->
          case parse_port(port) {
            Ok(port) -> Ok(#(host, Some(port)))
            Error(Nil) -> Error(Nil)
          }

        _remaining -> Error(Nil)
      }
    }
  }
}

fn parse_port(bits: BitArray) -> Result(Int, Nil) {
  case parse_decimal(bits) {
    Ok(port) if port <= max_port -> Ok(port)
    Ok(_port) | Error(Nil) -> Error(Nil)
  }
}

pub fn parse_decimal(bits: BitArray) -> Result(Int, Nil) {
  case bits {
    <<byte, remaining:bits>> if byte >= ascii_zero && byte <= ascii_nine ->
      parse_decimal_digits(remaining, byte - ascii_zero)
    _bits -> Error(Nil)
  }
}

fn parse_decimal_digits(bits: BitArray, acc: Int) -> Result(Int, Nil) {
  case bits {
    <<byte, remaining:bits>> if byte >= ascii_zero && byte <= ascii_nine ->
      parse_decimal_digits(remaining, acc * 10 + { byte - ascii_zero })
    <<>> -> Ok(acc)
    _bits -> Error(Nil)
  }
}

const ascii_space = 32

const ascii_delete = 127

pub fn valid_request_target(target: BitArray) -> Bool {
  case target {
    <<"#", _fragment:bits>> -> False
    <<byte, rest:bits>> if byte > ascii_space && byte != ascii_delete ->
      valid_request_target(rest)
    <<>> -> True
    _invalid -> False
  }
}

pub fn has_request_path_form(method: http.Method, path: String) -> Bool {
  case path, method {
    "*", http.Options -> True
    "/" <> _remaining, _method -> True
    _path, _method -> False
  }
}

@external(erlang, "ewe_ffi", "find_colon")
fn find_colon(bits: BitArray) -> Result(Int, Nil)

@external(erlang, "ewe_ffi", "find_close_bracket")
fn find_close_bracket(bits: BitArray) -> Result(Int, Nil)

/// Checks the host component after any port has been split off.
fn is_valid_uri_host(host: BitArray) -> Bool {
  case host {
    <<"[", rest:bits>> -> {
      let size = bit_array.byte_size(rest) - 1
      case rest {
        <<literal:bytes-size(size), "]">> ->
          case literal {
            <<"v", version:bits>> | <<"V", version:bits>> ->
              ipvfuture_version(version, False)
            _ipv6 -> is_ipv6_literal(literal)
          }

        _malformed -> False
      }
    }

    _registered_name -> valid_reg_name(host)
  }
}

fn valid_reg_name(host: BitArray) -> Bool {
  case host {
    <<byte, rest:bits>>
      if byte >= ascii_zero
      && byte <= ascii_nine
      || byte >= ascii_upper_a
      && byte <= ascii_upper_z
      || byte >= ascii_lower_a
      && byte <= ascii_lower_z
    -> valid_reg_name(rest)
    <<"%", first, second, rest:bits>> ->
      is_hex(first) && is_hex(second) && valid_reg_name(rest)
    <<byte, rest:bits>> -> host_punctuation(byte) && valid_reg_name(rest)
    <<>> -> True
    _partial_byte -> False
  }
}

fn ipvfuture_version(version_tail: BitArray, seen_hex_digit: Bool) -> Bool {
  case version_tail {
    <<".", address:bits>> if seen_hex_digit && address != <<>> ->
      ipvfuture_address(address)
    <<byte, rest:bits>> -> is_hex(byte) && ipvfuture_version(rest, True)
    _invalid -> False
  }
}

fn ipvfuture_address(address: BitArray) -> Bool {
  case address {
    <<byte, rest:bits>>
      if byte >= ascii_zero
      && byte <= ascii_nine
      || byte >= ascii_upper_a
      && byte <= ascii_upper_z
      || byte >= ascii_lower_a
      && byte <= ascii_lower_z
      || byte == ascii_colon
    -> ipvfuture_address(rest)
    <<byte, rest:bits>> -> host_punctuation(byte) && ipvfuture_address(rest)
    <<>> -> True
    _partial_byte -> False
  }
}

// The punctuation in RFC 3986 unreserved and sub-delims.
fn host_punctuation(byte: Int) -> Bool {
  case byte {
    byte
      if byte == ascii_exclamation
      || byte == ascii_dollar
      || byte == ascii_ampersand
      || byte == ascii_apostrophe
      || byte == ascii_open_paren
      || byte == ascii_close_paren
      || byte == ascii_asterisk
      || byte == ascii_plus
      || byte == ascii_comma
      || byte == ascii_semicolon
      || byte == ascii_equals
      || byte == ascii_dot
      || byte == ascii_underscore
      || byte == ascii_tilde
      || byte == ascii_hyphen
    -> True
    _other -> False
  }
}

fn is_hex(byte: Int) -> Bool {
  byte >= ascii_zero
  && byte <= ascii_nine
  || byte >= ascii_upper_a
  && byte <= ascii_upper_f
  || byte >= ascii_lower_a
  && byte <= ascii_lower_f
}

@external(erlang, "ewe_ffi", "is_ipv6_literal")
fn is_ipv6_literal(literal: BitArray) -> Bool
