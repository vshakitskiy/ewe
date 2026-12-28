import gleam/list
import gleam/result

pub fn has_token(value: BitArray, token: BitArray) -> Bool {
  value == token
  || {
    let tokens = split_comma(value) |> list.map(trim_ows)

    list.contains(tokens, token)
  }
}

@external(erlang, "ewe_ffi", "split_comma")
pub fn split_comma(value: BitArray) -> List(BitArray)

@external(erlang, "ewe_ffi", "trim_whitespace")
pub fn trim_ows(bits: BitArray) -> BitArray

@external(erlang, "ewe_ffi", "find_unsafe_header_byte")
pub fn find_forbidden_response_byte(value: String) -> Result(Int, Nil)

@external(erlang, "ewe_ffi", "lowercase_ascii")
pub fn lowercase_ascii(bits: BitArray) -> BitArray

pub fn has_continue_expectation(value: BitArray) -> Bool {
  scan_expectations(lowercase_ascii(value))
}

fn scan_expectations(value: BitArray) -> Bool {
  case value {
    <<" ", rest:bits>> | <<"\t", rest:bits>> -> scan_expectations(rest)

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
    <<",", rest:bits>> if !quoted -> scan_expectations(rest)
    <<"\\", _escaped, rest:bits>> if quoted -> next_expectation(rest, quoted)
    <<"\"", rest:bits>> -> next_expectation(rest, !quoted)
    <<_byte, rest:bits>> -> next_expectation(rest, quoted)
    _end -> False
  }
}

pub fn response_trailers(
  trailers: List(#(String, String)),
) -> Result(List(#(String, String)), Nil) {
  use fields <- result.map(
    list.try_fold(trailers, [], fn(fields, trailer) {
      let #(name, value) = trailer
      case
        find_forbidden_response_byte(name),
        find_forbidden_response_byte(value)
      {
        Error(Nil), Error(Nil) ->
          case lowercase_ascii(<<name:utf8>>) {
            <<":", _pseudo:bits>>
            | <<"connection">>
            | <<"keep-alive">>
            | <<"proxy-connection">>
            | <<"upgrade">>
            | <<"content-length">>
            | <<"transfer-encoding">>
            | <<"trailer">>
            | <<"te">>
            | <<"host">>
            | <<"date">> -> Ok(fields)
            _name -> Ok([trailer, ..fields])
          }
        _name, _value -> Error(Nil)
      }
    }),
  )
  list.reverse(fields)
}
