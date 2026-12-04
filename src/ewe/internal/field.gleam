import gleam/list

pub fn has_token(value: BitArray, token: BitArray) -> Bool {
  value == token || list.contains(split_comma_list(value), token)
}

fn split_comma_list(value: BitArray) -> List(BitArray) {
  split_comma(value) |> list.map(trim_ows)
}

@external(erlang, "ewe_ffi", "split_comma")
pub fn split_comma(value: BitArray) -> List(BitArray)

@external(erlang, "ewe_ffi", "trim_whitespace")
pub fn trim_ows(bits: BitArray) -> BitArray

@external(erlang, "ewe_ffi", "find_unsafe_header_byte")
pub fn find_forbidden_response_byte(value: String) -> Result(Int, Nil)

@external(erlang, "ewe_ffi", "lowercase_ascii")
pub fn lowercase_ascii(bits: BitArray) -> BitArray
