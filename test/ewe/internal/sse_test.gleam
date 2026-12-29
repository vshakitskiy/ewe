import ewe/internal/sse
import gleam/bit_array
import gleam/bytes_tree
import gleam/option.{Some}

pub fn multiline_data_becomes_repeated_fields_test() -> Nil {
  let event = sse.Event(..sse.new(), data: Some("one\ntwo\r\nthree\rfour"))

  assert encode(event) == "data: one\ndata: two\ndata: three\ndata: four\n\n"
}

pub fn breaks_are_stripped_from_single_line_fields_test() -> Nil {
  let event =
    sse.Event(
      ..sse.new(),
      data: Some("payload"),
      name: Some("up\ndata: forged"),
      id: Some("a\rb"),
    )

  assert encode(event) == "event: updata: forged\nid: ab\ndata: payload\n\n"
}

fn encode(event: sse.Event) -> String {
  let assert Ok(encoded) =
    sse.encode(event)
    |> bytes_tree.to_bit_array
    |> bit_array.to_string

  encoded
}
