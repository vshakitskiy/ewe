import ewe/internal/connection
import ewe/internal/http1/connection as http1
import ewe/internal/http1/encoder
import ewe/internal/http1/parser
import gleam/bit_array
import gleam/bytes_tree
import gleam/http
import gleam/http/response
import gleam/list
import gleam/option
import gleam/result
import gleam/string

// Response headers and body policy --------------------------------------------

pub fn handler_content_length_is_dropped_test() -> Nil {
  let #(head, _body_plan) =
    encode(200, [#("content-length", "999")], connection.Text("hello"))

  let length_fields =
    string.split(head, "\r\n")
    |> list.filter(string.starts_with(_, "content-length:"))

  assert length_fields == ["content-length: 5"]
}

pub fn no_content_carries_no_framing_or_body_test() -> Nil {
  let #(head, body_plan) = encode(204, [], connection.Text("hi"))

  assert !string.contains(head, "\r\ncontent-length:")
  assert body_plan == encoder.NoBody
}

pub fn not_modified_carries_no_body_test() -> Nil {
  let #(head, body_plan) = encode(304, [], connection.Text("hi"))

  assert !string.contains(head, "\r\ncontent-length:")
  assert body_plan == encoder.NoBody
}

pub fn date_is_the_current_time_test() -> Nil {
  let #(head, _body_plan) = encode(200, [], connection.Text("hello"))

  let assert Ok(date) =
    string.split(head, "\r\n")
    |> list.find_map(fn(line) {
      case line {
        "date: " <> value -> Ok(value)
        _line -> Error(Nil)
      }
    })

  let assert Ok(age) = date_age(date)

  assert age >= 0 && age <= 2
}

@external(erlang, "ewe_test_ffi", "date_age")
fn date_age(date: String) -> Result(Int, Nil)

fn encode(
  status: Int,
  headers: List(#(String, String)),
  body: connection.Body,
) -> #(String, encoder.ResponseBodyPlan) {
  let response = response.Response(status:, headers:, body:)

  let assert Ok(#(encoded, _date_cache)) =
    encoder.encode_response(
      response,
      http.Get,
      parser.Http11,
      http1.KeepAlive,
      option.None,
    )

  let assert Ok(text) =
    bytes_tree.to_bit_array(encoded.head)
    |> bit_array.to_string

  #(text, encoded.body_plan)
}

// Status validation -----------------------------------------------------------

pub fn informational_status_refused_test() -> Nil {
  assert encode_status(100) == Error(encoder.InvalidStatus(100))
}

pub fn response_status_outside_the_valid_range_is_rejected_test() -> Nil {
  assert encode_status(42) == Error(encoder.InvalidStatus(42))
  assert encode_status(600) == Error(encoder.InvalidStatus(600))
}

fn encode_status(status: Int) -> Result(Nil, encoder.EncodeError) {
  response.Response(status:, headers: [], body: connection.Empty)
  |> encoder.encode_response(
    http.Get,
    parser.Http11,
    http1.KeepAlive,
    option.None,
  )
  |> result.replace(Nil)
}

// Stream framing --------------------------------------------------------------

pub fn chunk_is_framed_with_its_size_test() -> Nil {
  let chunk = bytes_tree.from_bit_array(<<"hello world!">>)
  let framed = encoder.frame_stream_chunk(chunk, http1.ChunkedStream)

  assert bytes_tree.to_bit_array(framed) == <<"C\r\nhello world!\r\n">>
}

pub fn stream_framing_preserves_segmented_chunks_test() -> Nil {
  let segmented =
    bytes_tree.from_bit_array(<<"ab">>) |> bytes_tree.append(<<"cd">>)

  list.each(
    [
      #(bytes_tree.new(), <<>>, <<>>),
      #(bytes_tree.from_bit_array(<<"x">>), <<"x">>, <<"1\r\nx\r\n">>),
      #(segmented, <<"abcd">>, <<"4\r\nabcd\r\n">>),
    ],
    fn(chunk) {
      let #(tree, plain, chunked) = chunk

      let close_delimited =
        encoder.frame_stream_chunk(tree, http1.CloseDelimitedStream)
        |> bytes_tree.to_bit_array

      let chunk_framed =
        encoder.frame_stream_chunk(tree, http1.ChunkedStream)
        |> bytes_tree.to_bit_array

      assert close_delimited == plain
      assert chunk_framed == chunked
    },
  )
}
