import ewe/internal/file
import ewe/internal/http2/connection as http2
import ewe/internal/http2/outbox
import gleam/bytes_tree

// Byte ranges -----------------------------------------------------------------

pub fn small_pieces_are_joined_into_one_frame_test() -> Nil {
  let box =
    outbox.new()
    |> outbox.push(outbox.bytes(<<"ab">>))
    |> outbox.push(outbox.bytes(<<"cd">>))
    |> outbox.push(outbox.bytes(<<"ef">>))

  let #(bytes, size, response_end, rest) = take_bytes(box, 5)

  assert bytes == <<"abcde">>
  assert size == 5
  assert response_end == http2.MoreData
  assert outbox.queued_bytes(rest) == 1

  let #(bytes, _size, _response_end, rest) = take_bytes(rest, 5)

  assert bytes == <<"f">>
  assert outbox.queued_bytes(rest) == 0
}

pub fn the_last_piece_of_a_finished_body_ends_it_test() -> Nil {
  let box =
    outbox.new()
    |> outbox.push(outbox.bytes(<<"abcdef">>))
    |> outbox.end_input

  let #(_first, _first_size, first_end, rest) = take_bytes(box, 4)
  let #(final, _final_size, final_end, _empty) = take_bytes(rest, 4)

  assert first_end == http2.MoreData
  assert final == <<"ef">>
  assert final_end == http2.EndStream
}

// File ranges -----------------------------------------------------------------

pub fn a_file_is_sent_from_disk_for_large_frames_test() -> Nil {
  let assert Ok(handle) = file.open("gleam.toml")

  let box =
    outbox.new()
    |> outbox.push(outbox.File(handle, offset: 5, length: 100_000))

  let assert Ok(#(
    outbox.File(offset: 5, length: 65_536, ..),
    http2.MoreData,
    rest,
  )) = outbox.take(box, 65_536, file.read)

  assert outbox.queued_bytes(rest) == 100_000 - 65_536

  file.close(handle)
}

pub fn a_file_is_read_into_memory_for_small_frames_test() -> Nil {
  let assert Ok(handle) = file.open("gleam.toml")
  let assert Ok(expected) = file.read_range("gleam.toml", 5, 20)

  let box =
    outbox.new()
    |> outbox.push(outbox.File(handle, offset: 5, length: 20))
    |> outbox.end_input

  let #(first, _size, response_end, rest) = take_bytes(box, 12)

  assert response_end == http2.MoreData

  let #(second, _size, response_end, rest) = take_bytes(rest, 12)

  assert response_end == http2.EndStream
  assert outbox.queued_bytes(rest) == 0
  assert <<first:bits, second:bits>> == expected

  file.close(handle)
}

fn take_bytes(
  box: outbox.Outbox,
  limit: Int,
) -> #(BitArray, Int, http2.ResponseEnd, outbox.Outbox) {
  let assert Ok(#(outbox.Bytes(bytes:, size:), response_end, rest)) =
    outbox.take(box, limit, file.read)

  #(bytes_tree.to_bit_array(bytes), size, response_end, rest)
}
