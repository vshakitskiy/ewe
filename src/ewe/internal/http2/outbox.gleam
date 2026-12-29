import ewe/internal/connection
import ewe/internal/http2/connection as http2
import ewe/internal/queue
import gleam/bit_array
import gleam/bytes_tree
import gleam/int
import gleam/result

// Queued output ---------------------------------------------------------------

pub opaque type Outbox {
  Outbox(
    items: queue.Queue(Piece),
    queued_bytes: Int,
    response_end: http2.ResponseEnd,
  )
}

pub type Piece {
  Bytes(bytes: bytes_tree.BytesTree, size: Int)
  File(descriptor: connection.FileDescriptor, offset: Int, length: Int)
}

pub fn new() -> Outbox {
  Outbox(items: queue.new(), queued_bytes: 0, response_end: http2.MoreData)
}

pub fn push(outbox: Outbox, piece: Piece) -> Outbox {
  case piece_size(piece) {
    0 -> outbox

    size ->
      Outbox(
        ..outbox,
        items: queue.push(outbox.items, piece),
        queued_bytes: outbox.queued_bytes + size,
      )
  }
}

pub fn end_input(outbox: Outbox) -> Outbox {
  with_response_end(outbox, http2.EndStream)
}

pub fn with_response_end(
  outbox: Outbox,
  response_end: http2.ResponseEnd,
) -> Outbox {
  case response_end {
    http2.MoreData -> outbox
    http2.EndStream | http2.Trailers(_fields) -> Outbox(..outbox, response_end:)
  }
}

pub fn queued_bytes(outbox: Outbox) -> Int {
  outbox.queued_bytes
}

pub fn is_input_ended(outbox: Outbox) -> Bool {
  outbox.response_end != http2.MoreData
}

// Taking data for a frame -----------------------------------------------------

const file_read_chunk_bytes = 65_536

pub fn take(
  outbox: Outbox,
  limit: Int,
  read: fn(connection.FileDescriptor, Int, Int) -> Result(BitArray, error),
) -> Result(#(Piece, http2.ResponseEnd, Outbox), error) {
  case queue.pop(outbox.items) {
    Error(Nil) -> Ok(#(Bytes(bytes_tree.new(), 0), outbox.response_end, outbox))

    Ok(#(File(descriptor:, offset:, length:), items))
      if limit >= file_read_chunk_bytes
    -> {
      let taken = int.min(length, limit)
      let items =
        requeue_file_remainder(items, descriptor, offset, taken, length)

      Ok(account_for_taken_piece(outbox, File(descriptor, offset, taken), items))
    }

    Ok(#(File(descriptor:, offset:, length:), items)) -> {
      let size = int.min(length, file_read_chunk_bytes)
      use bits <- result.try(read(descriptor, offset, size))

      let items =
        requeue_file_remainder(items, descriptor, offset, size, length)

      Outbox(..outbox, items: queue.push_front(items, bytes(bits)))
      |> take(limit, read)
    }

    Ok(#(Bytes(bytes:, size:), items)) -> {
      let #(bytes, size, items) =
        coalesce_byte_pieces(bytes_tree.new(), 0, bytes, size, items, limit)

      Ok(account_for_taken_piece(outbox, Bytes(bytes, size), items))
    }
  }
}

fn requeue_file_remainder(
  items: queue.Queue(Piece),
  descriptor: connection.FileDescriptor,
  offset: Int,
  taken: Int,
  length: Int,
) -> queue.Queue(Piece) {
  case length - taken {
    0 -> items
    left -> queue.push_front(items, File(descriptor, offset + taken, left))
  }
}

fn coalesce_byte_pieces(
  acc: bytes_tree.BytesTree,
  acc_size: Int,
  bytes: bytes_tree.BytesTree,
  size: Int,
  items: queue.Queue(Piece),
  limit: Int,
) -> #(bytes_tree.BytesTree, Int, queue.Queue(Piece)) {
  let room_bytes = limit - acc_size

  case size <= room_bytes {
    True -> {
      let acc = bytes_tree.append_tree(acc, bytes)
      let acc_size = acc_size + size

      case queue.pop(items) {
        Ok(#(Bytes(bytes:, size:), rest)) if acc_size < limit ->
          coalesce_byte_pieces(acc, acc_size, bytes, size, rest, limit)
        Ok(_next) | Error(Nil) -> #(acc, acc_size, items)
      }
    }

    False -> {
      let assert <<head:bytes-size(room_bytes), rest:bits>> =
        bytes_tree.to_bit_array(bytes)
      let rest = Bytes(bytes_tree.from_bit_array(rest), size - room_bytes)

      #(bytes_tree.append(acc, head), limit, queue.push_front(items, rest))
    }
  }
}

fn account_for_taken_piece(
  outbox: Outbox,
  taken: Piece,
  items: queue.Queue(Piece),
) -> #(Piece, http2.ResponseEnd, Outbox) {
  let queued_bytes = outbox.queued_bytes - piece_size(taken)
  let response_end = case queued_bytes {
    0 -> outbox.response_end
    _remaining -> http2.MoreData
  }

  #(taken, response_end, Outbox(..outbox, items:, queued_bytes:))
}

pub fn piece_size(piece: Piece) -> Int {
  case piece {
    Bytes(size:, ..) -> size
    File(length:, ..) -> length
  }
}

pub fn bytes(bits: BitArray) -> Piece {
  Bytes(bytes_tree.from_bit_array(bits), bit_array.byte_size(bits))
}
