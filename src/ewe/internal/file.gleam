import ewe/internal/connection
import gleam/bytes_tree
import gleam/dynamic
import gleam/int
import gleam/option
import gleam/result
import tup/socket

// Preparing file responses ----------------------------------------------------

pub type FileError {
  NotFound
  IsDirectory
  AccessDenied
  UnknownError
  InvalidOffset
  InvalidLimit
}

pub fn prepare(
  conn: connection.Connection,
  path: String,
  offset: option.Option(Int),
  limit: option.Option(Int),
) -> Result(connection.File, FileError) {
  case conn {
    connection.Http1(_conn) -> {
      use descriptor <- result.try(open(path))

      let file_range =
        size(descriptor)
        |> result.try(resolve_file_range(_, offset, limit))

      case file_range {
        Ok(#(offset, length)) ->
          Ok(connection.OpenFile(descriptor:, offset:, length:))

        Error(error) -> {
          close(descriptor)

          Error(error)
        }
      }
    }

    connection.Http2(_connection) -> {
      use file_size <- result.try(stat(path))
      let file_range = resolve_file_range(file_size, offset, limit)
      use #(offset, length) <- result.map(file_range)

      connection.PendingFile(path:, offset:, length:)
    }
  }
}

fn resolve_file_range(
  file_size: Int,
  offset: option.Option(Int),
  limit: option.Option(Int),
) -> Result(#(Int, Int), FileError) {
  let offset = option.unwrap(offset, 0)

  case offset >= 0 && offset <= file_size {
    False -> Error(InvalidOffset)

    True -> {
      let available = file_size - offset

      case limit {
        option.None -> Ok(#(offset, available))
        option.Some(limit) if limit < 0 -> Error(InvalidLimit)
        option.Some(limit) -> Ok(#(offset, int.min(limit, available)))
      }
    }
  }
}

// Releasing file responses ----------------------------------------------------

pub fn release_body(body: connection.Body) -> Nil {
  case body {
    connection.File(file) -> release(file)
    connection.Bytes(..)
    | connection.Text(..)
    | connection.Empty
    | connection.Streaming(..)
    | connection.Sse(..)
    | connection.Websocket(..) -> Nil
  }
}

pub fn release(file: connection.File) -> Nil {
  case file {
    connection.OpenFile(descriptor:, ..) -> close(descriptor)
    connection.PendingFile(..) -> Nil
  }
}

// Sending file ranges ---------------------------------------------------------

pub fn send_and_close(
  transport: socket.Transport,
  socket: socket.Socket,
  file: connection.File,
) -> Result(Nil, socket.SocketError) {
  case file {
    connection.OpenFile(descriptor:, offset:, length:) -> {
      let sent = send_range(transport, socket, descriptor, offset, length)
      close(descriptor)

      sent
    }

    connection.PendingFile(..) ->
      panic as "an unopened file cannot be written to an HTTP/1 socket"
  }
}

pub fn send_range(
  transport: socket.Transport,
  socket: socket.Socket,
  descriptor: connection.FileDescriptor,
  offset: Int,
  length: Int,
) -> Result(Nil, socket.SocketError) {
  case length, transport {
    0, _transport -> Ok(Nil)
    _length, socket.Tcp -> sendfile_range(descriptor, socket, offset, length)
    _length, socket.Ssl ->
      send_tls_range(transport, socket, descriptor, offset, length)
  }
}

@external(erlang, "ewe_ffi", "sendfile")
fn sendfile_range(
  descriptor: connection.FileDescriptor,
  socket: socket.Socket,
  offset: Int,
  length: Int,
) -> Result(Nil, socket.SocketError)

const tls_read_chunk_bytes = 65_536

fn send_tls_range(
  transport: socket.Transport,
  socket: socket.Socket,
  descriptor: connection.FileDescriptor,
  offset: Int,
  remaining: Int,
) -> Result(Nil, socket.SocketError) {
  case remaining {
    0 -> Ok(Nil)

    _remaining -> {
      let amount = int.min(remaining, tls_read_chunk_bytes)
      use data <- result.try(
        read(descriptor, offset, amount)
        |> result.replace_error(
          socket.Failure(dynamic.string("could not read the file")),
        ),
      )

      use Nil <- result.try(socket.send(
        transport,
        socket,
        bytes_tree.from_bit_array(data),
      ))

      send_tls_range(
        transport,
        socket,
        descriptor,
        offset + amount,
        remaining - amount,
      )
    }
  }
}

// File operations -------------------------------------------------------------

@external(erlang, "ewe_ffi", "file_open")
pub fn open(path: String) -> Result(connection.FileDescriptor, FileError)

@external(erlang, "ewe_ffi", "file_stat")
fn stat(path: String) -> Result(Int, FileError)

@external(erlang, "ewe_ffi", "file_size")
fn size(descriptor: connection.FileDescriptor) -> Result(Int, FileError)

@external(erlang, "ewe_ffi", "file_read")
pub fn read(
  descriptor: connection.FileDescriptor,
  offset: Int,
  length: Int,
) -> Result(BitArray, FileError)

@external(erlang, "ewe_ffi", "file_read_range")
pub fn read_range(
  path: String,
  offset: Int,
  length: Int,
) -> Result(BitArray, FileError)

@external(erlang, "ewe_ffi", "file_close")
pub fn close(descriptor: connection.FileDescriptor) -> Nil
