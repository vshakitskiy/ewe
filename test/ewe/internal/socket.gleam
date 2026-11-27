pub type Socket

pub type ReceiveError {
  Timeout
  Closed
  UnexpectedSocketError
}

@external(erlang, "ewe_http2_client_ffi", "connect")
pub fn connect(port: Int) -> Result(Socket, Nil)

@external(erlang, "ewe_http2_client_ffi", "send")
pub fn send(socket: Socket, bits: BitArray) -> Result(Nil, Nil)

@external(erlang, "ewe_http2_client_ffi", "recv")
pub fn receive_bytes(
  socket: Socket,
  timeout: Int,
) -> Result(BitArray, ReceiveError)

@external(erlang, "ewe_http2_client_ffi", "close")
pub fn close(socket: Socket) -> Nil
