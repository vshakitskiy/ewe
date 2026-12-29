import ewe/internal/http2/frame
import gleam/bit_array
import gleam/list
import gleam/option.{None, Some}

// Frame boundaries and flags --------------------------------------------------

pub fn partial_header_is_incomplete_test() -> Nil {
  assert decode(<<0:24, 0x0:8>>) == frame.NeedMoreData
}

pub fn partial_payload_is_incomplete_test() -> Nil {
  assert decode(<<5:24, 0x0:8, 0:8, 0:1, 1:31, "hi">>) == frame.NeedMoreData
}

pub fn decoding_preserves_bytes_after_the_frame_test() -> Nil {
  assert decode(<<raw(0x0, 0x0, 3, <<"hello">>):bits, "extra">>)
    == frame.Decoded(frame.Data(3, False, <<"hello">>, 5), <<"extra">>)
}

pub fn reserved_bit_is_ignored_test() -> Nil {
  assert decode(<<0:24, 0x0:8, 0x1:8, 1:1, 1:31>>)
    == frame.Decoded(frame.Data(1, True, <<>>, 0), <<>>)
}

pub fn unused_flags_are_ignored_test() -> Nil {
  assert decode(raw(0x6, 0xfe, 0, <<0:64>>))
    == frame.Decoded(frame.Ping(ack: False, data: <<0:64>>), <<>>)
}

pub fn frame_over_max_frame_size_is_frame_size_error_test() -> Nil {
  assert decode(<<16_385:24, 0x0:8, 0:8, 0:1, 1:31>>)
    == frame.ConnectionError(frame.FrameSizeError)
}

pub fn fixed_size_frames_of_wrong_length_are_frame_size_errors_test() -> Nil {
  use #(frame_type, stream_id, payload) <- list.each([
    #(0x3, 1, <<0:24>>),
    #(0x6, 0, <<0:32>>),
    #(0x8, 1, <<100:40>>),
  ])

  assert decode(raw(frame_type, 0x0, stream_id, payload))
    == frame.ConnectionError(frame.FrameSizeError)
}

// Stream identifiers ----------------------------------------------------------

pub fn stream_frames_on_stream_zero_are_protocol_errors_test() -> Nil {
  use #(frame_type, payload) <- list.each([
    #(0x0, <<>>),
    #(0x1, <<0x82>>),
    #(0x2, <<0:1, 1:31, 16:8>>),
    #(0x3, <<0:32>>),
    #(0x9, <<0x82>>),
  ])

  assert decode(raw(frame_type, 0x4, 0, payload))
    == frame.ConnectionError(frame.ProtocolError)
}

pub fn connection_frames_on_a_stream_are_protocol_errors_test() -> Nil {
  use #(frame_type, payload) <- list.each([
    #(0x4, <<>>),
    #(0x6, <<0:64>>),
    #(0x7, <<0:64>>),
  ])

  assert decode(raw(frame_type, 0x0, 1, payload))
    == frame.ConnectionError(frame.ProtocolError)
}

// DATA padding ----------------------------------------------------------------

pub fn padded_data_counts_padding_in_size_test() -> Nil {
  assert decode(raw(0x0, 0x8, 1, <<2, "hi", 0, 0>>))
    == frame.Decoded(frame.Data(1, False, <<"hi">>, 5), <<>>)
}

pub fn padding_as_long_as_the_payload_is_protocol_error_test() -> Nil {
  assert decode(raw(0x0, 0x8, 1, <<5, "hi", 0, 0>>))
    == frame.ConnectionError(frame.ProtocolError)
}

pub fn padded_frame_without_pad_length_is_frame_size_error_test() -> Nil {
  assert decode(raw(0x0, 0x8, 1, <<>>))
    == frame.ConnectionError(frame.FrameSizeError)
}

// Priority fields -------------------------------------------------------------

pub fn headers_priority_fields_are_stripped_test() -> Nil {
  assert decode(raw(0x1, 0x24, 3, <<1:1, 1:31, 16:8, 0x82>>))
    == frame.Decoded(frame.Headers(3, False, True, Some(1), <<0x82>>), <<>>)
}

pub fn headers_too_short_for_priority_is_frame_size_error_test() -> Nil {
  assert decode(raw(0x1, 0x24, 3, <<0, 0>>))
    == frame.ConnectionError(frame.FrameSizeError)
}

pub fn priority_of_wrong_length_is_a_stream_error_test() -> Nil {
  assert decode(<<raw(0x2, 0x0, 3, <<0:32>>):bits, "rest">>)
    == frame.StreamError(3, frame.FrameSizeError, <<"rest">>)
}

// SETTINGS frames -------------------------------------------------------------

pub fn settings_ack_with_payload_is_frame_size_error_test() -> Nil {
  assert decode(raw(0x4, 0x1, 0, <<0x1:16, 4096:32>>))
    == frame.ConnectionError(frame.FrameSizeError)
}

pub fn settings_not_a_multiple_of_six_is_frame_size_error_test() -> Nil {
  assert decode(raw(0x4, 0x0, 0, <<0x1:16, 4096:24>>))
    == frame.ConnectionError(frame.FrameSizeError)
}

pub fn unknown_setting_is_dropped_test() -> Nil {
  assert decode(raw(0x4, 0x0, 0, <<0xff:16, 1:32, 0x5:16, 20_000:32>>))
    == frame.Decoded(
      frame.Settings(ack: False, settings: [frame.MaxFrameSize(20_000)]),
      <<>>,
    )
}

pub fn invalid_setting_values_are_rejected_test() -> Nil {
  use #(identifier, value, error) <- list.each([
    #(0x2, 2, frame.ProtocolError),
    #(0x4, 2_147_483_648, frame.FlowControlError),
    #(0x5, 16_383, frame.ProtocolError),
    #(0x5, 16_777_216, frame.ProtocolError),
    #(0x8, 2, frame.ProtocolError),
  ])

  assert decode(raw(0x4, 0x0, 0, <<identifier:16, value:32>>))
    == frame.ConnectionError(error)
}

// Encoding and DATA headers ---------------------------------------------------

pub fn encoded_frames_decode_to_themselves_test() -> Nil {
  use sent <- list.each([
    frame.Data(1, True, <<"hi">>, 2),
    frame.Headers(1, False, True, None, <<0x82>>),
    frame.Headers(3, True, False, Some(1), <<0x82>>),
    frame.Priority(3, 1),
    frame.RstStream(1, frame.RefusedStream),
    frame.Settings(ack: False, settings: [
      frame.HeaderTableSize(0),
      frame.EnablePush(False),
      frame.MaxConcurrentStreams(100),
      frame.InitialWindowSize(1),
      frame.MaxFrameSize(16_384),
      frame.MaxHeaderListSize(8192),
      frame.EnableConnectProtocol(True),
    ]),
    frame.Settings(ack: True, settings: []),
    frame.PushPromise(1, 2, <<0x82>>),
    frame.Ping(ack: False, data: <<"12345678">>),
    frame.Goaway(5, frame.EnhanceYourCalm, <<"calm">>),
    frame.WindowUpdate(0, 1),
    frame.Continuation(1, True, <<0x82>>),
  ])

  assert decode(frame.encode(sent)) == frame.Decoded(sent, <<>>)
}

pub fn data_header_declares_a_payload_sent_separately_test() -> Nil {
  assert <<frame.data_header(1, True, 2):bits, "hi">>
    == frame.encode(frame.Data(1, True, <<"hi">>, 2))
}

// Frame helpers ---------------------------------------------------------------

fn raw(
  frame_type: Int,
  flags: Int,
  stream_id: Int,
  payload: BitArray,
) -> BitArray {
  <<
    bit_array.byte_size(payload):24,
    frame_type:8,
    flags:8,
    0:1,
    stream_id:31,
    payload:bits,
  >>
}

fn decode(bits: BitArray) -> frame.Decoded {
  frame.decode(bits, 16_384)
}
