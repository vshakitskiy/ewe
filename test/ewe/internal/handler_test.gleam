import ewe/internal/handler

pub fn http2_preface_leaves_the_following_settings_frame_test() -> Nil {
  let settings_prefix = <<0, 0, 0, 4, 0>>
  let buffer = <<"PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n", settings_prefix:bits>>

  assert handler.detect_http2_preface(buffer)
    == handler.Http2Preface(settings_prefix)
}

pub fn partial_http2_preface_needs_more_data_test() -> Nil {
  let partial_preface = <<"PRI * HTTP/2">>
  let complete_preface = <<"PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n">>

  assert handler.detect_http2_preface(partial_preface) == handler.NeedMoreData
  assert handler.detect_http2_preface(complete_preface)
    == handler.Http2Preface(<<>>)
}

pub fn ordinary_http1_request_diverges_immediately_test() -> Nil {
  let buffer = <<"GET / HTTP/1.1\r\nHost: example.com\r\n\r\n">>

  assert handler.detect_http2_preface(buffer) == handler.NotHttp2
}

pub fn preface_lookalike_diverging_partway_test() -> Nil {
  let buffer = <<"PRI / HTTP/1.1\r\n\r\n">>

  assert handler.detect_http2_preface(buffer) == handler.NotHttp2
}

pub fn preface_diverging_after_pri_line_is_invalid_http2_test() -> Nil {
  let buffer = <<"PRI * HTTP/2.0\r\n\r\nXX\r\n\r\n">>

  assert handler.detect_http2_preface(buffer) == handler.InvalidHttp2Preface
}
