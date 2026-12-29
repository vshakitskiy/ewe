import alpacki
import ewe/internal/http2/encoder
import gleam/list

const date = <<"now">>

// Response fields and indexing ------------------------------------------------

pub fn response_fields_replace_reserved_fields_and_preserve_regular_fields_test() -> Nil {
  let assert Ok(fields) =
    encoder.response_fields(
      200,
      [
        #("content-type", "text/plain"),
        #("connection", "close"),
        #("keep-alive", "5"),
        #("transfer-encoding", "chunked"),
        #("te", "trailers"),
        #("upgrade", "h2c"),
        #(":path", "/"),
        #("date", "stale"),
        #("content-length", "999"),
        #("x-ok", "v"),
      ],
      encoder.SetLength(5),
      False,
      date,
    )

  let field_values = list.map(fields, fn(field) { #(field.name, field.value) })

  assert field_values
    == [
      #(<<":status">>, <<"200">>),
      #(<<"date">>, <<"now">>),
      #(<<"content-length">>, <<"5">>),
      #(<<"content-type">>, <<"text/plain">>),
      #(<<"x-ok">>, <<"v">>),
    ]
}

pub fn unsafe_header_is_refused_test() -> Nil {
  use #(name, value) <- list.each([
    #("x-a", "a\r\nb"),
    #("x-a", "a\u{0}b"),
    #("x-a\n", "b"),
  ])

  let headers = [#(name, value)]
  let encoded =
    encoder.response_fields(200, headers, encoder.SetLength(0), False, date)

  assert encoded == Error(encoder.UnsafeHeader(name))
}

pub fn set_cookie_is_never_indexed_test() -> Nil {
  let assert Ok(fields) =
    encoder.response_fields(
      200,
      [#("set-cookie", "secret")],
      encoder.SetLength(1),
      False,
      date,
    )

  let assert Ok(field) =
    list.find(fields, fn(field) { field.name == <<"set-cookie">> })

  assert field.indexing == alpacki.NeverIndexed
}

// Content-Length --------------------------------------------------------------

pub fn unknown_length_preserves_the_handlers_content_length_test() -> Nil {
  let assert Ok(fields) =
    encoder.response_fields(
      200,
      [#("content-length", "10")],
      encoder.PreserveLength,
      False,
      date,
    )

  assert list.any(fields, fn(field) {
    field.name == <<"content-length">> && field.value == <<"10">>
  })
}

pub fn omitted_length_removes_the_handlers_content_length_test() -> Nil {
  let assert Ok(fields) =
    encoder.response_fields(
      204,
      [#("content-length", "10")],
      encoder.OmitLength,
      False,
      date,
    )

  assert !list.any(fields, fn(field) { field.name == <<"content-length">> })
}

pub fn connect_omits_length_only_on_success_test() -> Nil {
  let headers = [#("content-length", "7")]

  let assert Ok(success) =
    encoder.response_fields(200, headers, encoder.PreserveLength, True, date)
  let assert Ok(failure) =
    encoder.response_fields(403, headers, encoder.SetLength(2), True, date)

  assert !list.any(success, fn(field) { field.name == <<"content-length">> })
  assert list.any(failure, fn(field) {
    field.name == <<"content-length">> && field.value == <<"2">>
  })
}
