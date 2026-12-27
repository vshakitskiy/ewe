%% Erlang FFI for Ewe. Provides runtime and file operations, HTTP parsing and
%% validation and SSE encoding helpers.

%% Some may ask: why is some of the HTTP parsing logic implemented in Erlang
%% rather than Gleam? This is a Gleam web server after all!
%%
%% The reason is performance. The equivalent Gleam implementations I tested were 
%% either slower or consumed more heap space. Erlang gives us the direct access 
%% to OTP's binary search operations and allows for efficient byte scanning.

-module(ewe_ffi).

-include_lib("kernel/include/file.hrl").

-on_load init/0.

-export([
    % Process and runtime operations
    identity/1,
    rescue_handler/1,
    parent_pid/0,
    exit_self/1,
    monotonic_ms/0,
    message_queue_length/0,
    queue_pop/1,

    % HTTP/2 stream and connection handling
    is_shutdown/1,
    reply_to_supervisor_call/3,
    recv_or_exit/1,
    recv_or_exit/2,

    % File operations
    file_stat/1,
    file_open/1,
    file_size/1,
    file_read/3,
    file_read_range/3,
    file_close/1,
    sendfile/4,

    % HTTP response date
    gnomon_stamp/0,

    % Request target parsing
    find_colon/1,
    find_space/1,
    find_question/1,
    find_close_bracket/1,
    find_authority_end/1,
    split_query/1,
    is_ipv6_literal/1,

    % HTTP/1 message framing
    split_line/2,
    valid_chunk_extensions/1,

    % HTTP field handling
    find_unsafe_header_byte/1,
    split_comma/1,
    lowercase_ascii/1,
    trim_whitespace/1,
    is_request_field_value/1,
    is_http2_header_name/1,
    is_http2_header_value/1,
    is_field_name/1,
    is_field_value/1,

    % Server-sent events
    split_breaks/1,
    strip_breaks/1
]).

% Byte scanning

%% The HTTP parsers search for delimiters and validate byte ranges using integer
%% arithmetic on seven bytes at a time.

%% Seven bytes allow the arithmetic to stay within small integers on a 64-bit
%% BEAM.
-define(PACKED_BYTES, 7).

%% Width in bits of the integer extracted by the byte scanners.
-define(PACKED_BITS, (?PACKED_BYTES * 8)).

%% Isolates the most significant bit of each byte in a comparison result.
-define(HIGH_BITS, 16#80808080808080).

%% Repeats a comparison value across seven bytes by multiplication.
-define(LOW_BITS, 16#01010101010101).

%% Tests whether any of the seven bytes in W is below Limit (1..128) returning a
%% nonzero value on a match.
%%
%% For example searching for bytes below 16#21 in "Host: x":
%%
%%     W                   48 6F 73 74 3A 20 78
%%     Limit * LOW_BITS    21 21 21 21 21 21 21
%%     Difference          27 4E 52 53 18 FF 57
%%     Masked difference   00 00 00 00 00 80 00
-define(
  HAS_LESS(W, Limit),
  (((W) - (Limit) * ?LOW_BITS) band (bnot (W)) band ?HIGH_BITS)
).

%% Tests whether any of the seven bytes in W equals Byte (0..255) returning a
%% nonzero value on a match.
%%
%% XOR with the repeated search byte produces zeros for matching bytes. 
%% HAS_LESS with a limit of 1 detects their presence.
%%
%% For example searching for LF in "Host:\r\n":
%%
%%     W                   48 6F 73 74 3A 0D 0A
%%     Byte * LOW_BITS     0A 0A 0A 0A 0A 0A 0A
%%     XOR                 42 65 79 7E 30 07 00
-define(HAS_BYTE(W, Byte), ?HAS_LESS((W) bxor ((Byte) * ?LOW_BITS), 1)).

% Pattern initialization

%% Compiles the shared search patterns when the module is loaded.
init() ->
  %% Forbidden ASCII bytes checked alongside UTF-8 validation of HTTP/1 values.
  {ok, InvalidValue} = re:compile(<<"[\\x00-\\x08\\x0a-\\x1f\\x7f]">>),
  persistent_term:put({?MODULE, invalid_request_value}, InvalidValue),

  %% Chunk extension grammar. See valid_chunk_extensions/1 for the format.
  Token = <<"[!#$%&'*+.^_`|~0-9A-Za-z-]+">>,
  Quoted =
    <<"\"(?:[\\x09\\x20-\\x21\\x23-\\x5b\\x5d-\\x7e\\x80-\\xff]|\\\\[\\x09\\"
      "x20-\\x7e\\x80-\\xff])*\"">>,
  Extension =
    ["\\A(?:[ \\t]*;[ \\t]*", Token, "(?:[ \\t]*=[ \\t]*(?:", Token, "|", Quoted, "))?)+\\z"],
  {ok, Extensions} = re:compile(iolist_to_binary(Extension)),
  persistent_term:put({?MODULE, chunk_extensions}, Extensions),

  register_pattern(lf, <<"\n">>),
  register_pattern(colon, <<":">>),
  register_pattern(space, <<" ">>),
  register_pattern(question, <<"?">>),
  register_pattern(comma, <<",">>),
  register_pattern(close_bracket, <<"]">>),
  register_pattern(authority_end, [<<"/">>, <<"?">>]),
  register_pattern(unsafe_header, [<<"\r">>, <<"\n">>, <<0>>]),
  register_pattern(break, [<<"\r\n">>, <<"\r">>, <<"\n">>]),

  ok.

%% Compiles and registers a binary search pattern.
register_pattern(Key, Pattern) ->
  persistent_term:put({?MODULE, Key}, binary:compile_pattern(Pattern)).

%% Retrieves a registered binary search pattern.
pattern(Key) ->
  persistent_term:get({?MODULE, Key}).

% Process and runtime operations

%% Returns a term unchanged. This function is used in Gleam code for unsafe type
%% casting.
identity(X) ->
  X.

%% Runs a request handler and converts exceptions into Gleam Error record
%% containing the formatted exception and stacktrace. I am not entirely sure 
%% this is a great practice to handle failures this way though :p
rescue_handler(Func) ->
  try
    {ok, Func()}
  catch
    Class:Reason:Stacktrace ->
      Formatted = erl_error:format_exception(Class, Reason, Stacktrace),
      {error, unicode:characters_to_binary(Formatted)}
  end.

%% Retrieves the runtime parent of the current process. HTTP/2 stream workers
%% use this to identify their connection process.
parent_pid() ->
  case erlang:process_info(self(), parent) of
    {parent, Pid} when is_pid(Pid) ->
      {ok, Pid};
    _ParentInfo ->
      {error, nil}
  end.

%% Raises an exit exception in the current process.
exit_self(Reason) ->
  erlang:exit(Reason).

%% Returns monotonic time in milliseconds for measuring elapsed time.
monotonic_ms() ->
  erlang:monotonic_time(millisecond).

%% Returns the number of messages waiting in the current process mailbox.
message_queue_length() ->
  {message_queue_len, Length} = erlang:process_info(self(), message_queue_len),
  Length.

%% Removes the oldest item from an Erlang queue.
queue_pop(Queue) ->
  case queue:out(Queue) of
    {{value, Item}, Rest} ->
      {ok, {Item, Rest}};
    {empty, _Queue} ->
      {error, nil}
  end.

% HTTP/2 stream and connection handling

reply_to_supervisor_call({'$gen_call', {Pid, _Tag} = From, Request}, Count, Workers)
    when is_pid(Pid) ->
  Reply = case Request of
    which_children ->
      [{undefined, Worker, worker, [ewe@internal@http2@worker]}
       || Worker <- Workers()];
    count_children ->
      [{specs, 1}, {active, Count}, {supervisors, 0}, {workers, Count}];
    {start_child, _Spec} ->
      {error, start_child_disabled};
    _Other ->
      {error, not_found}
  end,
  gen_server:reply(From, Reply),
  nil;
reply_to_supervisor_call(_Malformed, _Count, _Workers) ->
  nil.

%% Recognizes the shutdown exit reason.
is_shutdown(shutdown) ->
  true;
is_shutdown(_Reason) ->
  false.

%% Waits indefinitely for a reply identified by Ref or an exit notification
%% from the parent HTTP/2 connection.
recv_or_exit(Ref) ->
  recv_or_exit(Ref, infinity).

%% Waits for a reply identified by Ref or an exit from the parent connection.
%% Timeout is in milliseconds or infinity. The worker must be trapping exits.
%% An intercepted exit is returned to its mailbox for shutdown handling.
%%
%%     {ok, Message}
%%     {error, ewe_stream_reset}
%%     {error, ewe_connection_closed}
%%     {error, timed_out}
recv_or_exit(Ref, Timeout) ->
  {ok, Connection} = parent_pid(),
  receive
    {Ref, Message} ->
      {ok, Message};
    {'EXIT', Connection, Reason} = Exit ->
      self() ! Exit,
      {error, classify_exit(Reason)}
  after Timeout ->
    {error, timed_out}
  end.

%% Converts a connection exit reason into an error for the waiting stream.
classify_exit(ewe_stream_reset) ->
  ewe_stream_reset;
classify_exit(_Reason) ->
  ewe_connection_closed.

% File operations

%% Obtains the size of a file by path.
file_stat(Path) ->
  case file:read_file_info(Path, [raw, {time, posix}]) of
    {ok, #file_info{type = directory}} ->
      {error, is_directory};
    {ok, #file_info{size = Size}} ->
      {ok, Size};
    {error, enoent} ->
      {error, not_found};
    {error, eacces} ->
      {error, access_denied};
    {error, _Reason} ->
      {error, unknown_error}
  end.

%% Opens a file for raw binary reads.
file_open(Path) ->
  case file:open(Path, [raw, binary, read]) of
    {ok, Fd} ->
      {ok, Fd};
    {error, enoent} ->
      {error, not_found};
    {error, eisdir} ->
      {error, is_directory};
    {error, eacces} ->
      {error, access_denied};
    {error, _Reason} ->
      {error, unknown_error}
  end.

%% Obtains the size of an open file, leaving its position at EOF.
file_size(Fd) ->
  case file:position(Fd, eof) of
    {ok, Size} ->
      {ok, Size};
    {error, _Reason} ->
      {error, unknown_error}
  end.

%% Reads exactly Length bytes from a file at the zero based Offset. Returns
%% {error, unknown_error} if the requested bytes cannot be read.
%%
%% For a file containing "abcdef":
%%
%%     file_read(Fd, 2, 3) -> {ok, <<"cde">>}
%%     file_read(Fd, 4, 3) -> {error, unknown_error}
file_read(_Fd, _Offset, 0) ->
  {ok, <<>>};
file_read(Fd, Offset, Length) ->
  case file:pread(Fd, Offset, Length) of
    {ok, Data} when byte_size(Data) =:= Length ->
      {ok, Data};
    {ok, _Short} ->
      {error, unknown_error};
    eof ->
      {error, unknown_error};
    {error, _Reason} ->
      {error, unknown_error}
  end.

%% Reads a fixed byte range by path, opening and closing the file within the
%% call.
file_read_range(_Path, _Offset, 0) ->
  {ok, <<>>};
file_read_range(Path, Offset, Length) ->
  case file_open(Path) of
    {ok, Fd} ->
      Result = file_read(Fd, Offset, Length),
      file:close(Fd),
      Result;
    {error, Reason} ->
      {error, Reason}
  end.

%% Closes a file descriptor.
file_close(Fd) ->
  file:close(Fd),
  nil.

%% Transfers Bytes from the given file Offset directly to a socket. A short
%% transfer is returned as {error, closed}.
sendfile(Fd, Socket, Offset, Bytes) ->
  try file:sendfile(Fd, Socket, Offset, Bytes, []) of
    {ok, Bytes} ->
      {ok, nil};
    {ok, _Short} ->
      {error, closed};
    {error, Reason} ->
      {error, tup_socket_ffi:reason(Reason)}
  catch
    error:{badmatch, undefined} ->
      {error, closed}
  end.

% HTTP response date

%% Retrieves the cached timestamp for the HTTP Date header.
gnomon_stamp() ->
  case gnomon:stamp() of
    undefined ->
      {error, nil};
    Stamp ->
      {ok, Stamp}
  end.

% Request target parsing

%% Finds the first colon.
%%
%%     find_colon(<<"host: example.com">>) -> {ok, 4}
find_colon(Bin) ->
  find(Bin, colon).

%% Finds the first ASCII space.
%%
%%     find_space(<<"GET / HTTP/1.1">>) -> {ok, 3}
find_space(Bin) ->
  find(Bin, space).

%% Finds the query delimiter in a request target.
%%
%%     find_question(<<"/books?page=2">>) -> {ok, 6}
find_question(Bin) ->
  find(Bin, question).

%% Finds the closing bracket of a bracketed host.
%%
%%     find_close_bracket(<<"[::1]:8080">>) -> {ok, 4}
find_close_bracket(Bin) ->
  find(Bin, close_bracket).

%% Finds where a path or query begins after the authority of a request target.
%% The input must start at the authority!
%%
%%     example.com:8080/books?page=2
%%                     ^
%%     find_authority_end(<<"example.com:8080/books">>) -> {ok, 16}
%%     find_authority_end(<<"example.com?x=1">>)        -> {ok, 11}
find_authority_end(Bin) ->
  find(Bin, authority_end).

%% Searches for a registered pattern returning its first zero-based byte offset.
find(Bin, Key) ->
  case binary:match(Bin, pattern(Key)) of
    nomatch ->
      {error, nil};
    {Pos, _Len} ->
      {ok, Pos}
  end.

%% Separates a request target into its path and query at the first '?'.
%%
%%     split_query(<<"/books?page=2">>)
%%       -> {ok, {<<"/books">>, <<"page=2">>}}
%%     split_query(<<"/books?">>) -> {ok, {<<"/books">>, <<>>}}
%%     split_query(<<"/books">>)  -> {error, nil}
split_query(Path) ->
  case binary:split(Path, pattern(question)) of
    [Before, After] ->
      {ok, {Before, After}};
    _Parts ->
      {error, nil}
  end.

%% Checks an IPv6 address using the runtime's strict IPv6 parser. The input 
%% must be an address without brackets or a port!
%%
%%     is_ipv6_literal(<<"2001:db8::1">>)   -> true
%%     is_ipv6_literal(<<"[2001:db8::1]">>) -> false!
is_ipv6_literal(Literal) ->
  case inet:parse_ipv6strict_address(binary_to_list(Literal)) of
    {ok, _Address} ->
      true;
    {error, _Reason} ->
      false
  end.

% HTTP/1 message framing

%% Maximum number of bytes searched by scan_line_feed/3 before find_line_feed/2
%% switches to binary:match/3.
-define(LINE_SCAN_PREFIX_BYTES, 56).

%% Extracts a CRLF terminated HTTP/1 line from the receive buffer. MaxLen
%% limits the line content in bytes excluding CRLF.
%%
%%     | Host: example.com | \r\n | Accept: */*\r\n |
%%     |        line       | CRLF |      rest       |
%%
%%     split_line(<<"Host: x\r\n\r\n">>, 7)
%%       -> {line, <<"Host: x">>, <<"\r\n">>}
%%
%%     split_line(<<"Host: x\r">>, 7)    -> need_more
%%     split_line(<<"Host: x\n">>, 7)    -> bad_framing
%%     split_line(<<"Host: xy\r\n">>, 7) -> line_too_long
split_line(Buffer, MaxLen) ->
  case find_line_feed(Buffer, min(byte_size(Buffer), MaxLen + 2)) of
    nomatch when byte_size(Buffer) =:= MaxLen + 1 ->
      case binary:last(Buffer) of
        $\r ->
          need_more;
        _Byte ->
          line_too_long
      end;
    nomatch when byte_size(Buffer) > MaxLen ->
      line_too_long;
    nomatch ->
      need_more;
    0 ->
      bad_framing;
    Lf ->
      case binary:at(Buffer, Lf - 1) of
        $\r ->
          Rest = binary:part(Buffer, Lf + 1, byte_size(Buffer) - Lf - 1),
          {line, binary:part(Buffer, 0, Lf - 1), Rest};
        _Byte ->
          bad_framing
      end
  end.

%% Searches for LF within the first Limit bytes of the buffer returning its byte
%% offset or nomatch.
%%
%% Uses scan_line_feed/3 for up to LINE_SCAN_PREFIX_BYTES bytes and
%% binary:match/3 for the remainder.
find_line_feed(Buffer, Limit) ->
  case scan_line_feed(Buffer, 0, min(Limit, ?LINE_SCAN_PREFIX_BYTES)) of
    nomatch when Limit > ?LINE_SCAN_PREFIX_BYTES ->
      case binary:match(Buffer,
                        pattern(lf),
                        [{scope, {?LINE_SCAN_PREFIX_BYTES,
                                  Limit - ?LINE_SCAN_PREFIX_BYTES}}])
      of
        {Pos, _Length} ->
          Pos;
        nomatch ->
          nomatch
      end;
    Found ->
      Found
  end.

%% Searches for LF seven bytes at a time. A group containing LF is examined
%% byte by byte to locate the first occurrence. Pos and Limit are offsets in the
%% original buffer.
scan_line_feed(<<Word:?PACKED_BITS, Rest/binary>>, Pos, Limit)
  when Pos + ?PACKED_BYTES =< Limit, ?HAS_BYTE(Word, $\n) =:= 0 ->
  scan_line_feed(Rest, Pos + ?PACKED_BYTES, Limit);
scan_line_feed(<<$\n, _Rest/binary>>, Pos, Limit) when Pos < Limit ->
  Pos;
scan_line_feed(<<_Byte, Rest/binary>>, Pos, Limit) when Pos < Limit ->
  scan_line_feed(Rest, Pos + 1, Limit);
scan_line_feed(_Buffer, _Pos, _Limit) ->
  nomatch.

%% Chunk extensions carry metadata associated with an individual chunk in a
%% chunked HTTP/1 message. This can be, for example, a checksum of its data.
%% They follow the hexadecimal chunk size (RFC 9112, section 7.1.1).
%%
%%     5;id=42;note="a;b"\r\n
%%      ^^^^^^^^^^^^^^^^^ chunk extensions
%%     hello\r\n
%%     0\r\n\r\n
%%
%% The function accepts the nonempty extension portion of the chunk size line.
%% Each extension consists of a name and an optional token or quoted value. Ewe
%% ignores the metadata after validation.
%%
%%     valid_chunk_extensions(<<";id=42">>)        -> true
%%     valid_chunk_extensions(<<";note=\"a;b\"">>) -> true
%%     valid_chunk_extensions(<<";compressed">>)   -> true
%%     valid_chunk_extensions(<<";id=">>)          -> false
%%     valid_chunk_extensions(<<>>)                -> false
valid_chunk_extensions(Bin) ->
  re:run(Bin, persistent_term:get({?MODULE, chunk_extensions}), [{capture, none}])
  =:= match.

% HTTP field handling

%% Exclusive upper bound of printable ASCII (DEL).
-define(ASCII_DELETE, 16#7f).

%% First byte outside ASCII. Also used to detect the need for UTF-8 validation.
-define(NON_ASCII, 16#80).

%% Recognizes HTTP optional whitespace (space and horizontal tab).
-define(IS_HTTP_OWS_BYTE(Byte), ((Byte) =:= $\s orelse (Byte) =:= $\t)).

%% Recognizes visible ASCII bytes other than the colon in HTTP/2 field names.
-define(IS_NAME_BYTE(Byte), Byte > $\s andalso Byte < ?ASCII_DELETE andalso Byte =/= $:).

%% Finds the first NUL, CR or LF in a binary intended for an HTTP header line.
%%
%%     find_unsafe_header_byte(<<"value\r\n">>) -> {ok, 5}
find_unsafe_header_byte(Bin) ->
  find(Bin, unsafe_header).

%% Splits a comma-separated HTTP field value.
%%
%%     split_comma(<<"gzip, br,">>) -> [<<"gzip">>, <<" br">>, <<>>]
split_comma(Bin) ->
  binary:split(Bin, pattern(comma), [global]).

%% Converts ASCII letters to lowercase for normalizing HTTP field names.
%%
%%     lowercase_ascii(<<"Content-Type">>) -> <<"content-type">>
lowercase_ascii(Bin) ->
  case has_uppercase(Bin) of
    false ->
      Bin;
    true ->
      << <<(lower(Byte))>> || <<Byte>> <= Bin >>
  end.

%% Checks whether a binary contains an ASCII uppercase letter.
has_uppercase(<<Byte, _Rest/binary>>) when Byte >= $A, Byte =< $Z ->
  true;
has_uppercase(<<_Byte, Rest/binary>>) ->
  has_uppercase(Rest);
has_uppercase(<<>>) ->
  false.

%% Converts a single ASCII uppercase byte to lowercase.
lower(Byte) when Byte >= $A, Byte =< $Z ->
  Byte + ($a - $A);
lower(Byte) ->
  Byte.

%% Removes HTTP optional whitespace from both ends of a binary.
%%
%%     trim_whitespace(<<" \ta b\t ">>) -> <<"a b">>
trim_whitespace(Bin) ->
  trim(Bin, 0, byte_size(Bin)).

%% Trims HTTP optional whitespace within the byte range [Start, End).
trim(Bin, Start, End) ->
  From = skip_leading_whitespace(Bin, Start, End),
  To = skip_trailing_whitespace(Bin, From, End),
  binary:part(Bin, From, To - From).

%% Finds the start of the trimmed range between Pos and End (exclusive).
skip_leading_whitespace(Bin, Pos, End) when Pos < End ->
  case binary:at(Bin, Pos) of
    Byte when ?IS_HTTP_OWS_BYTE(Byte) ->
      skip_leading_whitespace(Bin, Pos + 1, End);
    _Byte ->
      Pos
  end;
skip_leading_whitespace(_Bin, Pos, _End) ->
  Pos.

%% Finds the exclusive end of the trimmed range between Start and End.
skip_trailing_whitespace(Bin, Start, End) when End > Start ->
  case binary:at(Bin, End - 1) of
    Byte when ?IS_HTTP_OWS_BYTE(Byte) ->
      skip_trailing_whitespace(Bin, Start, End - 1);
    _Byte ->
      End
  end;
skip_trailing_whitespace(_Bin, _Start, End) ->
  End.

%% Validates a trimmed HTTP/1 request field value for Ewe. Values must be valid
%% UTF-8. Horizontal tabs are allowed but other ASCII control characters and DEL
%% are rejected.
%%
%%     is_request_field_value(<<"a\tb">>) -> true
%%     is_request_field_value(<<"a\nb">>) -> false
%%     is_request_field_value(<<16#FF>>)  -> false
is_request_field_value(Value) ->
  request_value_bytes(Value).

%% Validates HTTP/1 field values, processing seven bytes at a time when they are
%% all printable ASCII (16#20..16#7E).
%%
%% The guard combines three operations to detect bytes outside this range:
%%
%%     Word - $\s * LOW_BITS | Below space (20)
%%     Word                  | Non-ASCII (80..FF)
%%     Word + LOW_BITS       | DEL (7F)
%%
%% After applying HIGH_BITS a zero result identifies seven printable bytes. At
%% the first non-ASCII byte, the remaining input is checked for valid UTF-8 and
%% forbidden ASCII controls.
request_value_bytes(<<Word:?PACKED_BITS, Rest/binary>>)
  when (Word - $\s * ?LOW_BITS bor Word bor (Word + ?LOW_BITS)) band ?HIGH_BITS =:= 0 ->
  request_value_bytes(Rest);
request_value_bytes(<<Byte, Rest/binary>>)
  when Byte =:= $\t; Byte >= $\s, Byte < ?ASCII_DELETE ->
  request_value_bytes(Rest);
request_value_bytes(<<Byte, _Rest/binary>> = Value) when Byte >= ?NON_ASCII ->
  re:run(Value, persistent_term:get({?MODULE, invalid_request_value}), [{capture, none}])
  =:= nomatch
  andalso is_binary(unicode:characters_to_binary(Value, utf8));
request_value_bytes(<<>>) ->
  true;
request_value_bytes(_Invalid) ->
  false.

is_http2_header_name(Name) ->
  Name =/= <<>> andalso header_name_bytes(Name).

header_name_bytes(<<Byte, Rest/binary>>)
  when Byte >= $a, Byte =< $z; Byte >= $0, Byte =< $9;
       Byte =:= $!; Byte =:= $#; Byte =:= $$; Byte =:= $%; Byte =:= $&;
       Byte =:= $'; Byte =:= $*; Byte =:= $+; Byte =:= $-; Byte =:= $.;
       Byte =:= $^; Byte =:= $_; Byte =:= $`; Byte =:= $|; Byte =:= $~ ->
  header_name_bytes(Rest);
header_name_bytes(<<>>) ->
  true;
header_name_bytes(_Invalid) ->
  false.

is_http2_header_value(<<>>) ->
  true;
is_http2_header_value(Value) ->
  not ?IS_HTTP_OWS_BYTE(binary:first(Value))
  andalso not ?IS_HTTP_OWS_BYTE(binary:last(Value))
  andalso request_value_bytes(Value).

%% Checks regular HTTP/2 field names against the minimal byte restrictions in
%% RFC 9113, section 8.2.1: nonempty, visible ASCII without uppercase letters or
%% colons.
%%
%%     is_field_name(<<"content-type">>) -> true
%%     is_field_name(<<"Content-Type">>) -> false
%%     is_field_name(<<":method">>)      -> false
is_field_name(<<>>) ->
  false;
is_field_name(Name) ->
  is_http2_name_bytes(Name).

%% Checks the byte range and lowercase requirements of a regular HTTP/2 field
%% name.
is_http2_name_bytes(<<Byte, Rest/binary>>)
  when ?IS_NAME_BYTE(Byte), Byte < $A orelse Byte > $Z ->
  is_http2_name_bytes(Rest);
is_http2_name_bytes(<<>>) ->
  true;
is_http2_name_bytes(_Name) ->
  false.

%% Validates a decoded HTTP/2 field value. HTTP/2 prohibits surrounding spaces
%% or tabs and the bytes NUL, CR and LF (RFC 9113, section 8.2.1). Ewe
%% additionally requires valid UTF-8.
%%
%%     is_field_value(<<"a\tb">>) -> true
%%     is_field_value(<<" a">>)   -> false
%%     is_field_value(<<"a\nb">>) -> false
%%     is_field_value(<<>>)       -> true
is_field_value(Value) when byte_size(Value) =:= 0 ->
  true;
is_field_value(Value) ->
  First = binary:first(Value),
  Last = binary:last(Value),
  not ?IS_HTTP_OWS_BYTE(First) andalso not ?IS_HTTP_OWS_BYTE(Last) andalso is_valid_value(Value).

%% Validates an HTTP/2 field value checking the complete value as UTF-8 when
%% scan_http2_value/2 reports unicode.
is_valid_value(Value) ->
  case scan_http2_value(Value, ascii) of
    ascii ->
      true;
    unicode ->
      is_binary(unicode:characters_to_binary(Value));
    invalid ->
      false
  end.

%% First byte above the forbidden values NUL, LF and CR in scan_http2_value/2.
-define(AFTER_CR, ($\r + 1)).

%% Searches an HTTP/2 field value for NUL, CR and LF. Returns ascii, unicode
%% (which means UTF-8 validation required), or invalid. Argument Kind tracks the
%% classification of the bytes already examined.
%%
%% The scan processes 28 or seven bytes at a time when possible. The 28 byte
%% ASCII check covers 16#0E..16#7F; the other grouped checks accept 16#0E..16#FF
%% and track non-ASCII bytes. Bytes below AFTER_CR require individual checks.
%%
%% UTF-8 characters can span groups, like in this encoding of é:
%%
%%     ... 61 62 63 C3 | A9 64 ...
%%                 |______|
%%                     é
scan_http2_value(<<A:?PACKED_BITS,
                   B:?PACKED_BITS,
                   C:?PACKED_BITS,
                   D:?PACKED_BITS,
                   Rest/binary>>,
                 Kind)
  when (A - ?AFTER_CR * ?LOW_BITS
        bor A
        bor (B - ?AFTER_CR * ?LOW_BITS)
        bor B
        bor (C - ?AFTER_CR * ?LOW_BITS)
        bor C
        bor (D - ?AFTER_CR * ?LOW_BITS)
        bor D)
       band ?HIGH_BITS
       =:= 0 ->
  scan_http2_value(Rest, Kind);
scan_http2_value(<<A:?PACKED_BITS,
                   B:?PACKED_BITS,
                   C:?PACKED_BITS,
                   D:?PACKED_BITS,
                   Rest/binary>>,
                 Kind)
  when ?HAS_LESS(A, ?AFTER_CR)
       bor ?HAS_LESS(B, ?AFTER_CR)
       bor ?HAS_LESS(C, ?AFTER_CR)
       bor ?HAS_LESS(D, ?AFTER_CR)
       =:= 0 ->
  scan_http2_value(Rest, text_kind(Kind, (A bor B bor C bor D) band ?HIGH_BITS));
scan_http2_value(<<Word:?PACKED_BITS, Rest/binary>>, Kind)
  when ?HAS_LESS(Word, ?AFTER_CR) =:= 0 ->
  scan_http2_value(Rest, text_kind(Kind, Word band ?HIGH_BITS));
scan_http2_value(<<Byte, Rest/binary>>, Kind)
  when Byte =/= 0, Byte =/= $\n, Byte =/= $\r ->
  scan_http2_value(Rest, text_kind(Kind, Byte band ?NON_ASCII));
scan_http2_value(<<>>, Kind) ->
  Kind;
scan_http2_value(_Value, _Kind) ->
  invalid.

%% Tracks whether any non-ASCII byte has been encountered.
text_kind(ascii, 0) ->
  ascii;
text_kind(_Kind, _HighBits) ->
  unicode.

% Server-sent events

%% Splits SSE data or comments into lines, recognizing CRLF, CR and LF.
%%
%%     split_breaks(<<"one\r\ntwo\n\nthree">>)
%%       -> [<<"one">>, <<"two">>, <<>>, <<"three">>]
%%
%% The corresponding SSE data fields are:
%%
%%     data: one
%%     data: two
%%     data:
%%     data: three
split_breaks(Bin) ->
  case has_break(Bin) of
    false ->
      [Bin];
    true ->
      binary:split(Bin, pattern(break), [global])
  end.

%% Removes line endings from SSE fields.
%%
%%     strip_breaks(<<"job\r\ncomplete">>) -> <<"jobcomplete">>
strip_breaks(Bin) ->
  case has_break(Bin) of
    false ->
      Bin;
    true ->
      binary:replace(Bin, pattern(break), <<>>, [global])
  end.

%% Checks whether a binary contains CR or LF.
has_break(Bin) ->
  binary:match(Bin, <<"\n">>) =/= nomatch orelse binary:match(Bin, <<"\r">>) =/= nomatch.
