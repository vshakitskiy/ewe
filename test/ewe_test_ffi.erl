-module(ewe_test_ffi).

-export([date_age/1, shutdown_write/1, stream_workers/1, worker_counts/1,
         supervisor_call/2, send_malformed_call/1]).

date_age(Date) ->
  case httpd_util:convert_request_date(binary_to_list(Date)) of
    bad_date ->
      {error, nil};
    DateTime ->
      Seconds = calendar:datetime_to_gregorian_seconds(DateTime),
      Epoch = calendar:datetime_to_gregorian_seconds({{1970, 1, 1}, {0, 0, 0}}),
      {ok, erlang:system_time(second) - (Seconds - Epoch)}
  end.

shutdown_write(Socket) ->
  ok = gen_tcp:shutdown(Socket, write),
  nil.

stream_workers(Connection) ->
  lists:map(fun({undefined, Pid, worker, [ewe@internal@http2@worker]}) ->
    Pid
  end, supervisor:which_children(Connection)).

worker_counts(Connection) ->
  Counts = supervisor:count_children(Connection),
  {worker_counts, proplists:get_value(specs, Counts),
    proplists:get_value(active, Counts), proplists:get_value(supervisors, Counts),
    proplists:get_value(workers, Counts)}.

supervisor_call(Connection, start_child) ->
  supervisor:start_child(Connection, []);
supervisor_call(Connection, {terminate_child, Worker}) ->
  supervisor:terminate_child(Connection, Worker);
supervisor_call(Connection, {restart_child, Worker}) ->
  supervisor:restart_child(Connection, Worker);
supervisor_call(Connection, {delete_child, Worker}) ->
  supervisor:delete_child(Connection, Worker);
supervisor_call(Connection, unsupported) ->
  gen_server:call(Connection, unsupported, 1000).

send_malformed_call(Connection) ->
  Connection ! {'$gen_call', malformed, which_children},
  nil.
