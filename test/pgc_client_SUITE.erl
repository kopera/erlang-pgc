-module(pgc_client_SUITE).
-moduledoc false.

-behaviour(ct_suite).
-export([
    suite/0,
    init_per_suite/1,
    end_per_suite/1,
    init_per_testcase/2,
    end_per_testcase/2,
    all/0,
    groups/0
]).

-export([
    execute_with_parameters_test/1,
    execute_error_is_not_fatal_test/1,
    execute_row_formats_test/1,
    execute_timeout_cancels_query_test/1,
    execute_timeout_during_type_refresh_cancels_test/1,
    execute_streams_rows_test/1,
    execute_halt_cancels_query_test/1,
    execute_caller_death_frees_connection_test/1,
    execute_resolves_types_across_statements_test/1,
    execute_resolves_type_created_mid_session_test/1,
    execute_extension_type_outside_search_path_test/1,
    execute_cache_reuses_prepared_statement_test/1,
    execute_cache_reprepares_on_text_change_test/1,
    execute_array_round_trip_test/1,
    execute_inet_round_trip_test/1,
    execute_enum_decode_option_test/1,
    execute_domain_decodes_as_base_type_test/1,
    execute_range_and_multirange_round_trip_test/1,
    execute_json_round_trip_test/1,
    execute_numeric_round_trip_test/1,
    execute_anonymous_record_round_trip_test/1,
    execute_codecs_module_override_test/1,
    execute_missing_codec_crashes_connection_test/1,
    reset_test/1,
    transaction_commit_test/1,
    transaction_rollback_test/1,
    transaction_exception_rolls_back_test/1
]).

-include_lib("common_test/include/ct.hrl").
-include_lib("stdlib/include/assert.hrl").


-doc false.
suite() ->
    [
        {timetrap, {seconds, 60}},
        {require, postgresql_server_host},
        {require, postgresql_server_port},
        {require, postgresql_server_user},
        {require, postgresql_server_password},
        {require, postgresql_server_database}
    ].

-doc false.
init_per_suite(Config) ->
    {ok, _} = application:ensure_all_started(pgc),
    {ok, Modules} = application:get_key(pgc, modules),
    lists:foreach(fun code:ensure_loaded/1, Modules),
    Config.

-doc false.
end_per_suite(_Config) ->
    ok = application:stop(pgc),
    ok.

-doc false.
init_per_testcase(_Case, Config) ->
    [{database, create_database()} | Config].

-doc false.
end_per_testcase(_Case, Config) ->
    drop_database(?config(database, Config)).

-doc false.
all() ->
    [{group, parallel_tests}].

-doc false.
groups() ->
    [
        {parallel_tests, [parallel], [
            execute_with_parameters_test,
            execute_error_is_not_fatal_test,
            execute_row_formats_test,
            execute_timeout_cancels_query_test,
            execute_timeout_during_type_refresh_cancels_test,
            execute_streams_rows_test,
            execute_halt_cancels_query_test,
            execute_caller_death_frees_connection_test,
            execute_resolves_types_across_statements_test,
            execute_resolves_type_created_mid_session_test,
            execute_extension_type_outside_search_path_test,
            execute_cache_reuses_prepared_statement_test,
            execute_cache_reprepares_on_text_change_test,
            execute_array_round_trip_test,
            execute_inet_round_trip_test,
            execute_enum_decode_option_test,
            execute_domain_decodes_as_base_type_test,
            execute_range_and_multirange_round_trip_test,
            execute_json_round_trip_test,
            execute_numeric_round_trip_test,
            execute_anonymous_record_round_trip_test,
            execute_codecs_module_override_test,
            execute_missing_codec_crashes_connection_test,
            reset_test,
            transaction_commit_test,
            transaction_rollback_test,
            transaction_exception_rolls_back_test
        ]}
    ].


% ------------------------------------------------------------------------------
% Test cases
% ------------------------------------------------------------------------------

execute_with_parameters_test(Config) ->
    {ok, Connection} = pgc_client:start_link(connection_options(Config, #{})),

    {ok, Metadata, Rows} = pgc_client:execute(Connection, "select $1::int4 as n, $2::text as t", [42, ~"hi"]),
    ?assertMatch(#{command := ~"select", rows := 1}, Metadata),
    ?assertEqual([#{<<"n">> => 42, <<"t">> => <<"hi">>}], Rows),

    % The connection reuses the same unnamed statement slot on every call --
    % prove it's still usable for a second, differently-shaped query.
    {ok, _Metadata2, Rows2} = pgc_client:execute(Connection, "select 1 as a, 2 as b, 3 as c", []),
    ?assertEqual([#{<<"a">> => 1, <<"b">> => 2, <<"c">> => 3}], Rows2),

    ok = pgc_client:stop(Connection).

execute_error_is_not_fatal_test(Config) ->
    {ok, Connection} = pgc_client:start_link(connection_options(Config, #{})),

    {error, Error} = pgc_client:execute(Connection, "select * from this_table_does_not_exist", []),
    ?assertMatch(#{code := <<"42P01">>}, Error),
    ?assert(is_process_alive(Connection)),

    % Not fatal -- the connection is still usable afterward.
    {ok, _Metadata, [#{<<"n">> := 1}]} = pgc_client:execute(Connection, "select 1 as n", []),

    ok = pgc_client:stop(Connection).

execute_row_formats_test(Config) ->
    {ok, Connection} = pgc_client:start_link(connection_options(Config, #{})),

    {ok, _, [[1, 2]]} = pgc_client:execute(Connection, "select 1 as a, 2 as b", [], #{row => list}),
    {ok, _, [{1, 2}]} = pgc_client:execute(Connection, "select 1 as a, 2 as b", [], #{row => tuple}),
    {ok, _, [[{<<"a">>, 1}, {<<"b">>, 2}]]} = pgc_client:execute(Connection, "select 1 as a, 2 as b", [], #{row => proplist}),

    ok = pgc_client:stop(Connection).

execute_timeout_cancels_query_test(Config) ->
    {ok, Connection} = pgc_client:start_link(connection_options(Config, #{})),

    ?assertExit({timeout, _}, pgc_client:execute(Connection, "select pg_sleep(10)", [], #{timeout => 200})),

    % The connection still sends a {done, Ref, _} for the now-cancelled request after this exits,
    % but Ref is a `demonitor` alias (see request/7) that auto-deactivates the instant this exit
    % unwinds through request/7's own `after` clause -- a late send to a dead alias is silently
    % dropped, not queued, so nothing lands here even though this ?assertExit (unlike a plain
    % uncaught exit) keeps this same mailbox around for whatever comes next.
    {messages, Messages} = process_info(self(), messages),
    ?assertNot(lists:any(fun ({done, _, _}) -> true; (_) -> false end, Messages)),

    % If cancellation actually reached Postgres, the connection is free again almost
    % immediately -- without it, this would block for the remaining ~9.8s of the sleep.
    {Time, {ok, _, [#{<<"n">> := 1}]}} = timer:tc(fun () ->
        pgc_client:execute(Connection, "select 1 as n", [])
    end),
    ?assert(Time < 2_000_000),

    ok = pgc_client:stop(Connection).

execute_timeout_during_type_refresh_cancels_test(Config) ->
    {ok, Connection} = pgc_client:start_link(connection_options(Config, #{})),

    % A type this connection has never seen guarantees the next execute goes through the
    % full miss -> refresh -> reprepare -> execute sequence, not just a plain prepare ->
    % execute -- the timeout below can land anywhere across that whole sequence (which
    % stage exactly isn't observable from here), not merely inside a plain execute like
    % `execute_timeout_cancels_query_test` above.
    {ok, _, []} = pgc_client:execute(Connection, "create type mood as enum ('sad', 'ok', 'happy')", []),
    ?assertExit({timeout, _}, pgc_client:execute(Connection, "select pg_sleep(10), 'happy'::mood as m", [], #{timeout => 200})),

    % Whichever stage the cancel actually landed in, the connection must come back fast --
    % this is exactly the scenario the ref-symmetric redesign (the internal refresh reuses
    % the caller's own Ref, so a cancel reaches whichever of its actions is on the wire)
    % exists to make safe.
    {Time, {ok, _, [#{<<"n">> := 1}]}} = timer:tc(fun () ->
        pgc_client:execute(Connection, "select 1 as n", [])
    end),
    ?assert(Time < 2_000_000),

    ok = pgc_client:stop(Connection).

execute_streams_rows_test(Config) ->
    {ok, Connection} = pgc_client:start_link(connection_options(Config, #{})),

    Fun = fun (_RowDescription, [N], Acc) -> {continue, [N | Acc]} end,
    {ok, Metadata, Values} = pgc_client:execute_fold(Connection, "select generate_series(1, 5) as n", [], Fun, [], #{}),
    ?assertMatch(#{command := ~"select", rows := 5}, Metadata),
    ?assertEqual([5, 4, 3, 2, 1], Values),

    ok = pgc_client:stop(Connection).

execute_halt_cancels_query_test(Config) ->
    {ok, Connection} = pgc_client:start_link(connection_options(Config, #{})),

    Fun = fun (_RowDescription, [N], Acc) ->
        case N of
            3 -> {halt, [N | Acc]};
            _ -> {continue, [N | Acc]}
        end
    end,
    {ok, _Metadata, Values} = pgc_client:execute_fold(Connection, "select generate_series(1, 1000000) as n", [], Fun, [], #{}),
    ?assertEqual([3, 2, 1], Values),

    % Cancellation should free the connection quickly rather than draining a million rows.
    {Time, {ok, _, [#{<<"n">> := 1}]}} = timer:tc(fun () ->
        pgc_client:execute(Connection, "select 1 as n", [])
    end),
    ?assert(Time < 2_000_000),

    % The connection still sends a {done, Ref, _} for the now-cancelled request after this
    % returns, but Ref is a `demonitor` alias (see request/7) that auto-deactivates the instant
    % this returns and request/7's `after` clause runs -- a late send to a dead alias is silently
    % dropped, not queued, so nothing is ever left here to leak into a long-lived caller's mailbox.
    {messages, Messages} = process_info(self(), messages),
    ?assertNot(lists:any(fun ({done, _, _}) -> true; (_) -> false end, Messages)),

    ok = pgc_client:stop(Connection).

-doc """
A caller that dies mid-request (not the polite cancel/timeout paths pgc_client itself drives)
must not leak its request -- and whatever statement/portal it left in flight -- for the rest of
the connection's life; the connection monitors its callers precisely so a dead one is treated
like an implicit cancel.
""".
execute_caller_death_frees_connection_test(Config) ->
    {ok, Connection} = pgc_client:start_link(connection_options(Config, #{})),

    Caller = spawn(fun () -> pgc_client:execute(Connection, "select pg_sleep(10)", []) end),
    timer:sleep(300),
    exit(Caller, kill),

    % Without the caller-death monitor, the abandoned request's cancel never gets sent, and this
    % would block for the remaining ~9.7s of the sleep behind it.
    {Time, {ok, _, [#{<<"n">> := 1}]}} = timer:tc(fun () ->
        pgc_client:execute(Connection, "select 1 as n", [])
    end),
    ?assert(Time < 2_000_000),

    ok = pgc_client:stop(Connection).

execute_resolves_types_across_statements_test(Config) ->
    {ok, Connection} = pgc_client:start_link(connection_options(Config, #{})),

    % A connection's type cache starts empty, so the first execute always exercises the
    % refresh-and-retry path; a second, differently-typed one right after must also succeed.
    {ok, _, [#{<<"n">> := 1}]} = pgc_client:execute(Connection, "select 1 as n", []),
    {ok, _, [#{<<"t">> := <<"hi">>}]} = pgc_client:execute(Connection, "select 'hi'::text as t", []),

    ok = pgc_client:stop(Connection).

execute_resolves_type_created_mid_session_test(Config) ->
    {ok, Connection} = pgc_client:start_link(connection_options(Config, #{})),

    % Warm the cache before the type below exists, so referencing it later can only succeed
    % if a miss triggers a fresh refresh rather than relying on a one-time startup snapshot.
    {ok, _, [#{<<"n">> := 1}]} = pgc_client:execute(Connection, "select 1 as n", []),

    {ok, _, []} = pgc_client:execute(Connection, "create type mood as enum ('sad', 'ok', 'happy')", []),
    {ok, _, [#{<<"m">> := <<"happy">>}]} = pgc_client:execute(Connection, "select 'happy'::mood as m", []),

    ok = pgc_client:stop(Connection).

execute_extension_type_outside_search_path_test(Config) ->
    {ok, Connection} = pgc_client:start_link(connection_options(Config, #{})),

    % An extension installed into a schema that is not on the session's search_path: codec
    % lookup must still find citextsend/citextrecv. Naming them via regproc text output
    % would schema-qualify them ("extensions.citextrecv") and miss.
    {ok, _, []} = pgc_client:execute(Connection, "create schema extensions", []),
    {ok, _, []} = pgc_client:execute(Connection, "create extension citext schema extensions", []),
    {ok, _, []} = pgc_client:execute(Connection, "create table t (v extensions.citext)", []),

    {ok, _, []} = pgc_client:execute(Connection, "insert into t values ($1)", [~"Hello"]),
    {ok, _, [#{<<"v">> := ~"Hello"}]} = pgc_client:execute(Connection, "select v from t", []),
    {ok, _, [#{<<"v">> := ~"World"}]} =
        pgc_client:execute(Connection, "select $1::extensions.citext as v", [~"World"]),

    ok = pgc_client:stop(Connection).

execute_cache_reuses_prepared_statement_test(Config) ->
    {ok, Connection} = pgc_client:start_link(connection_options(Config, #{})),

    % Same cache key, same text, twice -- the second call should hit the cached statement
    % (skip parse/describe) and still return correct results.
    {ok, _, [#{<<"n">> := 1}]} = pgc_client:execute(Connection, "select $1::int4 as n", [1], #{cache => {true, my_statement}}),
    {ok, _, [#{<<"n">> := 2}]} = pgc_client:execute(Connection, "select $1::int4 as n", [2], #{cache => {true, my_statement}}),

    ok = pgc_client:stop(Connection).

execute_cache_reprepares_on_text_change_test(Config) ->
    {ok, Connection} = pgc_client:start_link(connection_options(Config, #{})),

    % Reusing the same cache key with different text must close and re-prepare under that
    % name rather than executing stale SQL against it.
    {ok, _, [#{<<"n">> := 1}]} = pgc_client:execute(Connection, "select 1 as n", [], #{cache => {true, my_statement}}),
    {ok, _, [#{<<"m">> := 2}]} = pgc_client:execute(Connection, "select 2 as m", [], #{cache => {true, my_statement}}),

    ok = pgc_client:stop(Connection).

execute_array_round_trip_test(Config) ->
    {ok, Connection} = pgc_client:start_link(connection_options(Config, #{})),

    {ok, _, [#{<<"a">> := [1, 2, 3]}]} = pgc_client:execute(Connection, "select $1::int4[] as a", [[1, 2, 3]]),
    {ok, _, [#{<<"a">> := []}]} = pgc_client:execute(Connection, "select $1::int4[] as a", [[]]),
    {ok, _, [#{<<"a">> := [[1, 2], [3, 4]], <<"d">> := 2}]} =
        pgc_client:execute(Connection, "select $1::int4[] as a, array_ndims($1) as d", [{array, 2, [[1, 2], [3, 4]]}]),

    % A list is one dimension: lists inside are elements.
    Json = [[1, 2], [3, 4], null, #{~"a" => [5]}],
    {ok, _, [#{<<"a">> := Json, <<"d">> := 1}]} =
        pgc_client:execute(Connection, "select $1::jsonb[] as a, array_ndims($1) as d", [Json]),
    {ok, _, [#{<<"a">> := [~"ab", ~"cd"]}]} = pgc_client:execute(Connection, "select $1::text[] as a", [["ab", "cd"]]),

    ?assertError({pgc, {ragged_array, _}},
        pgc_client:execute(Connection, "select $1::int4[] as a", [{array, 2, [[1, 2], [3]]}])),
    {ok, _, [#{<<"n">> := 1}]} = pgc_client:execute(Connection, "select 1 as n", []),

    ok = pgc_client:stop(Connection).

execute_inet_round_trip_test(Config) ->
    {ok, Connection} = pgc_client:start_link(connection_options(Config, #{})),

    Host4 = {192, 0, 2, 1},
    Host6 = {16#2001, 16#db8, 0, 0, 0, 0, 0, 1},
    % An inet host reads back bare, sent bare or with its full prefix length.
    {ok, _, [#{<<"a">> := Host4, <<"b">> := Host6}]} =
        pgc_client:execute(Connection, "select $1::inet as a, $2::inet as b", [Host4, Host6]),
    {ok, _, [#{<<"a">> := Host4, <<"b">> := Host6}]} =
        pgc_client:execute(Connection, "select $1::inet as a, $2::inet as b", [{Host4, 32}, {Host6, 128}]),
    % An inet network keeps its prefix length.
    {ok, _, [#{<<"n">> := {{192, 0, 2, 0}, 24}, <<"t">> := ~"192.0.2.0/24"}]} =
        pgc_client:execute(Connection, "select $1::inet as n, host($1) || '/' || masklen($1) as t", [{{192, 0, 2, 0}, 24}]),
    {ok, _, [#{<<"a">> := [Host4, {{10, 0, 0, 0}, 8}]}]} =
        pgc_client:execute(Connection, "select $1::inet[] as a", [[Host4, {{10, 0, 0, 0}, 8}]]),
    % A cidr value always has one, and no bits set past it.
    {ok, _, [#{<<"a">> := {Host4, 32}, <<"b">> := {{10, 0, 0, 0}, 8}}]} =
        pgc_client:execute(Connection, "select $1::cidr as a, $2::cidr as b", [Host4, {{10, 0, 0, 0}, 8}]),
    ?assertError(badarg, pgc_client:execute(Connection, "select $1::cidr as a", [{{192, 0, 2, 1}, 24}])),

    % What the server spells out comes back the same way.
    {ok, _, [#{<<"a">> := Host4, <<"b">> := {{16#fe80, 0, 0, 0, 0, 0, 0, 1}, 64}, <<"c">> := {{192, 0, 2, 0}, 24}, <<"d">> := {Host4, 32}}]} =
        pgc_client:execute(Connection,
            "select '192.0.2.1'::inet as a, 'fe80::1/64'::inet as b, '192.0.2.0/24'::cidr as c, '192.0.2.1/32'::cidr as d", []),

    ok = pgc_client:stop(Connection).

execute_enum_decode_option_test(Config) ->
    {ok, Connection} = pgc_client:start_link(connection_options(Config, #{})),

    {ok, _, []} = pgc_client:execute(Connection, "create type mood as enum ('sad', 'ok', 'happy')", []),
    {ok, _, [#{<<"m">> := <<"happy">>}]} = pgc_client:execute(Connection, "select 'happy'::mood as m", []),
    {ok, _, [#{<<"m">> := happy}]} = pgc_client:execute(Connection, "select 'happy'::mood as m", [], #{codec => #{enum => #{decode => atom}}}),

    ok = pgc_client:stop(Connection).

execute_domain_decodes_as_base_type_test(Config) ->
    {ok, Connection} = pgc_client:start_link(connection_options(Config, #{})),

    % A domain's wire representation is byte-identical to its base type's -- this should decode
    % transparently as a plain int4, with no domain-specific codec involved.
    {ok, _, []} = pgc_client:execute(Connection, "create domain positive_int as int4 check (value > 0)", []),
    {ok, _, [#{<<"p">> := 5}]} = pgc_client:execute(Connection, "select 5::positive_int as p", []),

    ok = pgc_client:stop(Connection).

execute_range_and_multirange_round_trip_test(Config) ->
    {ok, Connection} = pgc_client:start_link(connection_options(Config, #{})),

    {ok, _, [#{<<"r">> := #{lower := {inclusive, 1}, upper := {exclusive, 10}}}]} =
        pgc_client:execute(Connection, "select int4range(1, 10) as r", []),
    {ok, _, [#{<<"r">> := empty}]} = pgc_client:execute(Connection, "select int4range(1, 1) as r", []),
    {ok, _, [#{<<"r">> := #{lower := unbound, upper := {exclusive, 10}}}]} =
        pgc_client:execute(Connection, "select int4range(null, 10) as r", []),

    {ok, _, [#{<<"m">> := [#{lower := {inclusive, 1}, upper := {exclusive, 5}}, #{lower := {inclusive, 10}, upper := {exclusive, 20}}]}]} =
        pgc_client:execute(Connection, "select int4multirange(int4range(1, 5), int4range(10, 20)) as m", []),

    ok = pgc_client:stop(Connection).

execute_json_round_trip_test(Config) ->
    {ok, Connection} = pgc_client:start_link(connection_options(Config, #{})),

    {ok, _, [#{<<"j">> := #{<<"a">> := 1}}]} = pgc_client:execute(Connection, "select $1::json as j", [#{a => 1}]),
    {ok, _, [#{<<"j">> := #{<<"a">> := 1}}]} = pgc_client:execute(Connection, "select $1::jsonb as j", [#{a => 1}]),

    ok = pgc_client:stop(Connection).

execute_numeric_round_trip_test(Config) ->
    {ok, Connection} = pgc_client:start_link(connection_options(Config, #{})),

    {ok, _, [#{<<"n">> := <<"1.50">>}]} = pgc_client:execute(Connection, "select 1.50::numeric as n", []),
    {ok, _, [#{<<"n">> := <<"-123456789012345678901234567890.000000001">>}]} =
        pgc_client:execute(Connection, "select '-123456789012345678901234567890.000000001'::numeric as n", []),
    {ok, _, [#{<<"n">> := 'NaN', <<"i">> := infinity}]} =
        pgc_client:execute(Connection, "select 'NaN'::numeric as n, 'Infinity'::numeric as i", []),
    [{ok, _, [#{<<"t">> := Text}]} = pgc_client:execute(Connection, "select $1::numeric::text as t", [Value]) || {Value, Text} <- [
        {42, <<"42">>},
        {-0.25, <<"-0.25">>},
        {<<"1.50">>, <<"1.50">>},
        {"0.0001", <<"0.0001">>},
        {<<"1.5e3">>, <<"1500">>},
        {'-infinity', <<"-Infinity">>}
    ]],
    {ok, _, [#{<<"n">> := 1.5}]} =
        pgc_client:execute(Connection, "select 1.50::numeric as n", [], #{codec => #{numeric => #{representation => float}}}),
    ?assertError(badarg, pgc_client:execute(Connection, "select $1::numeric as n", [<<"1.2.3">>])),

    ok = pgc_client:stop(Connection).

execute_anonymous_record_round_trip_test(Config) ->
    {ok, Connection} = pgc_client:start_link(connection_options(Config, #{})),

    {ok, _, [#{<<"r">> := #{1 := 1, 2 := <<"a">>}}]} = pgc_client:execute(Connection, "select row(1, 'a') as r", []),

    ok = pgc_client:stop(Connection).

execute_codecs_module_override_test(Config) ->
    {ok, Connection} = pgc_client:start_link(connection_options(Config, #{})),

    {ok, _, [#{<<"n">> := 42}]} = pgc_client:execute(Connection, "select 42::int4 as n", []),
    {ok, _, [#{<<"n">> := sentinel}]} =
        pgc_client:execute(Connection, "select 42::int4 as n", [], #{codec => #{modules => [pgc_sentinel_codec]}}),

    ok = pgc_client:stop(Connection).

execute_missing_codec_crashes_connection_test(Config) ->
    {ok, Connection} = pgc_client:start_link(connection_options(Config, #{})),

    % No codec is registered for `point` -- decoding it should fail loudly rather than
    % silently returning something wrong. Decoding happens in the caller's own process (see
    % collect/7), so this crashes the caller, not the shared connection -- which stays usable
    % for every other (unrelated) caller.
    ?assertError({pgc, {missing_decoder, _}}, pgc_client:execute(Connection, "select point(1,2) as t", [])),
    ?assert(is_process_alive(Connection)),

    {ok, _, [#{<<"n">> := 1}]} = pgc_client:execute(Connection, "select 1 as n", []),

    ok = pgc_client:stop(Connection).

reset_test(Config) ->
    {ok, Connection} = pgc_client:start_link(connection_options(Config, #{})),

    {ok, _, []} = pgc_client:execute(Connection, "set statement_timeout = '1s'", []),
    {ok, _, []} = pgc_client:execute(Connection, "start transaction", []),
    {ok, _, []} = pgc_client:execute(Connection, "create table pgc_client_test (id int4)", []),
    {ok, _, []} = pgc_client:execute(Connection, "insert into pgc_client_test (id) values (1)", []),

    ok = pgc_client:reset(Connection),

    {ok, _, [#{<<"timeout">> := Timeout}]} = pgc_client:execute(Connection,
        "select current_setting('statement_timeout') as timeout", []),
    ?assertEqual(<<"0">>, Timeout),

    % The table was created inside the same transaction as the insert above, and never
    % committed -- if reset/1 hadn't rolled it back, this would still see it.
    ?assertMatch({error, _}, pgc_client:execute(Connection, "select count(*) from pgc_client_test", [])),

    % No transaction open this time -- reset/1 skips the rollback round trip entirely, but
    % must still clear the session-level `set`.
    {ok, _, []} = pgc_client:execute(Connection, "set statement_timeout = '1s'", []),
    ok = pgc_client:reset(Connection),
    {ok, _, [#{<<"timeout">> := IdleTimeout}]} = pgc_client:execute(Connection,
        "select current_setting('statement_timeout') as timeout", []),
    ?assertEqual(<<"0">>, IdleTimeout),

    ok = pgc_client:stop(Connection).

transaction_commit_test(Config) ->
    {ok, Connection} = pgc_client:start_link(connection_options(Config, #{})),

    {ok, _, []} = pgc_client:execute(Connection, "create table pgc_client_test (id int4)", []),

    Result = pgc_client:transaction(Connection, fun () ->
        {ok, _, []} = pgc_client:execute(Connection, "insert into pgc_client_test (id) values (1)", []),
        {commit, committed}
    end, #{}),
    ?assertEqual(committed, Result),

    {ok, _, [#{<<"count">> := 1}]} = pgc_client:execute(Connection, "select count(*) as count from pgc_client_test", []),

    ok = pgc_client:stop(Connection).

transaction_rollback_test(Config) ->
    {ok, Connection} = pgc_client:start_link(connection_options(Config, #{})),

    {ok, _, []} = pgc_client:execute(Connection, "create table pgc_client_test (id int4)", []),

    Result = pgc_client:transaction(Connection, fun () ->
        {ok, _, []} = pgc_client:execute(Connection, "insert into pgc_client_test (id) values (1)", []),
        {rollback, rolled_back}
    end, #{}),
    ?assertEqual(rolled_back, Result),

    {ok, _, [#{<<"count">> := 0}]} = pgc_client:execute(Connection, "select count(*) as count from pgc_client_test", []),

    ok = pgc_client:stop(Connection).

transaction_exception_rolls_back_test(Config) ->
    {ok, Connection} = pgc_client:start_link(connection_options(Config, #{})),

    {ok, _, []} = pgc_client:execute(Connection, "create table pgc_client_test (id int4)", []),

    ?assertError(boom, pgc_client:transaction(Connection, fun () ->
        {ok, _, []} = pgc_client:execute(Connection, "insert into pgc_client_test (id) values (1)", []),
        erlang:error(boom)
    end, #{})),

    {ok, _, [#{<<"count">> := 0}]} = pgc_client:execute(Connection, "select count(*) as count from pgc_client_test", []),
    ?assert(is_process_alive(Connection)),

    ok = pgc_client:stop(Connection).


% ------------------------------------------------------------------------------
% Helpers
% ------------------------------------------------------------------------------

connection_options(Config, Overrides) ->
    maps:merge(#{
        address => #{host => ct:get_config(postgresql_server_host), port => ct:get_config(postgresql_server_port)},
        tls => disable,
        user => ct:get_config(postgresql_server_user),
        password => ct:get_config(postgresql_server_password),
        database => ?config(database, Config),
        ping_interval => infinity
    }, Overrides).

create_database() ->
    Database = <<"pgc_test_", (binary:encode_hex(crypto:strong_rand_bytes(16), lowercase))/binary>>,
    {ok, _, []} = execute_on_server([~"create database ", {identifier, #{value => Database}}]),
    Database.

drop_database(Database) ->
    {ok, _, []} = execute_on_server([~"drop database ", {identifier, #{value => Database}}, ~" with (force)"]),
    ok.

execute_on_server(Template) ->
    {ok, Client} = pgc_client:start_link(connection_options([{database, ct:get_config(postgresql_server_database)}], #{})),
    Result = pgc_client:execute(Client, pgc_statement:text(pgc_statement:new(Template)), []),
    ok = pgc_client:stop(Client),
    Result.
