%% PROXY protocol headers on UDP datagrams, for `trusted_udp_proxies`.
%%
%% A UDP load balancer cannot open a connection with a PROXY header, so one
%% in front of the server's UDP port puts a version 2 header in front of
%% every datagram it forwards instead (see `m:trevrpc_proxy_protocol`). The
%% server's QUIC listeners call `filter/2` on each datagram before they route
%% it: it strips the header from a datagram of a trusted network, and keeps
%% the client the header names, for the address the datagram came from. QUIC
%% itself keeps talking to the load balancer, whose address is where the
%% replies go, and a connection's peer is the client its load balancer's
%% datagrams last named (`client/2`).
%%
%% A datagram from a trusted network without a valid header is dropped and
%% reported. One with nothing after its header, as health checks send, is
%% dropped too, without a report and without keeping the client it names:
%% no connection can be for it. Go and Rust do keep it. Datagrams
%% from anywhere else pass as they are: they are never read for a header, so
%% a client cannot claim another address.
%%
%% The clients live in a public ETS table that the server's process owns.
%% The listeners write it from their own processes: a datagram only writes
%% when its address is new, names another client than the last datagram
%% from it, or the last write is some seconds old, and the rest read. The
%% server's process sweeps the addresses whose datagrams stopped.
-module(trevrpc_udp_proxy).
-moduledoc false.

-export([new/0, filter/2, client/2, sweep/1, sweep_interval/0]).

-export_type([clients/0]).

%% How long, in seconds, the client of an address is remembered after its
%% last datagram. Every datagram names the client again, and a call asks
%% for it as it arrives, so this only has to outlast its processing.
-define(FLOW_TIMEOUT, 60).
%% How old, in seconds, an address's last write may be before another
%% datagram from it writes again, so that an address in use stays.
-define(REFRESH, 10).
%% The most addresses of trusted proxies remembered. Datagrams from further
%% addresses are dropped.
-define(MAX_FLOWS, 262144).
%% How often, in milliseconds, dropped datagrams are reported.
-define(REPORT_INTERVAL, 10000).
-define(SWEEP_INTERVAL, 30000).

%% The address a trusted proxy sends datagrams from to the client its
%% headers name, or `local` when they name none. Rows are
%% `{Address, Client, Seen}`, `Seen` being the second of the last write.
-type clients() :: ets:table().

%% A table that the calling process owns.
-spec new() -> clients().
new() ->
    ets:new(?MODULE, [set, public, {read_concurrency, true}, {write_concurrency, true}]).

%% The function for erlang_quic's `datagram_filter` option, for the datagrams
%% from `Trusted` networks (see `trevrpc_proxy_protocol:prefixes/1`). The
%% listeners of the pool all call it, and share what it knows.
-spec filter(clients(), trevrpc_proxy_protocol:prefixes()) ->
    fun(({inet:ip_address(), inet:port_number()}, binary()) -> {ok, binary()} | drop).
filter(Clients, Trusted) ->
    %% Index 1: when the last report was sent, in milliseconds; index 2: the
    %% datagrams dropped since.
    Drops = atomics:new(2, [{signed, true}]),
    atomics:put(Drops, 1, erlang:monotonic_time(millisecond) - ?REPORT_INTERVAL),
    fun({Ip, _Port} = Address, Datagram) ->
        case trevrpc_proxy_protocol:trusted(Trusted, Ip) of
            true -> strip(Clients, Drops, Address, Datagram);
            false -> {ok, Datagram}
        end
    end.

strip(Clients, Drops, Address, Datagram) ->
    case trevrpc_proxy_protocol:parse_v2(Datagram, dgram) of
        %% Nothing follows the header, as when a health check sends one: there
        %% is no connection for its client to be the peer of, so the datagram
        %% is dropped, and no address is kept for it.
        {ok, _Client, <<>>} ->
            drop;
        {ok, Client, After} ->
            case track(Clients, Address, Client) of
                ok -> {ok, After};
                full -> dropped(Drops, Address, too_many_proxies);
                gone -> drop
            end;
        error ->
            dropped(Drops, Address, invalid_header)
    end.

%% Keeps `Client` for `Address`, unless `Address` is new and there are too
%% many. The table goes with the server's process, which the listeners may
%% outlive for a moment when it is killed: its calls then raise `badarg`, and
%% the datagram is dropped, as erlang_quic's listener would drop it, but
%% without the raise and the log line it costs for each one.
track(Clients, Address, Client) ->
    Now = erlang:monotonic_time(second),
    try
        case ets:lookup(Clients, Address) of
            [{_, Client, Seen}] when Now - Seen < ?REFRESH ->
                ok;
            [_] ->
                true = ets:insert(Clients, {Address, Client, Now}),
                ok;
            [] ->
                case ets:info(Clients, size) < ?MAX_FLOWS of
                    true ->
                        true = ets:insert(Clients, {Address, Client, Now}),
                        ok;
                    false ->
                        full
                end
        end
    catch
        error:badarg -> gone
    end.

%% Drops a datagram, and reports the datagrams dropped so far, at most once
%% every report interval, for the listeners of the pool together.
dropped(Drops, Address, Reason) ->
    atomics:add(Drops, 2, 1),
    Now = erlang:monotonic_time(millisecond),
    Last = atomics:get(Drops, 1),
    Due = Now - Last >= ?REPORT_INTERVAL,
    case Due andalso atomics:compare_exchange(Drops, 1, Last, Now) of
        ok ->
            trevrpc_log:log(warning, server, proxy_header_failed, #{
                peer => format(Address),
                reason => Reason,
                dropped => atomics:exchange(Drops, 2, 0)
            });
        _ ->
            ok
    end,
    drop.

format({Ip, Port}) ->
    unicode:characters_to_binary(io_lib:format("~s:~b", [inet:ntoa(Ip), Port])).

%% The client the datagrams from `Address` last named, or `Address` itself
%% when they named none or it is not a trusted proxy's.
-spec client(clients(), {inet:ip_address(), inet:port_number()}) ->
    {inet:ip_address(), inet:port_number()}.
client(Clients, Address) ->
    try ets:lookup(Clients, Address) of
        [{_, {_, _} = Client, _}] -> Client;
        _ -> Address
    catch
        %% The table went with the server's process.
        error:badarg -> Address
    end.

%% Forgets the addresses whose datagrams stopped.
-spec sweep(clients()) -> ok.
sweep(Clients) ->
    Cutoff = erlang:monotonic_time(second) - ?FLOW_TIMEOUT,
    _ = ets:select_delete(Clients, [{{'_', '_', '$1'}, [{'<', '$1', Cutoff}], [true]}]),
    ok.

%% How often, in milliseconds, the owner sweeps: 30 seconds, or the
%% application environment's `udp_proxy_sweep_interval` of the `trevrpc`
%% application, which the tests lower, as they do other timers.
-spec sweep_interval() -> pos_integer().
sweep_interval() ->
    application:get_env(trevrpc, udp_proxy_sweep_interval, ?SWEEP_INTERVAL).
