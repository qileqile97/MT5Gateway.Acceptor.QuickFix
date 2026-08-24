MT5 CRYPTO GATEWAY -- PROGRAM FLOW   (reference, updated 2026-07-31)
Open in Notepad++ (Word-wrap OFF). Two processes: ACCEPTOR (publishes) and INITIATOR (forwards to MT5).

========================================================================
0. BIG PICTURE (one quote's journey)
========================================================================
Massive WS  ->  ACCEPTOR (MassiveFeed -> MarketDataFeed -> QuickFIX)  ==FIX :4500==>
INITIATOR (QuickFIX -> PriceChange -> MT5 gateway SendTicks)  ->  MT5 server (charts)

Two independent TCP links:
  - Massive WS  = acceptor's source feed (wss://socket.massive.com/crypto)
  - FIX :4500   = acceptor (publisher, SenderCompID=Server) -> initiator (subscriber, Client)
  - MT5 gateway = initiator -> MT5 trade server MT5_SERVER_HOST (native MT5 API, not FIX)

ONE NAME END TO END (pass-through, 2026-07-27): the vendor pair name "BTC-USD" is used unchanged at
every stage -- Massive cache key, FIX tag 55, symbols.txt, SendTicks, and the MT5 symbol (Crypto\BTC-USD).
The acceptor performs NO name translation; MT5 accepts the dash. See section 4.

========================================================================
1. ACCEPTOR -- outbound feed  (project: MT5Gateway.Acceptor.QuickFix)
========================================================================
Program.cs Main:   [.NET Generic Host — the SAME exe runs as a console app OR a Windows Service]
  - Directory.SetCurrentDirectory(AppContext.BaseDirectory)  FIRST. A service starts in System32, and
    quickfix.cfg holds its OWN relative paths (DataDictionary=spec/FIX44.xml, FileStorePath=store,
    FileLogPath=log) which QuickFIX resolves against the CWD. One line, fixes all of them.
  - Host.CreateDefaultBuilder(args).UseWindowsService().AddHostedService<AcceptorWorker>()
    UseWindowsService() is what lets `sc.exe create` register this exe directly (no NSSM). The host
    detects service-vs-console itself, so there is no flag to pass either way.

AcceptorWorker.StartAsync (must return fast — the SCM allows ~30s):
  - ConfigHelper reads App.config -> Massive key / url / MassiveCryptoSubscriptions (409 XQ pairs)
  - new MassiveFeed(...)                                 -> BUILT, but the WS is NOT opened yet
  - SessionSettings(quickfix.cfg) + FileStoreFactory + ThreadedSocketAcceptor(MarketDataAcceptor)
  - acceptor.Start()   -> binds :4500. THIS IS THE SINGLE-INSTANCE GUARD: a second acceptor on the
    same box dies here, before it can open a WS and evict the live one (Massive = 1 WS per API key).
AcceptorWorker.StopAsync: acceptor.Stop() + feed.Dispose() (Ctrl+C, or a service stop).

MassiveFeed.cs  (the WebSocket leg):
  Start()                       LOGON-GATED: called from MarketDataAcceptor.OnLogon, not from Main.
                                Idempotent -- only the first FIX logon opens the socket.
                                -> bounded Channel + Task.Run(ConsumerLoop / SupervisorLoop / StallWatchLoop)
  SupervisorLoop()              loop: new ClientWebSocket -> ConnectAsync -> auth -> ReadLoopAsync
                                -> on return: backoff 1s->30s -> reconnect (until cancelled)
                                -> WS down/up raises Telegram alerts with paired incident ids (WS-n)
  ReadLoopAsync()  [READER]     loop ReceiveAsync -> reassemble frames -> _channel.Writer.TryWrite (non-blocking)
  ConsumerLoop()   [CONSUMER]   drain Channel -> HandleMessageAsync, on a SEPARATE thread (see section 7)
  HandleObjAsync(obj)           ev=="status": on auth_success -> send batched subscribe (50/msg)
                                ev=="XQ":  pair/bp/ap -> _latest[pair] -> TickReceived.Invoke(pair,bid,ask)
                                           ALSO: _venues[pair|x] updated -> the multi-venue diagnostic
                                once/min -> LogTickStats() = [TICKSTAT] + [RES]
  GetSymbolStats/GetVenueStats/GetHealth/GetIncidents    read-only snapshots for the dashboard (section 9)

MarketDataFeed.cs  (WS -> FIX bridge, ONE INSTANCE PER FIX SESSION):
  Start()                       _feed.TickReceived += OnFeedTick
  OnFeedTick(pair,bid,ask)      if session logged on:
                                symbol = pair   (PASS-THROUGH: no prefix, no reformatting)
                                find subscriptions wanting it -> BuildIncremental -> Session.SendToTarget
  HandleRequest(35=V)           per symbol: BuildSnapshot -> 35=W, or MarketDataRequestReject -> 35=Y
                                ("no price available for X" -- was SILENCE before 2026-07-27)
                                registers the MDReqID in _subs (263=1); 263=2 removes it
  BuildSnapshot / BuildIncremental
                                PRICE-ONLY entries: MDEntryType + MDEntryPx. No MDEntrySize (the old
                                hardcoded 5,000,000 was fabricated liquidity) and no NumberOfOrders.
                                MDUpdateAction is ALWAYS New(0) -- declared behaviour, see section 10.
  GetBidAsk(symbol)             direct _latest lookup -- the requested name IS the Massive cache key.

MarketDataAcceptor.cs  (IApplication -- inbound from initiator):
  FromAdmin(Logon)              validates Username(553)/Password(554) against the per-[SESSION] keys in
                                quickfix.cfg -> RejectLogon on mismatch. Omit both keys to skip the check.
  OnLogon(session)              gate: SenderCompID == FeedSenderCompID ("Server")
                                -> _feed.Start() (opens the WS on the FIRST logon only)
                                -> new MarketDataFeed per SessionID, stored in _mdFeeds
                                -> AlertFixClientUp (paired incident ids, FIX-n)
  OnLogout(session)             stops ONLY that session's feed; arms the 20s grace timer -> Telegram
  OnMessage(MarketDataRequest)  looks the feed up BY SESSION -> HandleRequest -> send each reply
  GetSessions()                 snapshot for the dashboard's Sessions tab

========================================================================
2. INITIATOR -- receive + forward to MT5  (project: MT5Gateway.Initiator.QuickFix)
========================================================================
Program.cs Main -> StartGateway:
  - CreateGateway with ARGS (/name /address /login /password /timezone) -- NO .cfg file (removed
    2026-07-23; a stale .cfg in a run folder can override the args)
  - gateway.Start(...)                                   -> MT5 gateway listens for the MT5 server
  - new MarketDataInitiator(cfg); PriceChange += handler (-> SendTicks)
  - marketDataInitiator.Connect()                        -> SocketInitiator connects to acceptor :4500
  - wait IsActive -> read symbols.txt -> Subscribe() per symbol (409 dashed names)
  - while(true) sleep  + feed-silent watchdog (30s) -> Telegram

MarketDataInitiator.cs  (the FIX leg):
  Connect()                     build cfg in-code (StringReader) -> SocketInitiator.Start
  ToAdmin(Logon)                sets Username(553)/Password(554) -- REQUIRED since 2026-07-27
  OnLogon(s)                    re-subscribe ALL (ResetOnLogon=Y wipes them each logon)
                                (at first boot this logs "re-subscribed 0" -- Program.cs has not read
                                 symbols.txt yet; the real count appears as "Subscribed to N symbols")
  SendSubscription(sym)         build MarketDataRequest (35=V), ONE symbol per request -> SendToTarget
  FromApp -> Crack -> OnMessage(IncrementalRefresh / Snapshot) -> ParseEntries
  ParseEntries(msg)             symbol from the entry's tag 55, else the message-level tag 55 (W)
                                -> reads MDEntryType + MDEntryPx ONLY -> PriceChange.Invoke(sym,bid,ask)
                                (35=Y currently falls through as "unsupported Y" -- cosmetic)

Program.cs PriceChange handler:
  new MTTick{symbol,bid,ask} -> gateway.SendTicks -> MT5 server        [symbol used AS-IS: "BTC-USD"]
  once/min -> [Feed] (forwarded per symbol) + [RES] (memory)

MT5GatewaySink.cs  (dealer side -- MT5 asks us to approve/execute):
  OnDealerLock -> ProcessTradeRequest, two branches:
    BRANCH A (confirm only)     CLOSE_BY, FIRST, PENDING, REMOVE, MODIFY, SLTP, EXPIRATION,
                                ACTIVATE_STOPLIMIT, STOPOUT_ORDER, STOPOUT_POSITION, DEALER_* (modify/remove/pending)
                                -> DealerConfirmCreate -> Retcode=DONE -> DealerAnswerAsync
                                -> TA_STOPOUT_POSITION ALSO sets confirm.Price(close price) per imtconfirm.htm
    BRANCH B (confirm + fill)   SERVER_FIRST, INSTANT, REQUEST, MARKET, EXCHANGE, ACTIVATE_SL/TP,
                                DEALER_FIRST/BALANCE/ORD_ACTIVATE/ORD_SLIMIT
                                -> confirm PLACED -> DealerExecute NEW_REQUEST -> NEW -> FILL
    ELSE                        logs UNHANDLED and sends NO answer (the request would hang).
                                Coverage is now COMPLETE: the only enum value not in a branch is
                                TA_TRANSFER(9), which imtconfirm.htm says is auto-confirmed and never
                                queued to a dealer -- it cannot reach the sink.

========================================================================
3. RESILIENCE -- the recovery loops
========================================================================
  WS drop        -> SupervisorLoop reconnects (1s->30s backoff) + re-subscribe to Massive (~4s)
  WS silent      -> StallWatchLoop: [STALL] at 90s, Telegram at 300s (WS Open but no frames)
  MT5-server drop-> Manager API retries forever + backoff (no Environment.Exit)
  FIX drop       -> QuickFIX ReconnectInterval + OnLogon re-subscribes all 409
  Initiator down -> the ACCEPTOR pages (20s grace) -- a process cannot alert about its own death
  Acceptor down  -> the INITIATOR pages (feed-silent 30s)
                    GAP: if the only consumer is external (cTrader), nobody watches the acceptor.
                    See PROJECT_STATUS Open #2.

========================================================================
4. KEY DESIGN POINTS
========================================================================
  - PASS-THROUGH NAMING (2026-07-27): the acceptor publishes the vendor pair name untouched. Naming
    adaptation belongs in each consumer's own adapter. Replaced the old SymbolPrefix="test" +
    dash-insertion scheme, which was an artifact of MT5 being the only consumer.
  - 2 symbol lists, kept in sync: App.config "XQ.BTC-USD" <-> symbols.txt "BTC-USD" (strip "XQ.").
    MT5 symbols must exist under the SAME name or SendTicks is silently dropped.
  - Logon auth: Username/Password per [SESSION] in quickfix.cfg (rotate without a rebuild).
  - PersistMessages=N: market-data sessions don't store/replay (avoids 2GB store freeze).
  - ResetOnLogon=Y: fresh sequence each logon; we re-subscribe instead of relying on FIX resend.
  - Pass-through (dedup currently OFF): forwards every frame, even unchanged. 'changed' is already
    computed, so re-enabling is one line -- cuts volume, does NOT fix venue mixing (section 10).
  - Decoupled read loop: WS reader -> bounded Channel(DropOldest) -> consumer does parse + SendToTarget,
    so a slow FIX send can never stall the socket read. See section 7.
  - Subscription = the routing mechanism: each session has its own MarketDataFeed and its own _subs, and
    every tick is offered to all of them; each drops what its session did not request. That is how two
    initiators can take DIFFERENT symbol sets from one acceptor with no routing table.

========================================================================
5. WHERE THINGS ARE LOGGED
========================================================================
  Acceptor console + Logs\MT5Gateway.Acceptor.YYYY-MM-DD.log : [TICKSTAT], [RES], [EXCH], WS reconnects
  Acceptor Logs\MT5Gateway.Acceptor.FIX.YYYY-MM-DD.log       : FIX session EVENTS ONLY (logon/logout/
                                                               reject/disconnect). Never messages.
  Initiator console + Logs\MT5Gateway.Initiator.YYYY-MM-DD.log: [Feed], [RES], [SendTicks], [DEALER]
  RAW FIX MESSAGES: console only, and only when quickfix.cfg has ScreenLogShowIncoming/Outgoing=Y.
    Default N. Full FileLogFactory stays commented out (~1000 msg/s -> tens of GB/day).
    Turn it on only with symbols.txt trimmed to a few names, then turn it back off.

========================================================================
6. THE MASSIVE FEED MESSAGE (what we subscribe to / receive)
========================================================================
  We subscribe to the XQ channel (quotes):   {"action":"subscribe","params":"XQ.BTC-USD,..."}
  Inbound XQ quote frame: {"ev":"XQ","pair":"BTC-USD","bp":<bid>,"ap":<ask>,"bs":..,"as":..,"x":..,"t":..,"r":..}
  We consume: ev, pair, bp (bid), ap (ask), and x (exchange id -> the venue table).
  Ignored: bs/as (sizes), t/r (timestamps).
  "XQ." is Massive's CHANNEL code, not part of the instrument name -- strip it to get the pair.
  NOTE: the AM channel (per-minute OHLCV aggregate) is a DIFFERENT event type; we don't subscribe to it.

========================================================================
7. DECOUPLED READ LOOP  (the ~25-30 min WS-drop fix; APPLIED 2026-06-30)
========================================================================
WHY: the WS read loop used to do parse + FIX SendToTarget INLINE, on the SAME thread that calls
ReceiveAsync. While SendToTarget ran, ReceiveAsync was NOT called, so the Massive socket stopped
draining. A stuttering FIX link made the send block; Massive's server then couldn't write to us,
hit its i/o timeout, and force-closed (ConnectionReset 10054). Massive support confirmed this 2026-06-27.

  BEFORE: [WS] --ReceiveAsync--> ReadLoop --(parse + SendToTarget, may BLOCK)--> back to ReceiveAsync
  AFTER : [WS] --ReceiveAsync--> READER --TryWrite--> [bounded Channel, DropOldest] --> CONSUMER --> FIX
          READER  : ONLY ReceiveAsync + non-blocking TryWrite (never waits on FIX)
          CONSUMER: separate thread; if FIX lags, the QUEUE drops the OLDEST (stale) quote, so the
                    Massive socket is ALWAYS drained and never times out.

REMAINING GAP: the consumer serves ALL sessions on ONE thread (TickReceived fans out synchronously).
A slow FIX client therefore backs up the shared queue and costs EVERY consumer dropped quotes, not just
itself. Per-session send queues are the fix -- required before an external consumer is onboarded.

NOTES:
  - Bounded + DropOldest, not unbounded: an unbounded queue re-introduces the 2GB-freeze memory risk.
  - SingleReader/SingleWriter=true -> the channel's fast lock-free path.
  - System.Threading.Channels is in the BCL on net8.0 (the NuGet package was a net48 requirement).

========================================================================
8. DEPLOY
========================================================================
Hosts: acceptor/FIX GATEWAY_HOST:4500 ; MT5 server MT5_SERVER_HOST.
Deploy locations (gateway runs from these copies; source dirs NOT in git -- capture before deleting):
  acceptor  -> C:\Users\Administrator\Desktop\MT5Gateway.Acceptor.QuickFix\
  initiator -> C:\Users\Administrator\Documents\MT5Gateway.Initiator.QuickFix\
PREREQUISITE (acceptor, new since the net8.0 migration): the .NET 8 runtime must be installed on the
box -- `dotnet --list-runtimes` -> Microsoft.NETCore.App 8.x. net48 was part of Windows; net8.0 is not.
Steps:
  1. Build. NOTE the output split: `dotnet build` writes bin\Debug\<tfm> while bin\x64\Debug\<tfm> can
     stay STALE (the csproj sets Platforms=x64). Use -p:Platform=x64, or take the folder you just built.
     Acceptor output is now net8.0 (was net48).
  2. Copy the WHOLE output folder -- dependency DLLs must travel with the exe, not just the .exe.
  3. On restart, clear acceptor store\ + initiator MsgStorage\. MANDATORY once after the QuickFIXn
     1.10 -> 1.14 change.
  4. NO .cfg in the initiator run folder -- identity comes from App.config -> CreateGateway args.
     A leftover .cfg can override them.
  5. MT5 symbols must exist under the DASHED names (Crypto\BTC-USD). Import them BEFORE deploying a
     pass-through build, or SendTicks hits names MT5 doesn't have and every tick is dropped silently.
  6. Deploy acceptor + initiators TOGETHER whenever CompIDs or credentials change -- the initiator dials
     the acceptor by exact SenderCompID ("Server") and must present 553/554.
  7. Acceptor as a Windows Service: `sc.exe create` registers it directly (UseWindowsService), no
     wrapper and no arguments. Steps in Reference\acceptor-service-runbook.txt. Retire the old
     scheduled task first -- two acceptors fight over :4500.
     The INITIATOR is still a plain console Main (no host), so it needs NSSM or Task Scheduler.

========================================================================
9. ACCEPTOR DASHBOARD  (built 2026-07-29; NOT IN THE BUILD — parked in `git stash`)
========================================================================
STATUS: stashed for the net8.0 + Windows Service migration and NOT restored. A service runs in
Session 0 and can never show a GUI, and a second instance cannot be started to view it (the port-4500
single-instance guard). Reviving it properly means splitting engine and viewer into two processes with
IPC. `git stash list` / `git stash pop` recovers the code. Design notes kept below for that work.

DESIGN RULE: the UI POLLS snapshots on a 1s timer. The engine never calls into the window.
A ~1000 msg/s feed pushing per-tick UI updates would wedge the message pump in seconds.
(The OnixS ExchangeEmulator got away with event-driven updates only because it displayed nothing
high-rate: session state + an events tab, with messages opened as a FILE.)

  Sessions   who is connected, CompIDs, connected-since, uptime, request + symbol counts
  Symbols    per-symbol frames/min, moved, bid/ask/spread, last tick. Sortable; filter box;
             "Silent only" checkbox (replaces the 400-name [TICKSTAT] line)
  Venues     ONE ROW PER (symbol, exchange) -- the multi-venue diagnostic. _latest keys on symbol
             ALONE, so venues overwrite each other there and the mixing is invisible; this table is
             the only place it can be seen.
  Health     WS state, last frame, memory/threads/handles, WS incident history (open ones in red)
  Status bar WS state (green/red), session count, frames/min, last refresh
  File menu  Open log folder

DELIBERATELY NOT SHOWN: per-message FIX traffic. That stays in the console/file logs.
Data source: read-only snapshot methods on MassiveFeed + MarketDataAcceptor (no engine logic changed).

========================================================================
10. KNOWN FEED BEHAVIOUR (declare these to any consumer)
========================================================================
  - Top of book ONLY (1 level). MarketDepth(264) in a request is ignored; we have no book.
  - MDUpdateAction is ALWAYS New(0), used as "replace the current top of book". Change(1)/Delete(2)
    are never sent. A consumer must treat New as an overwrite, not an insert.
  - No MDEntrySize: we have no liquidity data and will not fabricate it.
  - Session is 24/7 (StartTime=EndTime=00:00:00, UTC), HeartBtInt 30, SocketNodelay=Y.
  - Subscription-only (no push mode): a client that sends no MarketDataRequest receives nothing.
  - No SecurityListRequest: the symbol catalogue must be supplied out of band.
  - Unknown/priceless symbol -> MarketDataRequestReject (35=Y), one per symbol, same MDReqID.
  - A symbol with no cached price at subscribe time gets a 35=Y and NEVER a snapshot -- its updates
    then start arriving with no prior W. Harmless for our initiator (W and X are parsed identically);
    a strict consumer may discard them. See PROJECT_STATUS Open #5.

  MULTI-VENUE MIXING (PROVEN 2026-07-29): Massive sends quotes from SEVERAL exchanges under ONE pair
  name (x=1 Coinbase, 2 Bitfinex, 6 Bitstamp, 23 Kraken seen live on BTC-USD, up to ~$95 apart with
  spreads from 0.01 to 6.2). _latest keys on pair only, so whichever venue arrives last wins and the
  published price flips between books -- fake wicks that no exchange printed. MT5-side filtration
  CANNOT fix it (see PROJECT_STATUS Open #4). The fix belongs here: filter to one exchange id, or
  aggregate to best bid / best offer across venues.
