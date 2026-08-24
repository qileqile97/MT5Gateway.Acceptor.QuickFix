MT5 CRYPTO GATEWAY — STATUS & REFERENCE   (updated 2026-07-31)
Single source of truth for status. Architecture / data flow / per-function map + deploy steps → PROGRAM_FLOW.md.

## 1. OPEN ITEMS
1. Gateway disconnect (07-06 first, 07-07 recurred — UNRESOLVED) — both MT5 servers drop the gateway ~10-13s; MT5 (45.128) AND
   Telegram fail together while Google-ping stays clean (ICMP is blind, proven twice). ~2min/42s tick gaps, self-recover.
   NEXT DROP: run Mt5PathMonitor.ps1 (per-sec TCP 218.208→45.128:443) — fails=path drop, clean=escalate to Trade Server log.
2. Acceptor feed-freeze (07-08 — UNRESOLVED) — acceptor partial-hangs, FIX market-data feed dies, process stays alive, no
   self-alert (its own alarm threads freeze with it). Signature: FIX "Multiple logons" storm + thread/handle leak (595/6309).
   Mitigation shipped: initiator feed-silent watchdog 30s (2026-07-14) + FixEventFileLog.cs (event-only FIX log, console-independent).
   NEXT: process dump (thread stacks) + read Acceptor.FIX.<date>.log for the WS-evict-vs-FIX-collide order.
   Lighter alternative if it recurs: the [WATCHDOG] stage-locator patch (tags the read thread ws-recv /
   fix-push / logging so a stall says WHERE) — deleted 07-31, recoverable from commit bd9092b.
   INSTRUMENT — the acceptor logs [RES] once/min (MassiveFeed.cs): heapMB (managed heap) / workingSetMB (whole
   process) / threads / handles / gc0-1-2. Read it: heapMB climbing = managed leak; heapMB flat but workingSetMB
   climbing = native/buffers; threads or handles climbing = handle leak — that's the 595/6309 signature above.
3. cTrader FIX integration — the REAL end goal. SPIKE PROVEN 07-22 (shadow mode), integration NOT built.
   Working: TRADE session to Pepperstone demo (5202 plain, SenderSubID=TRADE, FIX pwd ≠ account pwd), MT5 market orders
   mirrored as NewOrderSingle, ExecutionReport parsed (AvgPx=6 NOT 31; OrderID=37; PosMaintRptID=721; 150=0→F).
   Measured: real fill vs our invented DealPrice ≈ $4-26; cTrader round-trip ~450ms vs MT5 29ms (async, no MT5 delay).
   NOT built: fills don't feed back to MT5 (still self-fills), open-only (no close/modify sync — cTrader positions accumulate),
   1 hardcoded symbol, fixed 0.01 qty, no retry/reconcile. OFF by default (CTraderEnabled=false).
   ALSO: Spotware sent a FIX-adapter questionnaire — they build the adapter to OUR spec (we are the LP, they consume).
   §2 answered from code → Documents\Reference\FIX_ADAPTER_QUESTIONNAIRE_ANSWERS.md. §3-6 pending (no trading session exists).
4. Multi-venue mixing — DIAGNOSED 2026-07-29/31, FIX NOT APPLIED. (Was "replicate a realistic live BTC feed".)
   PROVEN: Massive sends quotes from SEVERAL exchanges under ONE pair name. Dashboard Venues tab shows BTC-USD quoted
   simultaneously by x=1 Coinbase / 2 Bitfinex / 6 Bitstamp / 23 Kraken, up to ~$95 apart, spreads 0.01 vs 6.2.
   MassiveFeed._latest keys on PAIR ONLY, so whichever venue arrives last overwrites the rest → the published price
   flips between books. Tick evidence (07-31 03:56): bid alternating 64169.78 ↔ 64174.88 within 1ms, a third cluster
   ~64232 ($58 higher), $90 range in 8 seconds at a quiet hour. Those wicks were never printed by any exchange.
   MT5 CANNOT FIX IT: quotes filtration is a "reject unless the feed insists" system (soft/hard/discard). Soft is at
   100000 pt = $1000, so $95 gaps aren't even suspicious; tightening it is blocked by the dialog's own 4-5×spread floor
   AND by the Filter=N shift rule (venues alternate hundreds of times/sec, so any N is reached in ms). quotes_filtration.htm.
   DONE MEANWHILE: fixed Spread=5000 ($50) applied and verified 07-31 — ask is derived from bid, so ALL ask-side venue
   noise is gone and every tick now shows exactly 50.00. Bid-side jumps remain; that is the whole of what's left.
   FIX (acceptor, not yet built): filter to a single exchange id, OR aggregate to best bid/best offer across venues —
   the _venues dictionary already collects everything needed for either. Note "just forward what the WS sends" is not a
   third option: four books under one name is not one market, and a client can be stopped out by a wick nobody quoted.
   RELATED (unrelated to venues): dedup is OFF ("forward EVERY frame, even unchanged"); 'changed' is already computed so
   re-enabling is one line. Cuts tick volume only — it does NOT reduce venue jumps (alternating venues always differ).
   TOOL READY (untested): MassiveGapConverter writes REAL ms ticks from the trades_v1 flat file, with a per-exchange
   filter. Caveat: trades carry NO bid/ask, so any spread is synthetic — historical crypto QUOTES do not exist.

5. Acceptor dashboard — PARKED in `git stash`, incompatible with service mode as designed.
   WinForms monitor built and run 2026-07-29/30: Sessions / Symbols (sortable + silent filter) / Venues (one row per
   symbol AND exchange) / Health (WS state, [RES], incident history) + status bar. UI POLLED snapshots on a 1s timer so
   the ~1000 msg/s feed could not wedge the window; per-message FIX traffic deliberately not shown. It earned its keep —
   the Venues tab is what proved Open #4.
   WHY PARKED: the acceptor now runs as a Windows Service (see DONE 07-31), and a service runs in Session 0 where no GUI
   can be shown. A second instance cannot be launched to view it either — the port-4500 single-instance guard kills it.
   TO REVIVE: split engine and viewer into two processes with IPC between them. That is real work, not a stash pop.
   `git stash list` / `git stash pop` recovers the code; design notes are in PROGRAM_FLOW section 9.

6. Deferred code items (previewed/known, none applied):
   - per-session send queues — the consumer serves ALL sessions on ONE thread, so a slow FIX client backs up the shared
     queue and costs EVERY consumer dropped quotes. Same class of bug as the 06-30 Massive fix, one layer down.
     REQUIRED before onboarding an external consumer (cTrader).
   - W-on-first-tick — a symbol with no cached price at subscribe gets a 35=Y and never a snapshot, so its updates arrive
     with no prior W. Harmless for our initiator (W and X parse identically); a strict consumer may discard them.
     BuildSnapshot already exists — it just is not retried.
   - SecurityListRequest (35=x/y) — lets a consumer discover the symbol catalogue instead of being sent a list. Optional:
     the spec doc solves the same problem.
   - push mode (Option B) — REJECTED for now: all-or-nothing, so it cannot serve two consumers wanting different symbol
     sets, and the 2s grace-window design double-subscribes a slow client (every tick forwarded twice).
   - initiator handler for 35=Y — currently logs "unsupported Y" instead of naming the symbol. Cosmetic.
   - unsubscribe (263=2) — works only for a known MDReqID; an unknown one wrongly falls through and triggers snapshots.
     No "unsubscribe all".
   - initiator credentials are still hardcoded in ToAdmin — move to App.config so a rotation doesn't need a rebuild.
   - STALE FROM THE RENAME: CTraderSymbolMap still maps "testBTCUSD" (dormant while CTraderEnabled=false, but it will
     silently skip every order when the spike resumes); MassiveGapConverter still writes testXXX.csv, so the next gap-fill
     import will match no symbol.

## 2. DONE / CONFIRMED

- 2026-06-23
  [PROBLEM]  FileStore persisted every msg → 2GB hard-freeze + RAM leak (CRITICAL for any market-data session).
  [SOLUTION] PersistMessages=N on both legs.

- 2026-06-23
  [PROBLEM]  process died on an MT5-server blip (Environment.Exit).
  [SOLUTION] reconnect-forever 1s→30s, no Exit (initiator→MT5 + acceptor→WS).

- 2026-06-25
  [PROBLEM]  no disconnect visibility.
  [SOLUTION] Telegram WS alerts (acceptor): ⚠️ down / ✅ up, 3x retry + [TG] logging → "MT5 Gateway Alerts".

- 2026-06-30
  [PROBLEM]  inline FIX SendToTarget on the read thread stalled the socket → Massive i/o-timeout (ConnectionReset 10054).
  [SOLUTION] decoupled read loop: reader → bounded Channel(DropOldest) → consumer. Confirmed by Massive support 06-27; detail PROGRAM_FLOW §7.

- 2026-06-30
  [PROBLEM]  one log file per leg, hard to isolate a day.
  [SOLUTION] per-day files (Acceptor/Initiator.YYYY-MM-DD.log); console auto-timestamped.

- 2026-07-02
  [PROBLEM]  a feed stall with WS=Open fires no disconnect alert.
  [SOLUTION] silent-stall watchdog: [STALL] at 90s, Telegram at 300s (skip benign blips).

- 2026-07-03
  [PROBLEM]  close-by needed the dealer to compute matched volume (execution model).
  [SOLUTION] CONFIRM model (server matches); removed the entire Manager API dependency (its only live use). Sink 939→443 lines.

- 2026-07-06
  [PROBLEM]  sink blind to MT5 dropping the gateway.
  [SOLUTION] gateway alerts (initiator) ⚠️/✅ via OnServerDisconnect/Stop/Shutdown (1=trade, 2=history).

- 2026-07-06
  [PROBLEM]  bundling last+bid/ask → MT5 "No prices"/spread-0.
  [SOLUTION] rule: BID/ASK only in one SendTicks (chart "by bid price").

- 2026-07-06
  [PROBLEM]  frozen Market Watch after the A/B server swap — App.config GatewayListen had the IP but no :PORT, so the gateway
             returned OK but never listened on 2500 (netstat empty, MT5 "TestGW offline").
  [SOLUTION] GatewayListen must be IP:PORT (e.g. GATEWAY_HOST:2500). 3-way match on a swap: GatewayListen == .cfg address
             == MT5 admin "Gateway server".

- 2026-07-09
  [PROBLEM]  open Q — are Massive crypto minute_aggs trade- or quote-derived? (affects how faithfully bars/ticks replay).
  [SOLUTION] Massive support confirmed: "OHLCV is always derived from Trade data" — trade-based. (Structural corroboration:
             crypto has NO historical quote product — Quotes is live-WebSocket only — so aggregates can only be trade-built.
             Second aggregates presumed same by "always"; a one-line confirmation to Massive is still queued.)

- 2026-07-13
  [PROBLEM]  quote session not set for Saturday/Sunday on the crypto symbols → MT5 discards weekend ticks → recurring
             weekend chart gap (feed was healthy; this dragged across 2 weekends: 04-05 and 11-12).
  [SOLUTION] MT5 admin → Symbols → <symbol> → Sessions → Quotes → add Saturday + Sunday 00:00-24:00.

- 2026-07-13
  [PROBLEM]  open Q — what feeds BTC/ETH when our gateway is off (source unidentified).
  [SOLUTION] RESOLVED: the non-test BTCUSD/BTCEUR/… come from a DEMO datafeed (Source=demo, Exchange XCCC, Sector Crypto),
             independent of the gateway — confirmed: with the initiator closed, the BTCUSD chart kept moving. (Demo feed is
             low quality — spread 0, sparse/gappy ticks — NOT a usable live reference; live-feed replication is Open Item #4.)

- 2026-07-14
  [PROBLEM]  reboot → neither process auto-started (market frozen all day). Acceptor's "restart on failure" was greyed out.
  [SOLUTION] Task Scheduler "At startup" task on both boxes. Start in = the exe's OWN folder (wrong dir = 0x1, empty log).
             Grey-out = the General tab's "Configure for" level: acceptor was created at Vista/Server 2008 (XML v1.1),
             whose schema has no <RestartOnFailure>; the initiator was v1.4 and had it. Set Configure for → Windows
             Server 2022, then tick restart 1 min × 3. Both verified. Task XMLs kept in Reference\ (import with
             Register-ScheduledTask -Xml … -User … -Password …; the XML's SID is machine-specific).
             CAVEAT: fires only on process EXIT — the Open #2 hang leaves the process alive, so it won't catch that.

- 2026-07-14
  [PROBLEM]  an initiator restart wasn't alerted (a process can't page about its own downtime), and the acceptor-down alert
             was slow (60s).
  [SOLUTION] (a) acceptor FIX-client down/up alert — OnLogout/OnLogon of the MarketDataFeed session, 20s grace → ⚠️/✅ so the
             acceptor pages when the initiator drops (mirror of the initiator watching the acceptor); (b) initiator feed-silent
             60s→30s (poll 10s). Both verified live 07-14 (feed-silent @31s; FIX CLIENT DOWN/reconnected fired on restart).

- 2026-07-14
  [PROBLEM]  no way to backfill a chart gap — lost weekends (04-05, 11-12) and the 07-13 outage left holes in the
             chart, and MT5 only builds bars from LIVE ticks, so a gap never self-heals.
  [SOLUTION] MassiveGapConverter VALIDATED end-to-end (user-confirmed 2026-07-14: gap fills without issue).
             Chart gap = Minute aggregates → "Chart BARS" → MT5 admin Charts → Import (the 07-13 gap filled with
             960 bars). REST (custom-bars) and flat file both work; From/To are in SERVER clock, offset stays +1.
             Also supports Day aggregates, an S3 download button, and Trades → real ms ticks (that last path is
             untested — tracked under Open #4). NOTE: ticks do NOT draw the chart; only BARS do.

- 2026-07-16
  [PROBLEM]  a pending order reaching its EXPIRY sent TA_EXPIRATION to the gateway sink, which handled neither branch →
             "[DEALER] UNHANDLED action=TA_EXPIRATION — no dealer answer sent" → the expired order's request hung (locked).
             (Untested before because it only fires when a pending order actually reaches its expiry time.)
  [SOLUTION] added TA_EXPIRATION to the first (CONFIRM-model) branch in MT5GatewaySink.ProcessTradeRequest — same
             confirm-DONE path as TA_REMOVE/TA_PENDING. Verified 07-16 (req#5800954: ANSWER confirm OK, order removed
             cleanly, no UNHANDLED line). NOTE: the recurring "unhandled dealer actions hang" risk still applies to any
             OTHER action not in the two branches — see 07-27 (stop-outs) for the last of them.

- 2026-07-17
  [PROBLEM]  TA_ACTIVATE_STOPLIMIT (stop level hit) was in the fill branch → sink filled it at DealPrice(PriceOrder)=the
             STOP price, skipping the limit stage (#151881 filled 1859.64 vs ask 1861.06).
  [SOLUTION] moved to the CONFIRM branch; MT5 converts it to OP_BUY_LIMIT and fills later via TA_SERVER_FIRST. Verified
             07-17 (#151883). NOTE: on a stop-limit, PriceOrder=STOP level, PriceTrigger=LIMIT price.

- 2026-07-17
  [PROBLEM]  redundant null checks (confirm==null log+return; "Position is null" spam) — the confirm guard duplicated the
             enclosing try/catch.
  [SOLUTION] removed both, both branches. (Committed with the STOPLIMIT fix.)

- 2026-07-20
  [PROBLEM]  ".cfg is mandatory" (2026-07-15) only held with args=null — the .cfg is matched by EXE base name, so N
             gateways from one exe would all read the same file.
  [SOLUTION] pass identity as ARGS to CreateGateway (/name /address /login /password /timezone) — verified 07-20 with no
             .cfg. Gateway + FIX CompIDs now App.config-driven, so ONE binary runs N initiators (differ only in
             GatewayName / GatewayListen / FixSenderCompID). (initiator 98295f5)

- 2026-07-20
  [PROBLEM]  N MT5 gateways naively = N acceptors = N Massive WebSockets, but Massive allows 1/key. Also _mdFeed was a
             SINGLE field → a 2nd initiator orphaned the 1st's feed and the 1st logout stopped the wrong one (ticks broke
             on the first disconnect).
  [SOLUTION] ONE acceptor holds the WS, re-broadcasts over FIX to N initiators. _mdFeed → dict keyed by SessionID (logs
             "active sessions=N"); added a 2nd [SESSION] MarketDataFeed→Client2 (2nd initiator MUST use a different
             SenderCompID or it evicts the first). Verified 07-21 (TestGW :2500 + TestGW1 :2006). (acceptor 911bd25)
             NOTE: WS single-instance guard = commit 76e121e (2026-07-10; its "open item #6" pointer is stale).

- 2026-07-21
  [PROBLEM]  N initiators share one Telegram group → alerts identical, can't tell which dropped.
  [SOLUTION] TelegramNotifier.SetInstance() tags every alert [name | IP:port | SenderCompID]. (initiator 080e37e)

- 2026-07-21
  [PROBLEM]  Open #5: 4 of 8 order types were unverified (the STOP family).
  [SOLUTION] all 8 now confirmed in History. BUY_STOP (#151796, triggers on ask) / SELL_STOP (#151797, on bid,
             dealAction=1) / BUY_STOP_LIMIT (#151883 after the STOPLIMIT fix) / SELL_STOP_LIMIT — correct side + price.
             Open #5 closed.

- 2026-07-27  (acceptor 0c8d840 / initiator 6390156)
  [PROBLEM]  TA_STOPOUT_ORDER/POSITION (104/105) hit neither branch → forced liquidation locked forever.
  [SOLUTION] both to the CONFIRM branch; 105 also sets confirm.Price(close px). Verified 07-27 req#6753112/3.
             CAVEAT: the MT5 route must include the stop-out request types or the sink never sees them.

- 2026-07-27  (acceptor 0c8d840 / initiator 6390156)
  [PROBLEM]  the MD feed had no authentication — any client reaching :4500 with the right CompIDs got the stream.
  [SOLUTION] Logon now validates Username(553)/Password(554). Deploy both sides together or initiators lock out.

- 2026-07-27  (acceptor 0c8d840 / initiator 6390156)
  [PROBLEM]  a priceless symbol got SILENCE, and W/X carried a fabricated MDEntrySize=5,000,000.
  [SOLUTION] send MarketDataRequestReject (35=Y) instead; dropped MDEntrySize + NumberOfOrders (price-only).

- 2026-07-27  (acceptor 0c8d840 / initiator 6390156)
  [PROBLEM]  the acceptor renamed symbols (SymbolPrefix + dash surgery) — a hub must have no naming opinion.
  [SOLUTION] PASS-THROUGH: publish the vendor pair name (BTC-USD) untouched; symbols.txt + MT5 re-imported dashed.
             DEPLOY ORDER: import the dashed MT5 symbols FIRST, or every tick is dropped silently.

- 2026-07-28  (acceptor 0c8d840 + b8f738a)
  [PROBLEM]  SenderCompID "MarketDataFeed" was hardcoded in two places, so a config-only rename fed nothing.
  [SOLUTION] renamed to "Server" behind one constant (FeedSenderCompID); quickfix.cfg cut to one session.
             Deploy both sides together — the initiator dials the acceptor by that exact name.

- 2026-07-28  (acceptor 0c8d840)
  [PROBLEM]  Logon credentials were C# constants, so rotating them meant a rebuild.
  [SOLUTION] Username/Password are per-[SESSION] keys in quickfix.cfg. Initiator still hardcodes its copy.

- 2026-08-03
  [PROBLEM]  the acceptor served crypto only; the Currencies plan also provides an FX quote feed.
  [SOLUTION] second MassiveFeed for /forex (ev "C", fields p/b/a) + Crypto/ForexEnabled switches; 1345 pairs
             live, verified 08-03. Keys standardised to Massive<Crypto|Forex>WsUrl / Subscriptions.

- 2026-07-31
  [PROBLEM]  net48 blocked UseWindowsService, so running the acceptor as a service needed an NSSM wrapper.
  [SOLUTION] net8.0 + Generic Host + UseWindowsService → sc.exe create works directly. Verified 07-31.
             Deploy notes + QuickFIXn 1.10→1.14 API breaks: PROGRAM_FLOW §1/§8, acceptor-service-runbook.txt.

