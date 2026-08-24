# MT5Gateway.Acceptor.QuickFix

The **market-data feed acceptor**. It streams crypto quotes from Massive over a
WebSocket, caches the latest bid/ask per symbol, and serves them to the MT5 gateway
initiator as FIX 4.4 `MarketDataSnapshotFullRefresh` (on subscribe) +
`MarketDataIncrementalRefresh` (pushed on each price change). QuickFIX/n (Apache 2.0) replaces the
commercial OnixS engine.

Renamed from `ExchangeEmulator.QuickFix`. This build is **market-data only** — the
old order-emulation state machine (`Exchange.cs`, fill modes) is not part of it;
MT5 owns order execution.

Pairs with **`..\MT5Gateway.Initiator.QuickFix\`** (the MT5 gateway).

## Data flow

```
Massive WS (wss://socket.massive.com/crypto)
        │  XQ quote frames {"pair":"BTC-USD","bp":..,"ap":..}
        ▼
   MassiveFeed  ──► in-memory cache (per pair)
        │
        ▼  GetBidAsk: MT5 "BTCUSD" → Massive "BTC-USD"
   MarketDataFeed ──► FIX 4.4 snapshot + event-driven incremental push (on change) ──► initiator
```

## Stack

| Component | Version | Notes |
|---|---|---|
| Target framework | net48 / x64 | |
| QuickFIXn.Core | 1.10.0 | last release targeting netstandard2.0 (net48-compatible); 1.11+ went net6+ |
| QuickFIXn.FIX4.4 | 1.10.0 | package id **has a dot** (`FIX4.4`) at this version |
| Newtonsoft.Json | 13.0.3 | parses Massive WS frames (`JArray`/`JObject`) |

## Files

| File | Purpose |
|---|---|
| `Program.cs` | Entry — starts `MassiveFeed` + `ThreadedSocketAcceptor`, runs until Enter |
| `MarketDataAcceptor.cs` | `IApplication` + `MessageCracker`; one `MarketDataFeed` per logged-on `MarketDataFeed` session; routes `MarketDataRequest` |
| `MarketDataFeed.cs` | Snapshot on subscribe + event-driven `MarketDataIncrementalRefresh` push (fires on each changed quote via `MassiveFeed.TickReceived`); maps MT5 symbol → Massive pair; skips symbols with no tick yet (never pushes a fake price) |
| `MassiveFeed.cs` | Massive WebSocket client: auth → subscribe → parse `XQ` quotes; supervisor reconnect (1 s→30 s backoff); per-minute `alive`/`[TICKSTAT]` pulse to console + `MT5Gateway.Acceptor.log` |
| `ConfigHelper.cs` | Local appSettings reader (replaces the old cross-project link) |
| `quickfix.cfg` | Two acceptor sessions on port 4500: `MarketDataFeed←Client`, `TradingGateway←Client` (trading session declared but unused) |
| `App.config` | Massive WebSocket settings |
| `spec/FIX44.xml` | FIX 4.4 data dictionary |

## Configuration

```xml
<add key="MassiveApiKey"        value="YOUR_MASSIVE_KEY" />
<add key="MassiveCryptoWsUrl"         value="wss://socket.massive.com/crypto" />
<add key="MassiveCryptoSubscriptions" value="XQ.BTC-USD" />
```

| Key | Notes |
|---|---|
| `MassiveApiKey` | sent in the WS `auth` message (kept out of the log) |
| `MassiveCryptoWsUrl` | per asset class: `/crypto`, `/stocks`, `/forex`, `/futures`, `/options`, `/indices` |
| `MassiveCryptoSubscriptions` | comma-separated `CHANNEL.SYMBOL`. Crypto channels: `XQ` quotes, `XT` trades, `XA`/`XAS` aggregates, `FMV` fair value. Only `XQ` is consumed today. |

**Symbol mapping** is automatic in `MarketDataFeed.GetBidAsk`: an MT5 symbol like
`BTCUSD` has `-` inserted before the 3-char quote → `BTC-USD` (the Massive cache key).
Keep `MassiveCryptoSubscriptions` in sync with the symbols the initiator requests.

### Massive plan tier

The WebSocket endpoint needs a streaming-enabled plan. Otherwise `MT5Gateway.Acceptor.log`
shows `status: auth_failed - ... websocket access`. The supervisor retries forever
(so the feed recovers automatically if you upgrade mid-session); edit
`MassiveFeed.SupervisorLoop` to bail on `auth_failed` if that's wrong for you.

## Logging

- `MT5Gateway.Acceptor.log` (next to the exe): connect/auth/subscribe events + a per-minute
  `alive:` heartbeat with the tick count. Per-tick lines are **off** by default;
  set env `MASSIVE_LOG_TICKS=1` to enable them (no rebuild).
- QuickFIX/n screen log stays on for session events.

## Build & run

```bash
cd MT5Gateway.Acceptor.QuickFix
dotnet build -c Debug
bin\Debug\net48\MT5Gateway.Acceptor.QuickFix.exe   # optional arg: path to quickfix.cfg
```

Listens on `0.0.0.0:4500`. Startup:

```
[Massive] started, url=wss://socket.massive.com/crypto, subs=[XQ.BTC-USD]
[OnCreate] FIX.4.4:MarketDataFeed->Client
[OnCreate] FIX.4.4:TradingGateway->Client
[Acceptor] started; press <enter> to quit
```

`<enter>` to quit. (A `WaitForLogout not implemented` line on shutdown is a harmless
v1.10 log line.)

## Known limitations

- **Only `XQ` (crypto quotes) is consumed.** Add `XT`/`XA`/`XAS`/`FMV` cases in
  `MassiveFeed.HandleObjAsync` for trades/aggregates.
- **Trading session unused.** `TradingGateway←Client` is declared in `quickfix.cfg`
  for a future order-entry session; nothing handles it yet.
- **No custom FIX dialect.** Non-standard OnixS fields/groups aren't in
  `spec/FIX44.xml`; add them and regenerate via QuickFIX/n `DDTool` if needed.

## License

- QuickFIX/n: Apache 2.0 — https://github.com/connamara/quickfixn/blob/master/LICENSE
- Newtonsoft.Json: MIT


## Configuration

Connection details and credentials in this repo are placeholders (`DB_HOST`, `YOUR_DB_PASSWORD`, `MT5_SERVER_HOST`, etc.). Replace them with real values locally before running. Do not commit real credentials.
