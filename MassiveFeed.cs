using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.IO;
using System.Net.WebSockets;
using System.Text;
using System.Threading;
using System.Threading.Tasks;
using System.Threading.Channels;
using Newtonsoft.Json.Linq;

namespace MT5Gateway.Acceptor.QuickFix
{
    /// <summary>
    /// Massive crypto quotes WebSocket feed (paid plan).
    ///   Endpoint:  wss://socket.massive.com/crypto
    ///   Auth:      {"action":"auth","params":"&lt;API_KEY&gt;"}        -> {"ev":"status","status":"auth_success"}
    ///   Subscribe: {"action":"subscribe","params":"XQ.BTC-USD"}    (comma-separated for many)
    ///   Quote frame (XQ): {"ev":"XQ","pair":"BTC-USD","bp":&lt;bid&gt;,"ap":&lt;ask&gt;,...}
    /// Public surface: Start / TryGetLatestPrice / Dispose. Cache key is the Massive pair, e.g. "BTC-USD".
    /// Docs: https://massive.com/docs/websocket/crypto/quotes
    /// </summary>
    internal class MassiveFeed : IDisposable
    {
        /// <summary>Raised on each CHANGED quote: (massivePair, bid, ask). Wired to the FIX push.</summary>
        public event Action<string, double, double> TickReceived;

        private readonly string _wsUrl, _apiKey, _subs;   // _subs e.g. "XQ.BTC-USD" (comma-separated)
        // The ONLY things that differ per asset class. Everything else — auth, batched subscribe, bounded
        // channel + consumer, reconnect/backoff, stall watch, [TICKSTAT], Telegram — is shared.
        //   crypto: ev "XQ", fields pair / bp / ap      (defaults)
        //   forex:  ev "C",  fields p    / b  / a
        private readonly string _evName, _fPair, _fBid, _fAsk;
        private readonly ConcurrentDictionary<string, TickSnapshot> _latest =
            new ConcurrentDictionary<string, TickSnapshot>();

        // [EXCH DIAG] temporary — log each distinct Massive exchange id seen, to expose multi-venue mixing.
        private readonly HashSet<string> _seenExchanges = new HashSet<string>();

        // [TICKSTAT] per-minute per-pair counters (reset each heartbeat). Written by the CONSUMER thread and
        // READ by the supervisor thread when it builds the disconnect snapshot — so they MUST be concurrent
        // (post-decouple). ConcurrentDictionary.Values enumerates as a safe snapshot (no "collection modified";
        // that race caused an InvalidOperationException mislabeled "connect FAILED" on 2026-06-30 12:01).
        // Separates "silent" (no frames) from "static" (frames but no price change) from "moved" (price changed).
        private readonly ConcurrentDictionary<string, int> _rxCount = new ConcurrentDictionary<string, int>();
        private readonly ConcurrentDictionary<string, int> _chgCount = new ConcurrentDictionary<string, int>();

        private ClientWebSocket _ws;
        private CancellationTokenSource _cts;
        private Task _supervisor;
        private bool _started;                              // logon-gate: the WS opens on the FIRST FIX logon only
        private readonly object _startLock = new object();

        // Decouple (2026-06-30): the WS read loop hands raw frames to this bounded channel and returns
        // immediately; a separate ConsumerLoop does the slow work (parse + FIX SendToTarget). A blocked
        // FIX send can now only back up the QUEUE (which drops the oldest/stale quote), never the Massive
        // socket — that inline-send backpressure was what let the server's write time out and force-close
        // us (ConnectionReset 10054). See PROJECT_STATUS.md §6 / PROGRAM_FLOW.md section 7.
        private Channel<string> _channel;
        private Task _consumer;

        // Telegram alerting: true once we've sent a "disconnected" alert, so repeated reconnect
        // attempts don't spam — exactly one "down" then one "up" message per outage.
        private bool _wsAlertedDown = false;
        // Incident pairing: each WS drop gets an id echoed on reconnect (WS-1 down -> WS-1 up).
        private int _wsIncidentSeq = 0;
        private string _wsIncident = "";
        // Incident pairing for the feed-stall (WS Open but no ticks): STALL-1 -> STALL-1.
        private int _stallIncidentSeq = 0;
        private string _stallIncident = "";

        // Disconnect diagnostics:
        private DateTime _lastFrameUtc = DateTime.MinValue;  // when the last XQ frame arrived (stall detector)
        private DateTime _downSinceUtc = DateTime.MinValue;  // when the current outage began -> "down for Xs" on reconnect
        private long _lastMinuteFrames = 0;                  // total frames in the last completed [TICKSTAT] minute
        private string _lastDropCause = "";                  // concise cause of the most recent drop (for the alert)

        private static readonly TimeSpan StaleAfter = TimeSpan.FromSeconds(60);

        // Per-tick logging OFF by default (a 24/7 feed would grow the log to GB).
        // Set env MASSIVE_LOG_TICKS=1 to enable tick-level lines (no rebuild).
        private static readonly bool LogEveryTick =
            Environment.GetEnvironmentVariable("MASSIVE_LOG_TICKS") == "1";
        private static readonly TimeSpan HeartbeatInterval = TimeSpan.FromSeconds(60);
        private DateTime _lastHeartbeat = DateTime.MinValue;

        // Silent-stall watchdog (2026-07-02): alerts if ticks STOP while the WS is still Open. That case
        // produces NO disconnect error (so the WS alerts never fire) AND the [TICKSTAT] heartbeat is
        // frame-driven (so it goes quiet too) — hence a separate, feed-independent timer. Reuses _lastFrameUtc.
        private Task _stallWatch;
        private bool _stallAlerted = false;        // logged the stall onset (StallAfter) — forensic, NOT paged
        private bool _stallTelegramSent = false;   // escalated the stall to Telegram (prolonged only) — see StallTelegramAfter
        private static readonly TimeSpan StallAfter = TimeSpan.FromSeconds(30);           // no ticks this long while Open = log [STALL]  (30s: in 24/7 crypto, 30s of silence is already abnormal — user 2026-07-08)
        private static readonly TimeSpan StallTelegramAfter = TimeSpan.FromSeconds(30);   // and PAGE at the same 30s (tiers collapsed to one; a WS *disconnect* still pages immediately — this covers socket-Open-but-silent)

        private static readonly object _logLock = new object();
        // Per-day log files in a Logs\ subfolder next to the exe, e.g. Logs\MT5Gateway.Acceptor.2026-06-30.log.
        // Each day = its own file (rolls over at midnight) so a single day's run is easy to isolate when troubleshooting.
        private static readonly string _logDir = Path.Combine(AppContext.BaseDirectory, "Logs");
        private static string CurrentLogPath() =>
            Path.Combine(_logDir, $"MT5Gateway.Acceptor.{DateTime.Now:yyyy-MM-dd}.log");
        private static void WriteLog(string line)
        {
            lock (_logLock)
            {
                try
                {
                    Directory.CreateDirectory(_logDir);   // idempotent; no-op once the folder exists
                    File.AppendAllText(CurrentLogPath(), line + Environment.NewLine);
                }
                catch { }
            }
        }
        private static void Log(string msg)
        {
            WriteLog($"[{DateTime.Now:yyyy-MM-dd HH:mm:ss.fff}] {msg}");
        }
        // Like Log, but also echoes to the console — used for the once-a-minute heartbeat / [TICKSTAT]
        // pulse so the acceptor console isn't silent between session events.
        private static void Logc(string msg)
        {
            var line = $"[{DateTime.Now:yyyy-MM-dd HH:mm:ss.fff}] {msg}";
            Console.WriteLine(line);
            WriteLog(line);
        }

        /// <remarks>Defaults are the crypto values, so existing call sites are unaffected.</remarks>
        public MassiveFeed(string apiKey, string wsUrl, string subs,
                           string evName = "XQ", string pairField = "pair",
                           string bidField = "bp", string askField = "ap")
        {
            _apiKey = apiKey; _wsUrl = wsUrl; _subs = subs;
            _evName = evName; _fPair = pairField; _fBid = bidField; _fAsk = askField;
            TelegramNotifier.Log = Log;   // route [TG] send results (ok / retry / failure reason) into the acceptor log
        }

        public void Start()
        {
            // Idempotent: called from MarketDataAcceptor.OnLogon, which can fire on every FIX reconnect.
            // Only the FIRST logon actually opens the WebSocket; later calls are no-ops (no re-subscribe churn).
            lock (_startLock)
            {
                if (_started) return;
                _started = true;
            }
            _cts = new CancellationTokenSource();
            // Bounded + DropOldest: the reader hands frames here and returns instantly. If the consumer
            // (parse + FIX send) ever lags, the OLDEST queued quotes are evicted (stale anyway) instead of
            // the queue growing without bound (that unbounded growth is what gave us the 2GB freeze before).
            // SingleReader/SingleWriter: exactly one consumer reads + one read loop writes -> fast lock-free
            // path. Capacity 10000 is tunable (~a few seconds of peak burst before it starts dropping).
            _channel = Channel.CreateBounded<string>(new BoundedChannelOptions(10000)
            {
                FullMode = BoundedChannelFullMode.DropOldest,
                SingleReader = true,
                SingleWriter = true
            });
            _consumer = Task.Run(ConsumerLoop);
            _supervisor = Task.Run(SupervisorLoop);
            _stallWatch = Task.Run(StallWatchLoop);   // silent-stall detector -> Telegram
        }

        public bool TryGetLatestPrice(string symbol, out double bid, out double ask)
        {
            if (_latest.TryGetValue(symbol, out var snap) &&
                (DateTime.UtcNow - snap.ReceivedAt) < StaleAfter)
            {
                bid = snap.Bid; ask = snap.Ask;
                return true;
            }
            bid = 0; ask = 0;
            return false;
        }

        public void Dispose()
        {
            try { _cts?.Cancel(); } catch { }   // _cts.Cancel() is the only shutdown trigger
            try { _channel?.Writer.TryComplete(); } catch { }   // let the consumer drain + exit cleanly
            try { _ws?.Dispose(); } catch { }
        }

        // Reconnect manager: connect -> auth -> read until disconnect -> backoff -> reconnect, until cancelled.
        private async Task SupervisorLoop()
        {
            int backoffMs = 1000;
            Log($"Supervisor: started, url={_wsUrl}, subs={_subs}");

            while (!_cts.IsCancellationRequested)
            {
                try
                {
                    _ws = new ClientWebSocket();
                    await _ws.ConnectAsync(new Uri(_wsUrl), _cts.Token);
                    Logc($"Supervisor: connected, state={_ws.State}");
                    var connectedAt = DateTime.UtcNow;
                    _lastFrameUtc = DateTime.UtcNow;   // reset the stall clock so a fresh session isn't flagged before its first frame
                    _lastDropCause = "";   // reset per session; set in ReadLoopAsync when this socket drops
                    if (_wsAlertedDown)
                    {
                        // How long the feed was actually dark: from the drop until this socket came back Open.
                        var downFor = _downSinceUtc == DateTime.MinValue ? TimeSpan.Zero : DateTime.UtcNow - _downSinceUtc;
                        Logc($"Supervisor: WS reconnected [{_wsIncident}] after {downFor.TotalSeconds:F1}s down");
                        TelegramNotifier.Send($"🟢 MT5 Acceptor: WS RECONNECTED [{_wsIncident}]",
                            $"resolves [{_wsIncident}] — feed was down for {downFor.TotalSeconds:F1} seconds\nstate={_ws.State}");
                        _wsAlertedDown = false;
                    }
                    backoffMs = 1000;
                    // Authenticate; the subscribe is sent once we receive status=auth_success.
                    await SendAsync($"{{\"action\":\"auth\",\"params\":\"{_apiKey}\"}}", masked: "auth");
                    await ReadLoopAsync();
                    // Feed-health snapshot at the drop (read loop has stopped, so these are stable):
                    //   up      = how long this socket lived
                    //   lastMin = frames in the last completed [TICKSTAT] minute (stable per-min number)
                    var upFor = DateTime.UtcNow - connectedAt;
                    var cause = string.IsNullOrEmpty(_lastDropCause) ? $"state={_ws?.State}" : _lastDropCause;
                    _downSinceUtc = DateTime.UtcNow;   // start the outage clock (read by the RECONNECTED alert)

                    Logc($"Supervisor: ReadLoop returned, will reconnect | up {upFor:hh\\:mm\\:ss} | last min {_lastMinuteFrames} frames | cause {cause}");
                    if (!_wsAlertedDown)
                    {
                        _wsIncident = $"WS-{++_wsIncidentSeq}";
                        TelegramNotifier.Send($"🔴 MT5 Acceptor: WS DISCONNECTED [{_wsIncident}] — socket dropped, reconnecting",
                            $"cause: {cause}\nup {upFor:hh\\:mm\\:ss} | last min {_lastMinuteFrames} frames\nreconnecting…");
                        _wsAlertedDown = true;
                    }
                }
                catch (OperationCanceledException) { break; }
                catch (Exception ex)
                {
                    Logc($"Supervisor: connect FAILED - {ex.GetType().Name}: {ex.Message}");
                    if (!_wsAlertedDown)
                    {
                        TelegramNotifier.Send("🔴 MT5 Acceptor: WS CONNECT FAILED", $"{ex.GetType().Name}: {ex.Message}");
                        _wsAlertedDown = true;
                    }
                }

                if (_cts.IsCancellationRequested) break;
                try { await Task.Delay(backoffMs, _cts.Token); } catch (OperationCanceledException) { break; }
                backoffMs = Math.Min(backoffMs * 2, 30000);
            }
            Log("Supervisor: stopped");
        }

        // Feed-independent watchdog: catches the "WS Open but no ticks" silent stall that the disconnect
        // alerts can't see. Logs [STALL] AND pages Telegram at 30s (user 2026-07-08: in 24/7 crypto, 30s of
        // silence while the socket is Open is already abnormal). A real WS *disconnect* pages immediately via
        // the disconnect alert — this covers the socket-Open-but-silent case only. One recovery message iff we
        // paged. Gated on WS=Open + no active disconnect alert so it never double-fires on a real outage.
        // Wakes every 10s so a 30s stall is caught within ~30-40s; cost negligible. See PROJECT_STATUS.md §2.
        private async Task StallWatchLoop()
        {
            while (!_cts.IsCancellationRequested)
            {
                try { await Task.Delay(10000, _cts.Token); } catch (OperationCanceledException) { break; }
                if (_lastFrameUtc == DateTime.MinValue) continue;                 // no ticks yet (startup)
                if (_ws == null || _ws.State != WebSocketState.Open) continue;    // a real disconnect is handled elsewhere
                if (_wsAlertedDown) continue;                                     // outage already alerted — don't double-fire

                var gap = DateTime.UtcNow - _lastFrameUtc;

                // Tier 1 (StallAfter, 90s): log the stall onset — forensic detail, NOT paged (most stalls self-heal in seconds).
                if (!_stallAlerted && gap >= StallAfter)
                {
                    _stallAlerted = true;
                    Logc($"[STALL] no ticks for {gap.TotalSeconds:0}s while WS=Open — feed silent (log only; Telegram at {StallTelegramAfter.TotalSeconds:0}s)");
                }
                // Tier 2 (StallTelegramAfter, prolonged): only NOW escalate to Telegram, so benign self-healing blips stay out of the chat.
                if (!_stallTelegramSent && gap >= StallTelegramAfter)
                {
                    _stallTelegramSent = true;
                    _stallIncident = $"STALL-{++_stallIncidentSeq}";
                    Logc($"[STALL] no ticks for {gap.TotalSeconds:0}s [{_stallIncident}] — escalating to Telegram");
                    TelegramNotifier.Send($"🟡 MT5 Acceptor: FEED STALL [{_stallIncident}] — socket still connected, no ticks",
                        $"no ticks for {gap.TotalSeconds:0}s | last tick {_lastFrameUtc.ToLocalTime():HH:mm:ss} | WS state=Open");
                }
                // Resume: reset both tiers; send a Telegram recovery ONLY if we actually paged the stall.
                else if (_stallAlerted && gap < StallAfter)
                {
                    Logc($"[STALL] feed resumed [{_stallIncident}] — ticks flowing again");
                    if (_stallTelegramSent)
                        TelegramNotifier.Send($"🟢 MT5 Acceptor: feed resumed [{_stallIncident}] — ticks flowing",
                            $"resolves [{_stallIncident}] — ticks flowing again | last tick {_lastFrameUtc.ToLocalTime():HH:mm:ss}");
                    _stallAlerted = false;
                    _stallTelegramSent = false;
                }
            }
        }

        private async Task SendAsync(string json, string masked = null)
        {
            var bytes = Encoding.UTF8.GetBytes(json);
            await _ws.SendAsync(new ArraySegment<byte>(bytes), WebSocketMessageType.Text, true, _cts.Token);
            Log($"sent: {masked ?? json}");   // 'masked' keeps the API key out of the log
        }

        private async Task ReadLoopAsync()
        {
            var buffer = new byte[32768];
            var sb = new StringBuilder();
            try
            {
                while (!_cts.IsCancellationRequested && _ws.State == WebSocketState.Open)
                {
                    WebSocketReceiveResult result;
                    try { result = await _ws.ReceiveAsync(new ArraySegment<byte>(buffer), _cts.Token); }
                    catch (OperationCanceledException) { break; }
                    catch (Exception ex)
                    {
                        // Walk the FULL exception chain — the real reason is usually in an inner
                        // IOException/SocketException, NOT the outer WebSocketException (whose
                        // WebSocketErrorCode is often just "Success" when the failure is below the WS
                        // layer). Find the deepest SocketException for the true socket error
                        // (e.g. ConnectionReset = forcibly closed by the remote host).
                        var chain = new StringBuilder();
                        System.Net.Sockets.SocketError? sockErr = null; int sockNative = 0;
                        string innermost = ex.GetType().Name, innermostMsg = ex.Message;
                        for (Exception e = ex; e != null; e = e.InnerException)
                        {
                            chain.Append(" | ").Append(e.GetType().Name).Append(": ").Append(e.Message);
                            innermost = e.GetType().Name; innermostMsg = e.Message;
                            if (e is System.Net.Sockets.SocketException se) { sockErr = se.SocketErrorCode; sockNative = se.NativeErrorCode; }
                        }
                        var wse = ex as System.Net.WebSockets.WebSocketException;
                        Logc($"ReadLoop: recv error{chain}"
                             + (sockErr != null ? $" | socket={sockErr} native={sockNative}" : "")
                             + (wse != null ? $" | wsCode={wse.WebSocketErrorCode}" : "")
                             + $" | state={_ws?.State} close={_ws?.CloseStatus}");
                        // Concise cause for the alert: prefer the real socket error, else the innermost
                        // exception type — never the misleading wsCode=Success.
                        _lastDropCause = (sockErr != null ? sockErr.ToString() : innermost) + ": " + innermostMsg;
                        break;
                    }

                    if (result.MessageType == WebSocketMessageType.Close)
                    {
                        Logc($"ReadLoop: server Close, status={result.CloseStatus} desc={result.CloseStatusDescription}");
                        _lastDropCause = "serverClose " + result.CloseStatus;   // graceful close code, if any
                        break;
                    }

                    sb.Append(Encoding.UTF8.GetString(buffer, 0, result.Count));
                    if (!result.EndOfMessage) continue;   // frame split across reads -> keep accumulating

                    string text = sb.ToString();
                    sb.Length = 0;
                    // Decouple: hand the frame to the consumer and immediately loop back to ReceiveAsync.
                    // TryWrite is non-blocking and (with DropOldest) always succeeds, so the read loop does
                    // nothing but drain the socket -> no backpressure -> no server i/o-timeout force-close.
                    _channel.Writer.TryWrite(text);
                }
            }
            finally { Log($"ReadLoop: exited, ws.State={_ws?.State}"); }
        }

        // Consumer side of the decouple: drains the channel and does ALL the heavy work (JSON parse,
        // [TICKSTAT] stats, TickReceived -> Session.SendToTarget). Runs on its own task for the whole
        // instance lifetime (across reconnects), so however long a FIX send takes, the WS read loop is
        // never blocked. WaitToReadAsync + TryRead (not ReadAllAsync) avoids IAsyncEnumerable on net48.
        private async Task ConsumerLoop()
        {
            try
            {
                while (await _channel.Reader.WaitToReadAsync(_cts.Token))
                    while (_channel.Reader.TryRead(out var msg))
                        await HandleMessageAsync(msg);
            }
            catch (OperationCanceledException) { }
            catch (Exception ex) { Log($"Consumer: fatal - {ex.GetType().Name}: {ex.Message}"); }
            finally { Log("Consumer: stopped"); }
        }

        private async Task HandleMessageAsync(string text)
        {
            try
            {
                // Massive sends either a single status object {...} or an array [{...},{...}] of events.
                var token = JToken.Parse(text);
                if (token is JArray arr)
                    foreach (var item in arr) await HandleObjAsync(item as JObject);
                else
                    await HandleObjAsync(token as JObject);
            }
            catch (Exception ex) { Log($"HandleMessage: parse error - {ex.GetType().Name}: {ex.Message}"); }
        }

        private async Task HandleObjAsync(JObject obj)
        {
            if (obj == null) return;
            var ev = (string)obj["ev"];                 // ev = event/channel: "status" (acks) or "XQ" (quote)

            if (ev == "status")
            {
                var status = (string)obj["status"];     // "connected" / "auth_success" / "success"
                Log($"status: {status} - {(string)obj["message"]}");
                if (status == "auth_success")
                {
                    // Subscribe in batches so a long symbol list (hundreds of pairs) doesn't
                    // exceed the server's per-message limit and silently drop tail subscriptions.
                    var all = _subs.Split(',');
                    const int batch = 50;
                    for (int i = 0; i < all.Length; i += batch)
                    {
                        int n = System.Math.Min(batch, all.Length - i);
                        var chunk = string.Join(",", all, i, n);
                        await SendAsync($"{{\"action\":\"subscribe\",\"params\":\"{chunk}\"}}");
                    }
                }
                return;
            }

            if (ev == _evName)                          // Quote event: crypto "XQ" / forex "C"
            {
                var pair = (string)obj[_fPair];         // instrument: crypto "pair" / forex "p"
                if (pair == null) return;
                double bid = (double?)obj[_fBid] ?? 0;  // crypto "bp" / forex "b"
                double ask = (double?)obj[_fAsk] ?? 0;  // crypto "ap" / forex "a"
                // unused XQ fields: bs = bid size, as = ask size, x = exchange id,
                //                   t = exchange timestamp, r = received timestamp
                if (bid <= 0 || ask <= 0) return;

                // [EXCH DIAG] surface multi-venue mixing: log the first time each exchange id appears.
                var exch = obj["x"]?.ToString();   // x = exchange id
                if (exch != null && _seenExchanges.Add(exch))
                    Console.WriteLine($"[EXCH] {pair} new source x={exch} bid={bid} ask={ask} spread={(ask - bid):0.##}");

                bool changed = !_latest.TryGetValue(pair, out var prevSnap)
                               || prevSnap.Bid != bid || prevSnap.Ask != ask;
                _latest[pair] = new TickSnapshot { Bid = bid, Ask = ask, ReceivedAt = DateTime.UtcNow };

                // [TICKSTAT] tally frames + price-changes per pair for the per-minute breakdown.
                { int rc; _rxCount.TryGetValue(pair, out rc); _rxCount[pair] = rc + 1; }
                _lastFrameUtc = DateTime.UtcNow;   // mark last-data time for the stall detector
                if (changed) { int cc; _chgCount.TryGetValue(pair, out cc); _chgCount[pair] = cc + 1; }

                // Pass-through (dedup removed for diagnosis): forward EVERY frame, even unchanged.
                // 'changed' is still tracked above for the moved/static [TICKSTAT] breakdown.
                TickReceived?.Invoke(pair, bid, ask);

                if (LogEveryTick) Log($"quote: {pair} bid={bid} ask={ask}");

                var now = DateTime.UtcNow;
                if (now - _lastHeartbeat >= HeartbeatInterval)
                {
                    LogTickStats();
                    _rxCount.Clear(); _chgCount.Clear();
                    _lastHeartbeat = now;
                }
            }
        }

        // [TICKSTAT] per-minute breakdown to MT5Gateway.Acceptor.log: of the subscribed pairs, how many sent frames,
        // how many moved (price changed), how many were static (frames but flat), and which were fully silent.
        private void LogTickStats()
        {
            var expected = _subs.Split(',');
            int rx = 0, moved = 0; long totalFrames = 0; var silent = new List<string>();
            var counts = new List<KeyValuePair<string, int>>();
            foreach (var e in expected)
            {
                int dot = e.IndexOf('.');
                var pr = dot >= 0 ? e.Substring(dot + 1) : e;   // "XQ.BTC-USD" -> "BTC-USD"
                if (pr.Length == 0 || pr == "*") continue;
                int rc; _rxCount.TryGetValue(pr, out rc);
                if (rc > 0)
                {
                    rx++;
                    totalFrames += rc;                              // sum across all pairs = total frames this minute
                    counts.Add(new KeyValuePair<string, int>(pr, rc));
                    int cc; _chgCount.TryGetValue(pr, out cc); if (cc > 0) moved++;
                }
                else silent.Add(pr);
            }
            _lastMinuteFrames = totalFrames;   // remember this minute's total so a disconnect can report it
            Logc($"[TICKSTAT] subscribed={expected.Length} frames={totalFrames}/60s received={rx} moved={moved} static={rx - moved} silent={silent.Count}");
            // Per-symbol frame counts (mirrors the initiator's [Feed]), highest first. One line/min — safe.
            counts.Sort((a, b) => b.Value.CompareTo(a.Value));
            if (counts.Count > 0)
            {
                var sb = new StringBuilder("[TICKSTAT] frames/60s:");
                foreach (var c in counts) sb.Append(' ').Append(c.Key).Append('=').Append(c.Value);
                Logc(sb.ToString());
            }
            if (silent.Count > 0) Logc("[TICKSTAT] silent(no frames): " + string.Join(",", silent));

            // [RES] resource snapshot (once/min) — to diagnose the memory climb.
            //   heapMB       = .NET managed object heap (what the GC owns)
            //   workingSetMB = TOTAL physical RAM the process holds (managed + native + buffers)
            //   gc0/1/2      = cumulative GC counts; the per-minute delta = how hard GC is working
            // If heapMB climbs steadily -> managed objects accumulating (a leak). If heapMB is flat
            // but workingSetMB climbs -> native/buffer growth. Compare the slope before/after any fix.
            var proc = System.Diagnostics.Process.GetCurrentProcess();
            Logc($"[RES] heapMB={GC.GetTotalMemory(false) / 1048576} workingSetMB={proc.WorkingSet64 / 1048576} " +
                 $"threads={proc.Threads.Count} handles={proc.HandleCount} " +
                 $"gc0={GC.CollectionCount(0)} gc1={GC.CollectionCount(1)} gc2={GC.CollectionCount(2)}");
        }

        private struct TickSnapshot
        {
            public double Bid;
            public double Ask;
            public DateTime ReceivedAt;
        }
    }
}
