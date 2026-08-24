using System;
using System.Collections.Generic;
using System.Linq;
using QuickFix;
using QuickFix.FIX44;
using QuickFix.Fields;
// See MarketDataAcceptor.cs for why this alias exists.
using FixMessage = QuickFix.Message;

namespace MT5Gateway.Acceptor.QuickFix
{
    /// <summary>
    /// Periodic MarketDataIncrementalRefresh push + on-demand snapshot (FIX44, QuickFIX/n typed messages).
    /// Pulls bid/ask from the MassiveFeed cache; if no tick is cached yet it skips (never pushes a fake price).
    /// </summary>
    internal class MarketDataFeed
    {
        private readonly SessionID _sessionId;
        // One feed per asset class (Massive allows one WS per asset class). _forexFeed is null when
        // ForexEnabled=false, in which case this behaves exactly as the crypto-only version.
        private readonly MassiveFeed _cryptoFeed;
        private readonly MassiveFeed _forexFeed;   // null when ForexEnabled=false
        private readonly object _gate = new object();
        // MDReqID -> subscribed symbols
        private readonly Dictionary<string, List<string>> _subs = new Dictionary<string, List<string>>();

        // PASS-THROUGH NAMING (2026-07-27): this feed publishes the vendor's own pair names
        // ("BTC-USD") untouched — no prefix, no reformatting. If a consumer's platform needs a
        // different spelling, that consumer converts it in its own adapter. Keeps the acceptor a
        // pure bridge with zero naming opinions, usable by any FIX client, not just one platform.

        // Per-minute throttle for FIX send errors: if a session drops mid-stream every tick can throw,
        // so aggregate to one line/min with a count + the latest reason instead of per-tick spam.
        private int _sendErrors;
        private string _lastSendErr;
        private DateTime _lastSendErrLog = DateTime.MinValue;

        public MarketDataFeed(SessionID sessionId, MassiveFeed cryptoFeed, MassiveFeed forexFeed = null)
        {
            _sessionId = sessionId;
            _cryptoFeed = cryptoFeed;
            _forexFeed = forexFeed;
        }

        // React to quotes from every feed, don't poll. Both feeds raise on their OWN consumer thread, so
        // two threads can reach OnFeedTick concurrently — Session.SendToTarget locks internally, and _subs
        // is already guarded by _gate.
        public void Start()
        {
            if (_cryptoFeed != null) _cryptoFeed.TickReceived += OnFeedTick;
            if (_forexFeed  != null) _forexFeed.TickReceived  += OnFeedTick;
        }

        public void Stop()
        {
            if (_cryptoFeed != null) _cryptoFeed.TickReceived -= OnFeedTick;
            if (_forexFeed  != null) _forexFeed.TickReceived  -= OnFeedTick;
        }

        // ---------- inbound handlers (return messages, MarketDataAcceptor sends them) ----------

        public IEnumerable<FixMessage> HandleRequest(MarketDataRequest req)
        {
            string reqId = req.MDReqID.getValue();
            char subType = req.SubscriptionRequestType.getValue();
            var replies = new List<FixMessage>();

            lock (_gate)
            {
                if (_subs.ContainsKey(reqId))
                {
                    // Existing subscription → unsubscribe if requested.
                    if (subType == SubscriptionRequestType.DISABLE_PREVIOUS_SNAPSHOT_PLUS_UPDATE_REQUEST)
                        _subs.Remove(reqId);
                    return replies;
                }

                // Collect symbols from NoRelatedSym group; send a snapshot for each.
                var noRelated = new MarketDataRequest.NoRelatedSymGroup();
                int n = req.NoRelatedSym.getValue();
                var symbols = new List<string>(n);
                // v1.10 GetGroup takes (int, Group); v1.14 switched to (uint, Group).
                for (int i = 1; i <= n; i++)
                {
                    req.GetGroup(i, noRelated);
                    string sym = noRelated.Symbol.getValue();
                    symbols.Add(sym);
                    var snap = BuildSnapshot(reqId, sym);
                    if (snap != null)
                    {
                        replies.Add(snap);
                    }
                    else
                    {
                        // No price for this symbol (unknown name, or no tick cached yet) -> tell the
                        // client with a 35=Y instead of silence. Reason 0 = UNKNOWN_SYMBOL; the Text
                        // tag carries the specific symbol since one request may hold many symbols.
                        var reject = new MarketDataRequestReject(new MDReqID(reqId));
                        reject.SetField(new MDReqRejReason(MDReqRejReason.UNKNOWN_SYMBOL));
                        reject.SetField(new Text($"no price available for {sym}"));
                        replies.Add(reject);
                    }
                }

                // Subscribe only if client wants snapshot+updates.
                if (subType == SubscriptionRequestType.SNAPSHOT_PLUS_UPDATES)
                    _subs[reqId] = symbols;
            }
            return replies;
        }

        // ---------- event-driven push ----------

        // Fired by MassiveFeed on each changed quote (WS read-loop thread).
        // Push only the symbol that changed, only to subscriptions that requested it.
        private void OnFeedTick(string massivePair, double bid, double ask)
        {
            try
            {
                if (!Session.LookupSession(_sessionId)?.IsLoggedOn ?? true) return;

                // Pass-through: the published symbol IS the vendor pair name ("BTC-USD").
                string symbol = massivePair;

                List<string> reqIds;
                lock (_gate)
                {
                    if (_subs.Count == 0) return;
                    reqIds = _subs.Where(kv => kv.Value.Contains(symbol))
                                  .Select(kv => kv.Key).ToList();
                }

                foreach (var reqId in reqIds)
                {
                    var msg = BuildIncremental(reqId, new List<string> { symbol });
                    if (msg != null) Session.SendToTarget(msg, _sessionId);
                }
            }
            catch (Exception ex)
            {
                _sendErrors++;
                _lastSendErr = ex.Message;
                if ((DateTime.UtcNow - _lastSendErrLog).TotalSeconds >= 60)
                {
                    Console.Error.WriteLine($"[MDFeed] OnFeedTick errors x{_sendErrors} (last: {_lastSendErr})");
                    _lastSendErrLog = DateTime.UtcNow;
                    _sendErrors = 0;
                }
            }
        }

        // ---------- builders ----------

        private MarketDataSnapshotFullRefresh BuildSnapshot(string reqId, string symbol)
        {
            if (!GetBidAsk(symbol, out var bid, out var ask)) return null;   // no tick yet → no snapshot

            var snap = new MarketDataSnapshotFullRefresh();
            snap.SetField(new MDReqID(reqId));
            snap.SetField(new Symbol(symbol));

            // Price-only entries (BridgeWorker-style). MDEntrySize was a hardcoded fake 5,000,000 —
            // we have no real liquidity data from Massive, and omitting the optional tag is honest;
            // fabricating a size would mislead any external consumer. Same for NumberOfOrders.
            var bidGrp = new MarketDataSnapshotFullRefresh.NoMDEntriesGroup();
            bidGrp.MDEntryType = new MDEntryType(MDEntryType.BID);
            bidGrp.MDEntryPx = new MDEntryPx(bid);
            snap.AddGroup(bidGrp);

            var askGrp = new MarketDataSnapshotFullRefresh.NoMDEntriesGroup();
            askGrp.MDEntryType = new MDEntryType(MDEntryType.OFFER);
            askGrp.MDEntryPx = new MDEntryPx(ask);
            snap.AddGroup(askGrp);

            return snap;
        }

        private MarketDataIncrementalRefresh BuildIncremental(string reqId, List<string> symbols)
        {
            var refresh = new MarketDataIncrementalRefresh();
            refresh.SetField(new MDReqID(reqId));

            bool any = false;
            foreach (var symbol in symbols)
            {
                if (!GetBidAsk(symbol, out var bid, out var ask)) continue;   // skip symbols with no tick yet
                any = true;

                // Price-only entries — see BuildSnapshot for why MDEntrySize/NumberOfOrders were dropped.
                var bidGrp = new MarketDataIncrementalRefresh.NoMDEntriesGroup();
                bidGrp.MDUpdateAction = new MDUpdateAction(MDUpdateAction.NEW);
                bidGrp.MDEntryType = new MDEntryType(MDEntryType.BID);
                bidGrp.Symbol = new Symbol(symbol);
                bidGrp.MDEntryPx = new MDEntryPx(bid);
                refresh.AddGroup(bidGrp);

                var askGrp = new MarketDataIncrementalRefresh.NoMDEntriesGroup();
                askGrp.MDUpdateAction = new MDUpdateAction(MDUpdateAction.NEW);
                askGrp.MDEntryType = new MDEntryType(MDEntryType.OFFER);
                askGrp.Symbol = new Symbol(symbol);
                askGrp.MDEntryPx = new MDEntryPx(ask);
                refresh.AddGroup(askGrp);
            }
            return any ? refresh : null;
        }

        private bool GetBidAsk(string symbol, out decimal bid, out decimal ask)
        {
            bid = 0; ask = 0;
            // Pass-through naming: the requested symbol IS the vendor pair ("BTC-USD" / "EUR/USD"), which
            // is exactly the Massive cache key — no translation of any kind. Ask each feed in turn; the
            // symbol namespaces don't overlap, so the first hit is the right one.
            double b, a;
            if ((_cryptoFeed  != null && _cryptoFeed .TryGetLatestPrice(symbol, out b, out a)) ||
                (_forexFeed != null && _forexFeed.TryGetLatestPrice(symbol, out b, out a)))
            {
                bid = (decimal)b;
                ask = (decimal)a;
                return true;
            }
            return false;   // no tick cached yet → caller skips so we never push a fake price
        }
    }
}
