using System;
using System.Collections.Concurrent;   // per-session MarketDataFeed map (two initiators, one acceptor)
using QuickFix;
using QuickFix.FIX44;
using QuickFix.Fields;
// FIX44.Message (the dialect's app-level base) collides with QuickFix.Message (the engine type).
// Alias the engine type so IApplication signatures and our outbound-list return types stay unambiguous.
using FixMessage = QuickFix.Message;

namespace MT5Gateway.Acceptor.QuickFix
{
    /// <summary>
    /// QuickFIX/n IApplication for the acceptor side. Inherits MessageCracker so typed FIX44
    /// messages route via OnMessage(T, SessionID). Serves market data to the initiator.
    /// Reference pattern: quickfixn/Examples/SimpleAcceptor/SimpleAcceptorApp.cs
    /// </summary>
    internal class MarketDataAcceptor : MessageCracker, IApplication
    {
        private readonly MassiveFeed _cryptoFeed;    // crypto
        // Forex is a SEPARATE asset class, so Massive allows it its own WS alongside crypto.
        // null when ForexEnabled=false, in which case everything behaves as the crypto-only build.
        private readonly MassiveFeed _forexFeed;

        // OUR SenderCompID for the market-data sessions — must match quickfix.cfg. Only sessions with
        // this CompID open the WebSocket and get a feed (a future order-entry session would not).
        private const string FeedSenderCompID = "Server";
        // ONE MarketDataFeed PER FIX SESSION (2026-07-20). This was a single field, which broke as soon as a
        // SECOND initiator logged on: the new feed OVERWROTE the field while the old one stayed subscribed to
        // MassiveFeed.TickReceived (MarketDataFeed.Start/Stop are just += / -= on that event, so an unreferenced
        // feed keeps pushing forever). Symptoms with two initiators: both received ticks at first — then the FIRST
        // logout called Stop() on whichever feed happened to be current, silencing the OTHER initiator, and every
        // reconnect leaked another orphaned subscriber. Keyed by SessionID so each initiator's feed is started,
        // looked up and stopped independently.
        private readonly ConcurrentDictionary<SessionID, MarketDataFeed> _mdFeeds = new();

        // FIX-client (initiator) connectivity alert. The acceptor is the ONLY component that survives an initiator
        // restart, so it must be the one that pages when the initiator goes down (the initiator's own feed-silent
        // watchdog is dead while it restarts, so it can't page about itself). Mirrors the initiator watching the
        // acceptor. Grace period: a normal restart reconnects in a few seconds → NO alert; only a sustained outage pages.
        private const int FixClientGraceSeconds = 20;
        private static readonly object _fixAlertLock = new object();
        private static bool _fixClientDown;
        // The FIX session that triggered the current down-cycle, so the escalation (fired later on a timer)
        // and the recovery say WHICH initiator (e.g. Server->Client vs ->Client2).
        private static string _fixDownSession = "?";
        // Incident pairing: each FIX-client down gets an id echoed on its reconnect (FIX-1 down -> FIX-1 up).
        private static int _fixIncidentSeq = 0;
        private static string _fixIncident = "";
        private static bool _fixClientAlerted;
        private static System.Threading.Timer _fixGraceTimer;

        // quickfix.cfg, so credentials rotate with a config edit instead of a rebuild.
        private readonly SessionSettings _settings;

        public MarketDataAcceptor(MassiveFeed cryptoFeed, SessionSettings settings, MassiveFeed forexFeed = null)
        {
            _cryptoFeed = cryptoFeed;
            _forexFeed = forexFeed;
            _settings = settings;
        }

        /// <summary>Expected Username(553)/Password(554) for a session, read from its [SESSION] block
        /// in quickfix.cfg (falls back to [DEFAULT]). Empty = that credential is not required.</summary>
        private (string user, string pass) ExpectedCredentials(SessionID sessionId)
        {
            try
            {
                var d = _settings.Get(sessionId);
                string u = d.Has("Username") ? d.GetString("Username") : "";
                string p = d.Has("Password") ? d.GetString("Password") : "";
                return (u, p);
            }
            catch { return ("", ""); }   // no settings for this session -> no credential check
        }

        // ---- IApplication ----

        public void OnCreate(SessionID sessionId)
        {
            Console.WriteLine($"[OnCreate] {sessionId}");
        }

        public void OnLogon(SessionID sessionId)
        {
            Console.WriteLine($"[OnLogon]  {sessionId}");
            // One MD feed per session keeps the timer-driven push self-contained.
            if (sessionId.SenderCompID == FeedSenderCompID)
            {
                AlertFixClientUp(sessionId);   // initiator (FIX client) connected — announce recovery if we had alerted a drop
                // LOGON-GATE: a real FIX initiator (35=A) just logged on -> open the Massive WebSocket now.
                // Idempotent in MassiveFeed.Start(): only the first logon opens it; reconnects are no-ops.
                // A stray acceptor that no initiator ever dials never reaches here -> never opens a WS ->
                // can't evict the live feed (Massive allows 1 WebSocket per API key). See PROJECT_STATUS #6.
                _cryptoFeed?.Start();  // each asset class has its own WS; either can be disabled in config
                _forexFeed?.Start();

                // Replace any feed already registered for THIS session (a reconnect on the same SessionID),
                // stopping the old one first so it unsubscribes instead of lingering as an orphan.
                if (_mdFeeds.TryRemove(sessionId, out var stale))
                {
                    stale.Stop();
                    Console.WriteLine($"[OnLogon]  replaced existing MD feed for {sessionId}");
                }
                var mdFeed = new MarketDataFeed(sessionId, _cryptoFeed, _forexFeed);
                mdFeed.Start();
                _mdFeeds[sessionId] = mdFeed;
                Console.WriteLine($"[OnLogon]  MD feed started for {sessionId} | active sessions={_mdFeeds.Count}");
            }
        }

        public void OnLogout(SessionID sessionId)
        {
            Console.WriteLine($"[OnLogout] {sessionId}");
            if (sessionId.SenderCompID == FeedSenderCompID)
                AlertFixClientDown(sessionId);   // initiator's FIX session dropped (restart / shutdown / crash) — arm the grace timer
            // Stop ONLY this session's feed. Previously this stopped whichever feed was "current", so with two
            // initiators one logging out silenced the other.
            if (_mdFeeds.TryRemove(sessionId, out var gone))
            {
                gone.Stop();
                Console.WriteLine($"[OnLogout] MD feed stopped for {sessionId} | active sessions={_mdFeeds.Count}");
            }
        }

        public void ToAdmin(FixMessage message, SessionID sessionId) { }

        public void FromAdmin(FixMessage message, SessionID sessionId)
        {
            // Reject any Logon that doesn't carry the Username(553)/Password(554) configured for this
            // session in quickfix.cfg. If neither is configured the check is skipped, so a session can
            // be left open deliberately.
            if (message.Header.GetString(Tags.MsgType) == MsgType.LOGON)
            {
                var (wantUser, wantPass) = ExpectedCredentials(sessionId);
                if (wantUser.Length == 0 && wantPass.Length == 0)
                {
                    Console.WriteLine($"[LOGON] no credentials configured for {sessionId} — check skipped");
                    return;
                }

                string user = message.IsSetField(Tags.Username) ? message.GetString(Tags.Username) : "";
                string pass = message.IsSetField(Tags.Password) ? message.GetString(Tags.Password) : "";
                if (user != wantUser || pass != wantPass)
                {
                    Console.WriteLine($"[LOGON] REJECTED {sessionId} — bad credentials (user='{user}')");
                    throw new RejectLogon("invalid username/password");
                }
                Console.WriteLine($"[LOGON] credentials OK for {sessionId}");
            }
        }
        public void ToApp(FixMessage message, SessionID sessionId) { }

        public void FromApp(FixMessage message, SessionID sessionId)
        {
            try
            {
                Crack(message, sessionId);
            }
            catch (UnsupportedMessageType)
            {
                Console.WriteLine($"[FromApp] unsupported {message.Header.GetString(Tags.MsgType)}");
            }
        }

        // ---- Typed handlers (MessageCracker dispatches via OnMessage overloads) ----

        public void OnMessage(MarketDataRequest request, SessionID sessionId)
        {
            // Look the feed up BY SESSION: a subscription request from initiator A must be handled by A's own
            // feed, not by whichever one happened to be assigned last.
            if (!_mdFeeds.TryGetValue(sessionId, out var mdFeed))
            {
                Console.WriteLine($"[MarketDataRequest] no MD feed for {sessionId} — ignoring");
                return;
            }
            foreach (var reply in mdFeed.HandleRequest(request))
                Session.SendToTarget(reply, sessionId);
        }

        // ---- FIX-client (initiator) down/up alerts ----

        // First logout of a cycle: log + arm the grace timer. Repeat logouts ignored until reconnect. Telegram
        // is sent only if EscalateFixClientDown fires (i.e. the initiator is still gone after the grace period).
        private void AlertFixClientDown(SessionID sessionId)
        {
            _fixDownSession = $"{sessionId.SenderCompID}->{sessionId.TargetCompID}";
            _fixIncident = $"FIX-{System.Threading.Interlocked.Increment(ref _fixIncidentSeq)}";
            lock (_fixAlertLock)
            {
                if (_fixClientDown) return;
                _fixClientDown = true;
                _fixClientAlerted = false;
                _fixGraceTimer?.Dispose();
                _fixGraceTimer = new System.Threading.Timer(_ => EscalateFixClientDown(),
                    null, FixClientGraceSeconds * 1000, System.Threading.Timeout.Infinite);
            }
            Console.WriteLine($"[FIXCLIENT] initiator disconnected — holding {FixClientGraceSeconds}s before alerting (quick reconnect = no alert)");
        }

        // Grace timer elapsed. If the initiator is STILL gone, page; if it reconnected meanwhile, stay silent.
        private void EscalateFixClientDown()
        {
            lock (_fixAlertLock)
            {
                if (!_fixClientDown) return;   // reconnected inside the grace window — nothing to send
                _fixClientAlerted = true;
            }
            Console.WriteLine($"[FIXCLIENT] still down after {FixClientGraceSeconds}s — alerting");
            TelegramNotifier.Send($"⚠️ MT5 Acceptor: FIX CLIENT DOWN [{_fixIncident}] — {_fixDownSession}",
                $"initiator [{_fixDownSession}] not connected for >{FixClientGraceSeconds}s (down / restarting?)\nfeed is stopped for this session until it returns");
        }

        // Logon: cancel any pending grace timer. Send ✅ only if we actually alerted the ⚠️ — a restart that
        // reconnected inside the grace window never alerted, so it stays silent (also silent on first startup).
        private void AlertFixClientUp(SessionID sessionId)
        {
            var who = $"{sessionId.SenderCompID}->{sessionId.TargetCompID}";
            bool wasAlerted;
            lock (_fixAlertLock)
            {
                if (!_fixClientDown) return;
                _fixClientDown = false;
                wasAlerted = _fixClientAlerted;
                _fixClientAlerted = false;
                _fixGraceTimer?.Dispose();
                _fixGraceTimer = null;
            }
            if (wasAlerted)
            {
                Console.WriteLine("[FIXCLIENT] initiator reconnected — alerting recovery");
                TelegramNotifier.Send($"✅ MT5 Acceptor: FIX CLIENT reconnected [{_fixIncident}] — {who}", $"resolves [{_fixIncident}] — initiator [{who}] reconnected, feed resumed");
            }
            else
            {
                Console.WriteLine($"[FIXCLIENT] initiator reconnected within {FixClientGraceSeconds}s grace — no alert sent");
            }
        }
    }
}
