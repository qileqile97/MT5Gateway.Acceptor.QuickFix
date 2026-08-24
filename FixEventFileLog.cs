using System;
using System.IO;
using QuickFix;
// v1.14 moved ILog / ILogFactory out of the root QuickFix namespace into QuickFix.Logger.
using QuickFix.Logger;

namespace MT5Gateway.Acceptor.QuickFix
{
    // Captures ONLY FIX session EVENTS (logon / logout / reject / "Multiple logons/connections not allowed")
    // to a small per-day file, written console-independently via File.AppendAllText — so if the console
    // freezes (QuickEdit is intentionally left ON) the FIX-layer evidence still lands on disk. Deliberately
    // IGNORES OnIncoming/OnOutgoing: those are the market-data message flood (~1000 msg/s) that made full
    // QuickFIX FileLog too disk-heavy (tens of GB/day). Wired FIRST in the CompositeLogFactory so the file
    // write precedes the (potentially blocking) console write. See PROJECT_STATUS.md OPEN #6 / 2026-07-08.
    internal sealed class FixEventFileLogFactory : ILogFactory
    {
        public ILog Create(SessionID sessionID) => new FixEventFileLog(sessionID);

        // v1.14 added this to ILogFactory: engine-level events that belong to no session
        // (e.g. the acceptor's own bind/listen messages). Same per-day file, tagged "engine".
        public ILog CreateNonSessionLog() => new FixEventFileLog(null);
    }

    internal sealed class FixEventFileLog : ILog
    {
        private static readonly object _lock = new object();
        private static readonly string _dir = Path.Combine(AppContext.BaseDirectory, "Logs");
        private readonly string _sid;

        public FixEventFileLog(SessionID sid) { _sid = sid?.ToString() ?? "engine"; }

        private static string CurrentPath() =>
            Path.Combine(_dir, $"MT5Gateway.Acceptor.FIX.{DateTime.Now:yyyy-MM-dd}.log");

        public void OnEvent(string s)
        {
            lock (_lock)
            {
                try
                {
                    Directory.CreateDirectory(_dir);
                    File.AppendAllText(CurrentPath(), $"[{DateTime.Now:yyyy-MM-dd HH:mm:ss.fff}] [{_sid}] {s}{Environment.NewLine}");
                }
                catch { /* logging must never throw into the FIX engine */ }
            }
        }

        public void OnIncoming(string msg) { }   // ignore the market-data message flood (would be tens of GB/day)
        public void OnOutgoing(string msg) { }   // ignore the market-data message flood
        public void Clear() { }
        public void Dispose() { }
    }
}
