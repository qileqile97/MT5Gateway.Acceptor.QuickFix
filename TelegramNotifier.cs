using System;
using System.Net;
using System.Net.Http;
using System.Threading.Tasks;

namespace MT5Gateway.Acceptor.QuickFix
{
    /// <summary>
    /// Best-effort Telegram alert. Reuses the SuperFin/QCG bot (same token + chat as
    /// superfx_trade_retrieval_1.4 and QCG_Rebate_Program). Dependency-free: hits the Bot HTTP API
    /// directly so it compiles unchanged on net48 (acceptor) — no Telegram.Bot NuGet needed.
    /// Fire-and-forget; a notification failure must NEVER affect the feed or crash the process.
    /// </summary>
    internal static class TelegramNotifier
    {
        private const string Token  = "YOUR_TELEGRAM_BOT_TOKEN";
        private const string ChatId = "YOUR_TELEGRAM_CHAT_ID";   // MT5 Gateway Alerts group
        private static readonly HttpClient _http = new HttpClient { Timeout = TimeSpan.FromSeconds(10) };
        private const int MaxAttempts = 3;   // total tries per alert before giving up

        // Optional sink for send results, wired by the host (e.g. MassiveFeed.Log) so each attempt's outcome —
        // "[TG] sent ok" / HTTP status / failure reason — lands in the acceptor log. Null = no logging (still safe).
        public static Action<string> Log;

        static TelegramNotifier()
        {
            // net48 defaults to TLS1.0/1.1; api.telegram.org requires TLS1.2.
            try { ServicePointManager.SecurityProtocol |= SecurityProtocolType.Tls12; } catch { }
        }

        // Fire-and-forget, but now RESILIENT: retries with backoff and logs every attempt's outcome, so a dropped
        // alert is visible in the log with its reason (e.g. a send that failed during a local network blip — which
        // is exactly when alerts fire). Still never throws: a notification failure must NEVER affect the feed.
        public static void Send(string title, string message)
        {
            _ = Task.Run(async () =>
            {
                try
                {
                    var text = Uri.EscapeDataString($"{title}\n{message}\n{DateTime.Now:yyyy-MM-dd HH:mm:ss}");
                    var url  = $"https://api.telegram.org/bot{Token}/sendMessage?chat_id={ChatId}&text={text}";
                    for (int attempt = 1; attempt <= MaxAttempts; attempt++)
                    {
                        try
                        {
                            var resp = await _http.GetAsync(url);
                            if (resp.IsSuccessStatusCode)
                            {
                                Log?.Invoke($"[TG] sent ok (attempt {attempt}/{MaxAttempts}): {title}");
                                return;
                            }
                            Log?.Invoke($"[TG] HTTP {(int)resp.StatusCode} (attempt {attempt}/{MaxAttempts}): {title}");
                        }
                        catch (Exception ex)
                        {
                            Log?.Invoke($"[TG] send failed (attempt {attempt}/{MaxAttempts}): {ex.GetType().Name}: {ex.Message} — {title}");
                        }
                        if (attempt < MaxAttempts)
                            try { await Task.Delay(TimeSpan.FromSeconds(2 * attempt)); } catch { }   // backoff: 2s, then 4s
                    }
                    Log?.Invoke($"[TG] GAVE UP after {MaxAttempts} attempts: {title}");
                }
                catch { /* last-resort swallow — alerting must never touch the gateway */ }
            });
        }
    }
}
