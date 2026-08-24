using System;
using System.IO;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using QuickFix;
// v1.14: FileStoreFactory lives in QuickFix.Store, ScreenLogFactory/CompositeLogFactory in QuickFix.Logger.
// (On v1.10 / net48 they were all in the root QuickFix namespace.)
using QuickFix.Logger;
using QuickFix.Store;

namespace MT5Gateway.Acceptor.QuickFix
{
    /// <summary>
    /// Entry point. Runs the QuickFIX/n acceptor + Massive feed under the .NET Generic Host, so the SAME
    /// exe works as a console app AND as a Windows Service:
    ///
    ///     sc create MT5Acceptor binPath= "...\MT5Gateway.Acceptor.QuickFix.exe" start= auto
    ///
    /// UseWindowsService() is what makes that possible — it teaches the host to answer the Service Control
    /// Manager. It also makes the host detect service mode automatically, so no --console flag is needed:
    /// run it from a terminal and it behaves as before; start it as a service and it runs headless.
    ///
    /// A service starts with CWD = C:\Windows\System32, so config/spec/store paths are resolved from
    /// AppContext.BaseDirectory, never from the working directory.
    /// </summary>
    internal static class Program
    {
        private static async Task<int> Main(string[] args)
        {
            try
            {
                // A Windows Service starts with the working directory set to C:\Windows\System32, and
                // quickfix.cfg contains RELATIVE paths of its own (DataDictionary=spec/FIX44.xml,
                // FileStorePath=store, FileLogPath=log) which QuickFIX resolves against the CWD.
                // Pointing the CWD at the exe folder fixes all of them at once, so the service needs no
                // working-directory configuration and behaves identically however it is launched.
                Directory.SetCurrentDirectory(AppContext.BaseDirectory);

                AppDomain.CurrentDomain.UnhandledException += (s, a) =>
                    LogFatal("UNHANDLED: " + a.ExceptionObject);

                var host = Host.CreateDefaultBuilder(args)
                    // THE line that makes `sc.exe create` work: it teaches the host to answer the Service
                    // Control Manager, and to detect service-vs-console mode itself (so no flag is needed).
                    // The service's actual name comes from `sc.exe create <name>`, not from here.
                    .UseWindowsService()
                    .ConfigureServices(services => services.AddHostedService<AcceptorWorker>())
                    .Build();

                await host.RunAsync();
                return 0;
            }
            catch (Exception ex)
            {
                LogFatal("FATAL: " + ex);
                return 1;
            }
        }

        /// <summary>Startup failures must land on disk — as a service there is no console to read.</summary>
        internal static void LogFatal(string text)
        {
            Console.Error.WriteLine(text);
            try
            {
                var dir = Path.Combine(AppContext.BaseDirectory, "Logs");
                Directory.CreateDirectory(dir);
                File.AppendAllText(Path.Combine(dir, "startup-error.log"),
                    $"[{DateTime.Now:yyyy-MM-dd HH:mm:ss}] {text}{Environment.NewLine}");
            }
            catch { }
        }
    }

    /// <summary>
    /// The acceptor's lifetime as a hosted service. StartAsync must return promptly (the SCM allows ~30s),
    /// so it only binds the FIX port and returns; everything after that is event-driven as before.
    /// </summary>
    internal sealed class AcceptorWorker : IHostedService
    {
        private MassiveFeed _cryptoFeed;     // crypto
        private MassiveFeed _forexFeed;    // forex, null unless ForexEnabled=true
        private ThreadedSocketAcceptor _acceptor;

        public Task StartAsync(CancellationToken cancellationToken)
        {
            // ----- 1. BUILD the feeds — but do NOT open any WebSocket yet -----
            // Order matters: the WS is opened LAST, only after the FIX listener has claimed its port.
            // Massive allows ONE connection PER ASSET CLASS, so crypto and forex each get their own socket
            // on the same key — but a SECOND ACCEPTOR opening the same class instantly EVICTS the live one
            // (serverClose PolicyViolation) and blanks Market Watch. Binding FIX first means a second
            // acceptor on this box dies on "port already in use" BEFORE touching any WebSocket.
            // NOTE: MarketDataAcceptor only stores the references; it does not need started feeds.
            // NOTE: this guards the SAME BOX only — a second acceptor elsewhere binds its own port.
            // Each class is independently switchable, so either can be isolated while testing.
            string apiKey = ConfigHelper.Get("MassiveApiKey");

            if (Enabled("CryptoEnabled"))               // crypto: ev "XQ", fields pair/bp/ap (the defaults)
            {
                _cryptoFeed = new MassiveFeed(apiKey,
                                              ConfigHelper.Get("MassiveCryptoWsUrl"),
                                              ConfigHelper.Get("MassiveCryptoSubscriptions"));
                Console.WriteLine("[Massive] CRYPTO feed enabled");
            }

            if (Enabled("ForexEnabled"))                // forex: ev "C", fields p/b/a
            {
                _forexFeed = new MassiveFeed(apiKey,
                                             ConfigHelper.Get("MassiveForexWsUrl"),
                                             ConfigHelper.Get("MassiveForexSubscriptions"),
                                             evName: "C", pairField: "p",
                                             bidField: "b", askField: "a");
                Console.WriteLine("[Massive] FOREX feed enabled");
            }

            if (_cryptoFeed == null && _forexFeed == null)
                Console.WriteLine("[Massive] WARNING: no feed enabled — the acceptor will serve no prices");

            // ----- 2. QuickFIX/n acceptor: bind FIRST — this is the single-instance guard -----
            // Per QuickFIX/n SimpleAcceptor sample (quickfixn/Examples/SimpleAcceptor/Program.cs).
            // Config path is resolved next to the EXE: as a service the working directory is System32.
            string cfgPath = Path.Combine(AppContext.BaseDirectory, "quickfix.cfg");
            var settings = new SessionSettings(cfgPath);
            IApplication app = new MarketDataAcceptor(_cryptoFeed, settings, _forexFeed);
            IMessageStoreFactory store = new FileStoreFactory(settings);
            ILogFactory log = new CompositeLogFactory(new ILogFactory[]
            {
                new FixEventFileLogFactory(),     // FIRST: FIX EVENTS ONLY (logon/logout/reject/"Multiple logons") -> small per-day file, console-independent. See FixEventFileLog.cs.
                new ScreenLogFactory(settings),   // keep live console
                //new FileLogFactory(settings),   // still OFF — full FileLog also logs the market-data MESSAGE flood (~1000 msg/s -> tens of GB/day).
            });
            _acceptor = new ThreadedSocketAcceptor(app, store, settings, log);

            _acceptor.Start();   // throws if :4500 is already bound -> we fail before opening the WS
            Console.WriteLine("[Acceptor] FIX listener bound (single-instance guard passed)");

            // ----- 3. The Massive WebSocket opens LAZILY, on the first FIX logon -----
            // LOGON-GATE (MarketDataAcceptor.OnLogon): the WS opens only once a real initiator logs on.
            // An acceptor that no initiator ever dials (e.g. a stray copy on another box) never opens a
            // WS, so it can't evict the live feed via Massive's 1-connection-per-asset-class rule.
            Console.WriteLine("[Massive] WS deferred — opens on first FIX logon");
            Console.WriteLine("[Acceptor] running (Ctrl+C or service stop to quit)");

            return Task.CompletedTask;
        }

        private static bool Enabled(string key) =>
            string.Equals(ConfigHelper.Get(key), "true", StringComparison.OrdinalIgnoreCase);

        public Task StopAsync(CancellationToken cancellationToken)
        {
            Console.WriteLine("[Acceptor] stopping…");
            try { _acceptor?.Stop(); } catch (Exception ex) { Console.Error.WriteLine("stop acceptor: " + ex.Message); }
            try { _cryptoFeed?.Dispose(); }  catch (Exception ex) { Console.Error.WriteLine("dispose feed: " + ex.Message); }
            try { _forexFeed?.Dispose(); } catch (Exception ex) { Console.Error.WriteLine("dispose forex: " + ex.Message); }
            return Task.CompletedTask;
        }
    }
}
