using System.Configuration;

namespace MT5Gateway.Acceptor.QuickFix
{
    /// <summary>
    /// Reads appSettings from the acceptor's own App.config, throwing if a key is missing
    /// (so a typo'd/absent setting fails loudly at startup instead of returning null).
    /// </summary>
    internal static class ConfigHelper
    {
        public static string Get(string key) =>
            ConfigurationManager.AppSettings[key]
            ?? throw new ConfigurationErrorsException("Missing appSetting: " + key);
    }
}
