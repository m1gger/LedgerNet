using Microsoft.Extensions.Configuration;

namespace LedgerNet.Common;

// One place every executable loads its environment settings from. Precedence
// (lowest to highest): appsettings.json next to the binary, then environment
// variables prefixed LEDGERNET_ (e.g. LEDGERNET_ConnectionStrings__Postgres).
// Command-line flags, applied by each Program, override everything here.
public static class AppSettings
{
    public static IConfigurationRoot Load() =>
        new ConfigurationBuilder()
            .SetBasePath(AppContext.BaseDirectory)
            .AddJsonFile("appsettings.json", optional: true, reloadOnChange: false)
            .AddEnvironmentVariables("LEDGERNET_")
            .Build();
}
