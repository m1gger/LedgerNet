using System.Net;
using LedgerNet.Common;
using LedgerNet.DirectoryApp;
using Microsoft.Extensions.Configuration;

// environment settings come from appsettings.json (+ LEDGERNET_ env vars);
// command-line flags below take precedence over them.
var config = AppSettings.Load();
var host = config["Directory:Host"] ?? "0.0.0.0";
var port = int.TryParse(config["Directory:Port"], out var cfgPort) ? cfgPort : 6500;
string? logFile = null;

for (var i = 0; i < args.Length; i++)
{
    switch (args[i])
    {
        case "--help" or "-?": PrintHelp(); return 0;
        case "--host" or "-h": host = args[++i]; break;
        case "--port" or "-p": port = int.Parse(args[++i]); break;
        case "--log" or "-l": logFile = args[++i]; break;
        default:
            Console.Error.WriteLine($"unknown argument: {args[i]}");
            PrintHelp();
            return 2;
    }
}

using var log = new Log("directory", logFile);
var server = new DirectoryServer(new IPEndPoint(IPAddress.Parse(host), port), log);

using var cts = new CancellationTokenSource();
Console.CancelKeyPress += (_, e) => { e.Cancel = true; log.Info("shutting down..."); cts.Cancel(); };

try { await server.RunAsync(cts.Token); }
catch (OperationCanceledException) { }

log.Info("bye");
return 0;

static void PrintHelp()
{
    Console.WriteLine("LedgerNet.Directory [options]");
    Console.WriteLine("  --host, -h   interface to listen on (default 0.0.0.0)");
    Console.WriteLine("  --port, -p   tcp port (default 6500)");
    Console.WriteLine("  --log,  -l   mirror log to a file");
}
