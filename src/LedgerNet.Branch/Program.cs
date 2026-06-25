using LedgerNet.BranchApp;
using LedgerNet.Common;
using Microsoft.Extensions.Configuration;

string branch = "BR";
int id = 0;
string? peersArg = null;
string? journal = null;
string? directory = null;
string? logFile = null;
string? db = null;

for (var i = 0; i < args.Length; i++)
{
    switch (args[i])
    {
        case "--help" or "-?": PrintHelp(); return 0;
        case "--branch" or "-b": branch = args[++i]; break;
        case "--id": id = int.Parse(args[++i]); break;
        case "--peers": peersArg = args[++i]; break;
        case "--journal" or "-j": journal = args[++i]; break;
        case "--directory": directory = args[++i]; break;
        case "--db": db = args[++i]; break;
        case "--log" or "-l": logFile = args[++i]; break;
        default:
            Console.Error.WriteLine($"unknown argument: {args[i]}");
            PrintHelp();
            return 2;
    }
}

if (peersArg is null)
{
    Console.Error.WriteLine("error: --peers \"0@host:port,1@host:port,...\" is required");
    return 2;
}

var endpoints = ParsePeers(peersArg);
if (!endpoints.ContainsKey(id))
{
    Console.Error.WriteLine($"error: --id {id} is not present in --peers");
    return 2;
}

journal ??= $"data/{branch}-node{id}.wal";

// environment settings come from appsettings.json (+ LEDGERNET_ env vars);
// command-line flags above take precedence over them.
var config = AppSettings.Load();
db ??= Environment.GetEnvironmentVariable("LEDGERNET_DB");
db ??= config.GetConnectionString("Postgres");
if (directory is null && config["Directory:Host"] is { } cfgDirHost)
    directory = $"{cfgDirHost}:{config["Directory:Port"] ?? "6500"}";

string? dirHost = null;
int dirPort = 0;
if (directory is not null)
{
    var p = directory.Split(':');
    dirHost = p[0];
    dirPort = int.Parse(p[1]);
}

using var log = new Log($"{branch}/{id}", logFile);
using var cts = new CancellationTokenSource();
Console.CancelKeyPress += (_, e) => { e.Cancel = true; log.Info("shutting down..."); cts.Cancel(); };

var host = new BranchHost(
    new BranchHost.Options(branch, id, endpoints, journal, dirHost, dirPort, db),
    log, cts.Token);

try { await host.RunAsync(cts.Token); }
catch (OperationCanceledException) { }

log.Info("bye");
return 0;

static Dictionary<int, (string host, int port)> ParsePeers(string spec)
{
    var map = new Dictionary<int, (string, int)>();
    foreach (var entry in spec.Split(',', StringSplitOptions.RemoveEmptyEntries | StringSplitOptions.TrimEntries))
    {
        var at = entry.Split('@');
        var hp = at[1].Split(':');
        map[int.Parse(at[0])] = (hp[0], int.Parse(hp[1]));
    }
    return map;
}

static void PrintHelp()
{
    Console.WriteLine("LedgerNet.Branch [options]");
    Console.WriteLine("  --branch, -b    branch cluster id (default BR)");
    Console.WriteLine("  --id            this node's id (must appear in --peers)");
    Console.WriteLine("  --peers         all nodes: \"0@host:port,1@host:port,2@host:port\"");
    Console.WriteLine("  --journal, -j   write-ahead log path (default data/<branch>-node<id>.wal)");
    Console.WriteLine("  --db            PostgreSQL connection string; stores the WAL in the DB");
    Console.WriteLine("                  instead of a file (or set env LEDGERNET_DB)");
    Console.WriteLine("  --directory     directory host:port (optional)");
    Console.WriteLine("  --log, -l       mirror log to a file");
}
