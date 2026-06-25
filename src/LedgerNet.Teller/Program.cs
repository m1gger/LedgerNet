using LedgerNet.Common;
using LedgerNet.Ledger;
using LedgerNet.Net;
using LedgerNet.Teller;
using LedgerNet.TwoPhase;
using Microsoft.Extensions.Configuration;

// LedgerNet teller / coordinator CLI.
//   setup   [--accounts N] [--start S] [--pool P]   open demo accounts + bonus pool
//   balance [BRANCH]                                  show balances
//   open    BRANCH ACCOUNT [BALANCE]
//   deposit BRANCH ACCOUNT AMOUNT
//   withdraw BRANCH ACCOUNT AMOUNT
//   transfer BRANCH:ACCOUNT BRANCH:ACCOUNT AMOUNT     atomic cross-branch (2PC)
//   auto    N [SECONDS]                               N competing autonomous agents
//
// Branches: repeatable --branch NAME=0@host:port,1@host:port,... or --directory host:port

var positionals = new List<string>();
var branchSpecs = new List<string>();
string? directory = null;
string? db = Environment.GetEnvironmentVariable("LEDGERNET_DB");
string clientId = $"teller-{Guid.NewGuid().ToString("N")[..6]}";
int accounts = 3, autoSeconds = 10;
long start = 1000, pool = 1000;

for (var i = 0; i < args.Length; i++)
{
    switch (args[i])
    {
        case "--help" or "-?": PrintHelp(); return 0;
        case "--branch": branchSpecs.Add(args[++i]); break;
        case "--directory": directory = args[++i]; break;
        case "--db": db = args[++i]; break;
        case "--client": clientId = args[++i]; break;
        case "--accounts": accounts = int.Parse(args[++i]); break;
        case "--start": start = long.Parse(args[++i]); break;
        case "--pool": pool = long.Parse(args[++i]); break;
        case "--seconds": autoSeconds = int.Parse(args[++i]); break;
        default: positionals.Add(args[i]); break;
    }
}

if (positionals.Count == 0) { PrintHelp(); return 0; }

// environment settings come from appsettings.json (+ LEDGERNET_ env vars);
// command-line flags above take precedence over them.
var config = AppSettings.Load();
db ??= config.GetConnectionString("Postgres");
if (directory is null && config["Directory:Host"] is { } cfgDirHost)
    directory = $"{cfgDirHost}:{config["Directory:Port"] ?? "6500"}";

using var cts = new CancellationTokenSource();
Console.CancelKeyPress += (_, e) => { e.Cancel = true; cts.Cancel(); };

var branches = await BuildBranchesAsync(branchSpecs, directory, cts.Token);
if (branches.Count == 0)
{
    Console.Error.WriteLine("error: no branches. Use --branch NAME=0@host:port,... or --directory host:port");
    return 2;
}

switch (positionals[0].ToLowerInvariant())
{
    case "setup": return await SetupAsync(branches, accounts, start, pool, cts.Token);
    case "balance": return await BalanceAsync(branches, positionals.Skip(1).FirstOrDefault(), cts.Token);
    case "open": return await OpenAsync(branches, positionals, cts.Token);
    case "deposit": return await MoveAsync(branches, positionals, deposit: true, cts.Token);
    case "withdraw": return await MoveAsync(branches, positionals, deposit: false, cts.Token);
    case "transfer": return await TransferAsync(branches, positionals, clientId, cts.Token);
    case "auto": return await AutoAsync(branches, positionals, autoSeconds, cts.Token);
    default:
        Console.Error.WriteLine($"unknown command: {positionals[0]}");
        PrintHelp();
        return 2;
}

// ----------------- commands -----------------

async Task<int> SetupAsync(Dictionary<string, BranchClient> br, int nAcc, long startBal, long poolBal, CancellationToken ct)
{
    foreach (var (name, client) in br)
    {
        Console.WriteLine($"branch {name}: opening pool + {nAcc} accounts");
        await client.OpenAsync($"{name}-POOL", poolBal, ct);
        for (var i = 0; i < nAcc; i++)
            await client.OpenAsync($"{name}-acc{i}", startBal, ct);
    }
    await BalanceAsync(br, null, ct);
    return 0;
}

async Task<int> BalanceAsync(Dictionary<string, BranchClient> br, string? only, CancellationToken ct)
{
    long grand = 0;
    foreach (var (name, client) in br)
    {
        if (only != null && !string.Equals(only, name, StringComparison.OrdinalIgnoreCase)) continue;
        Console.WriteLine($"== branch {name} ==");
        long sum = 0;
        foreach (var a in await client.BalancesAsync(ct))
        {
            Console.WriteLine($"  {a.AccountId}: balance {a.Balance} (held {a.Held}, available {a.Available})");
            sum += a.Balance;
        }
        Console.WriteLine($"  branch total: {sum}");
        grand += sum;
    }
    Console.WriteLine($"grand total across shown branches: {grand}");
    return 0;
}

async Task<int> OpenAsync(Dictionary<string, BranchClient> br, List<string> pos, CancellationToken ct)
{
    if (pos.Count < 3) { Console.Error.WriteLine("usage: open BRANCH ACCOUNT [BALANCE]"); return 2; }
    if (!br.TryGetValue(pos[1], out var c)) { Console.Error.WriteLine($"unknown branch {pos[1]}"); return 2; }
    var bal = pos.Count > 3 ? long.Parse(pos[3]) : 0;
    Console.WriteLine(await c.OpenAsync(pos[2], bal, ct) ? $"opened {pos[2]}={bal}" : "open failed");
    return 0;
}

async Task<int> MoveAsync(Dictionary<string, BranchClient> br, List<string> pos, bool deposit, CancellationToken ct)
{
    if (pos.Count < 4) { Console.Error.WriteLine($"usage: {pos[0]} BRANCH ACCOUNT AMOUNT"); return 2; }
    if (!br.TryGetValue(pos[1], out var c)) { Console.Error.WriteLine($"unknown branch {pos[1]}"); return 2; }
    var amt = long.Parse(pos[3]);
    var r = deposit ? await c.DepositAsync(pos[2], amt, ct) : await c.WithdrawAsync(pos[2], amt, ct);
    Console.WriteLine(r is { Ok: true } ? $"ok, balance now {r.Balance}" : $"failed: {r?.Reason ?? "no reply"}");
    return 0;
}

async Task<int> TransferAsync(Dictionary<string, BranchClient> br, List<string> pos, string who, CancellationToken ct)
{
    if (pos.Count < 4) { Console.Error.WriteLine("usage: transfer BRANCH:ACCOUNT BRANCH:ACCOUNT AMOUNT"); return 2; }
    if (!TryParseRef(pos[1], out var fromB, out var fromA) || !br.ContainsKey(fromB))
    { Console.Error.WriteLine($"bad source '{pos[1]}'"); return 2; }
    if (!TryParseRef(pos[2], out var toB, out var toA) || !br.ContainsKey(toB))
    { Console.Error.WriteLine($"bad destination '{pos[2]}'"); return 2; }
    var amount = long.Parse(pos[3]);

    var legs = new List<TransferCoordinator.Leg>
    {
        new(new RemoteBranch(br[fromB]), new List<LedgerEntry> { new(fromA, -amount) }),
        new(new RemoteBranch(br[toB]),   new List<LedgerEntry> { new(toA,  +amount) }),
    };
    using var journal = NewDecisionJournal();
    var coordinator = new TransferCoordinator(journal, Console.WriteLine);
    var txId = $"xfer-{Guid.NewGuid().ToString("N")[..8]}";
    var outcome = await coordinator.RunAsync(txId, legs, ct);
    Console.WriteLine($"transfer {txId}: {outcome}");
    return outcome == Outcome.Commit ? 0 : 1;
}

async Task<int> AutoAsync(Dictionary<string, BranchClient> br, List<string> pos, int seconds, CancellationToken ct)
{
    var n = pos.Count > 1 ? int.Parse(pos[1]) : 4;
    if (pos.Count > 2) seconds = int.Parse(pos[2]);
    Console.WriteLine($"launching {n} competing agents for {seconds}s...");

    using var deadline = CancellationTokenSource.CreateLinkedTokenSource(ct);
    deadline.CancelAfter(TimeSpan.FromSeconds(seconds));
    using var journal = NewDecisionJournal(); // shared, thread-safe; durable when --db is set
    var names = br.Keys.ToList();
    int claims = 0, claimFail = 0, xfer = 0, xferOk = 0;

    var tasks = new List<Task>();
    for (var a = 0; a < n; a++)
    {
        var who = $"bot-{a}";
        var rnd = new Random(a * 92821 + 11);
        tasks.Add(Task.Run(async () =>
        {
            while (!deadline.IsCancellationRequested)
            {
                try
                {
                    if (names.Count >= 2 && rnd.Next(3) == 0)
                    {
                        var b1 = names[rnd.Next(names.Count)];
                        string b2; do { b2 = names[rnd.Next(names.Count)]; } while (b2 == b1);
                        var legs = new List<TransferCoordinator.Leg>
                        {
                            new(new RemoteBranch(br[b1]), new List<LedgerEntry> { new($"{b1}-acc0", -10) }),
                            new(new RemoteBranch(br[b2]), new List<LedgerEntry> { new($"{b2}-acc0", +10) }),
                        };
                        var coord = new TransferCoordinator(journal);
                        Interlocked.Increment(ref xfer);
                        if (await coord.RunAsync($"x-{who}-{Guid.NewGuid().ToString("N")[..6]}", legs, deadline.Token) == Outcome.Commit)
                            Interlocked.Increment(ref xferOk);
                    }
                    else
                    {
                        var name = names[rnd.Next(names.Count)];
                        var r = await br[name].ClaimAsync($"{name}-POOL", $"{name}-acc{rnd.Next(3)}", 10, deadline.Token);
                        if (r is { Ok: true }) Interlocked.Increment(ref claims);
                        else Interlocked.Increment(ref claimFail);
                    }
                }
                catch (OperationCanceledException) { break; }
                catch { Interlocked.Increment(ref claimFail); }
            }
        }, deadline.Token));
    }

    try { await Task.WhenAll(tasks); } catch (OperationCanceledException) { }

    Console.WriteLine($"\nresults: {claims} bonus grants won, {claimFail} contended/failed, {xfer} transfers ({xferOk} committed)");
    Console.WriteLine("final balances (totals should be conserved):");
    await BalanceAsync(br, null, ct);
    return 0;
}

// ----------------- discovery -----------------

async Task<Dictionary<string, BranchClient>> BuildBranchesAsync(List<string> specs, string? dir, CancellationToken ct)
{
    var result = new Dictionary<string, BranchClient>(StringComparer.OrdinalIgnoreCase);

    foreach (var spec in specs)
    {
        var eq = spec.IndexOf('=');
        if (eq < 0) continue;
        var name = spec[..eq];
        var eps = new List<(string, int)>();
        foreach (var entry in spec[(eq + 1)..].Split(',', StringSplitOptions.RemoveEmptyEntries | StringSplitOptions.TrimEntries))
        {
            var at = entry.Split('@');
            var hp = at[^1].Split(':');
            eps.Add((hp[0], int.Parse(hp[1])));
        }
        result[name] = new BranchClient(name, eps);
    }

    if (dir != null)
    {
        var p = dir.Split(':');
        await Link.AskAsync(p[0], int.Parse(p[1]), new EnrollClient(clientId), TimeSpan.FromSeconds(3), ct);
        if (await Link.AskAsync(p[0], int.Parse(p[1]), new ListBranches(), TimeSpan.FromSeconds(3), ct) is BranchCatalog cat)
            foreach (var info in cat.Branches)
                result[info.BranchId] = new BranchClient(info.BranchId, info.Nodes.Select(n => (n.Host, n.Port)));
    }

    return result;
}

// A durable PostgreSQL decision journal when a connection string is configured,
// otherwise an in-memory one. The coordinator key is this teller's client id, so
// a restarted teller could recover its own in-flight transfers.
IDecisionJournal NewDecisionJournal() =>
    db is { } cs ? new PostgresDecisionJournal(cs, clientId) : new MemoryDecisionJournal();

static bool TryParseRef(string s, out string branch, out string account)
{
    branch = ""; account = "";
    var parts = s.Split(':');
    if (parts.Length != 2) return false;
    branch = parts[0]; account = parts[1];
    return true;
}

static void PrintHelp()
{
    Console.WriteLine("LedgerNet.Teller <command> [options]");
    Console.WriteLine("commands:");
    Console.WriteLine("  setup    [--accounts N] [--start S] [--pool P]");
    Console.WriteLine("  balance  [BRANCH]");
    Console.WriteLine("  open     BRANCH ACCOUNT [BALANCE]");
    Console.WriteLine("  deposit  BRANCH ACCOUNT AMOUNT");
    Console.WriteLine("  withdraw BRANCH ACCOUNT AMOUNT");
    Console.WriteLine("  transfer BRANCH:ACCOUNT BRANCH:ACCOUNT AMOUNT   (atomic, 2PC)");
    Console.WriteLine("  auto     N [SECONDS]                            competing agents");
    Console.WriteLine("options:");
    Console.WriteLine("  --branch NAME=0@host:port,1@host:port,2@host:port   (repeatable)");
    Console.WriteLine("  --directory host:port      --client NAME");
    Console.WriteLine("  --db CONNSTRING            PostgreSQL for the 2PC decision journal");
    Console.WriteLine("                             (default from appsettings.json / LEDGERNET_DB)");
    Console.WriteLine("  --accounts N  --start S  --pool P  --seconds S");
}
