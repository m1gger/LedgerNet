using LedgerNet.Ledger;
using LedgerNet.Net;

namespace LedgerNet.Teller;

// Talks to one branch cluster over TCP. It does not need to know the leader: it
// tries replicas in turn and follows the LeaderReply redirect embedded in
// replies, caching the leader. This is how a client transparently survives
// leader failover.
public sealed class BranchClient
{
    private readonly List<(string host, int port)> _endpoints;
    private (string host, int port)? _leader;

    public string BranchId { get; }

    public BranchClient(string branchId, IEnumerable<(string host, int port)> endpoints)
    {
        BranchId = branchId;
        _endpoints = endpoints.ToList();
    }

    public async Task<Envelope?> SendAsync(Envelope request, CancellationToken ct)
    {
        var candidates = new List<(string host, int port)>();
        if (_leader.HasValue) candidates.Add(_leader.Value);
        foreach (var e in _endpoints) if (!candidates.Contains(e)) candidates.Add(e);

        var maxAttempts = _endpoints.Count * 3 + 4;
        var idx = 0;
        for (var attempt = 0; attempt < maxAttempts; attempt++)
        {
            ct.ThrowIfCancellationRequested();
            var target = candidates[idx % candidates.Count];
            var reply = await Link.AskAsync(target.host, target.port, request, TimeSpan.FromSeconds(6), ct).ConfigureAwait(false);

            if (reply is null) { idx++; await Pause(150, ct); continue; }

            var redirect = Redirect(reply);
            if (redirect is null) return reply;

            if (redirect is { Known: true, Host: not null })
            {
                _leader = (redirect.Host, redirect.Port);
                if (!candidates.Contains(_leader.Value)) candidates.Insert(0, _leader.Value);
                idx = candidates.IndexOf(_leader.Value);
                continue;
            }
            idx++;
            await Pause(300, ct);
        }
        return null;
    }

    private static async Task Pause(int ms, CancellationToken ct)
    {
        try { await Task.Delay(ms, ct).ConfigureAwait(false); } catch (OperationCanceledException) { }
    }

    private static LeaderReply? Redirect(Envelope reply) => reply switch
    {
        MoneyReply m => m.Redirect,
        AckReply a => a.Redirect,
        VoteReply v => v.Redirect,
        SettleReply s => s.Redirect,
        _ => null,
    };

    // ---- convenience ----

    public async Task<bool> OpenAsync(string account, long balance, CancellationToken ct)
        => await SendAsync(new OpenReq(account, balance), ct) is AckReply { Ok: true };

    public async Task<MoneyReply?> DepositAsync(string account, long amount, CancellationToken ct)
        => await SendAsync(new DepositReq(account, amount), ct) as MoneyReply;

    public async Task<MoneyReply?> WithdrawAsync(string account, long amount, CancellationToken ct)
        => await SendAsync(new WithdrawReq(account, amount), ct) as MoneyReply;

    public async Task<MoneyReply?> ClaimAsync(string pool, string to, long amount, CancellationToken ct)
        => await SendAsync(new ClaimReq(pool, to, amount), ct) as MoneyReply;

    public async Task<List<AccountView>> BalancesAsync(CancellationToken ct)
        => await SendAsync(new BalanceReq(null), ct) is AccountsReply r ? r.Accounts : new List<AccountView>();
}
