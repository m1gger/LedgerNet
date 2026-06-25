using LedgerNet.Ledger;
using LedgerNet.Net;
using LedgerNet.TwoPhase;

namespace LedgerNet.Teller;

// Presents a remote branch cluster as a 2PC participant to TransferCoordinator,
// translating votes/commits/rollbacks into wire requests (with leader-follow via
// BranchClient). Throwing on failure lets the coordinator's retry loop drive
// phase 2 to completion.
public sealed class RemoteBranch : IResourceManager
{
    private readonly BranchClient _client;

    public RemoteBranch(BranchClient client) => _client = client;

    public string BranchId => _client.BranchId;

    public async Task<bool> VoteAsync(string txId, IReadOnlyList<LedgerEntry> entries, CancellationToken ct)
    {
        if (await _client.SendAsync(new VoteReq(txId, entries.ToList()), ct).ConfigureAwait(false) is VoteReply v)
            return v.Yes;
        throw new IOException($"branch {BranchId}: no vote for {txId}");
    }

    public async Task CommitAsync(string txId, CancellationToken ct)
    {
        if (await _client.SendAsync(new CommitReq(txId), ct).ConfigureAwait(false) is SettleReply { Ok: true }) return;
        throw new IOException($"branch {BranchId}: commit not acked for {txId}");
    }

    public async Task RollbackAsync(string txId, CancellationToken ct)
    {
        if (await _client.SendAsync(new AbortReq(txId), ct).ConfigureAwait(false) is SettleReply { Ok: true }) return;
        throw new IOException($"branch {BranchId}: rollback not acked for {txId}");
    }
}
