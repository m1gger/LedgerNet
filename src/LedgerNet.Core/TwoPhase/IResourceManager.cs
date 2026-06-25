using LedgerNet.Ledger;

namespace LedgerNet.TwoPhase;

// One resource manager (participant) in a distributed transfer. In LedgerNet a
// participant is a whole branch cluster (a Paxos group), so its vote and holds
// are replicated and survive the crash of any minority of replicas — a vote is
// never forgotten.
public interface IResourceManager
{
    string BranchId { get; }

    // Phase 1: validate + hold the entries. Returns the vote (true = YES).
    Task<bool> VoteAsync(string txId, IReadOnlyList<LedgerEntry> entries, CancellationToken ct);

    // Phase 2.
    Task CommitAsync(string txId, CancellationToken ct);
    Task RollbackAsync(string txId, CancellationToken ct);
}
