using LedgerNet.Ledger;

namespace LedgerNet.TwoPhase;

// Two-Phase Commit coordinator for a distributed transfer (and any multi-branch
// atomic operation):
//   Phase 1 (voting): every branch validates + holds its entries and votes. All
//     YES => global COMMIT, otherwise ABORT.
//   Phase 2 (decision): the decision is journaled BEFORE it is sent, then
//     COMMIT/ROLLBACK is delivered to every branch and retried until acked.
//
// Because the decision is durable before phase 2, a coordinator that crashes
// mid-decision re-reads the journal on restart (RecoverAsync) and re-drives
// phase 2 — no branch is left holding funds forever and the outcome cannot flip.
public sealed class TransferCoordinator
{
    private readonly IDecisionJournal _journal;
    private readonly Action<string>? _trace;

    public TransferCoordinator(IDecisionJournal journal, Action<string>? trace = null)
    {
        _journal = journal;
        _trace = trace;
    }

    public sealed record Leg(IResourceManager Branch, IReadOnlyList<LedgerEntry> Entries);

    public async Task<Outcome> RunAsync(string txId, IReadOnlyList<Leg> legs, CancellationToken ct = default)
    {
        _journal.Append(new JournalEntry
        {
            Kind = JournalKind.Started, TxId = txId,
            Branches = legs.Select(l => l.Branch.BranchId).ToList(),
        });

        // ---- phase 1: collect votes ----
        var decision = Outcome.Commit;
        for (var i = 0; i < legs.Count; i++)
        {
            bool yes;
            try { yes = await legs[i].Branch.VoteAsync(txId, legs[i].Entries, ct).ConfigureAwait(false); }
            catch (Exception ex)
            {
                _trace?.Invoke($"tx {txId}: {legs[i].Branch.BranchId} vote failed: {ex.Message}");
                yes = false;
            }
            if (!yes) { decision = Outcome.Abort; _trace?.Invoke($"tx {txId}: {legs[i].Branch.BranchId} voted NO -> ABORT"); }
            else _trace?.Invoke($"tx {txId}: {legs[i].Branch.BranchId} voted YES");
        }

        // ---- decision point (durable before phase 2) ----
        _journal.Append(new JournalEntry
        {
            Kind = JournalKind.Decided, TxId = txId, Outcome = decision,
            Branches = legs.Select(l => l.Branch.BranchId).ToList(),
        });
        _trace?.Invoke($"tx {txId}: DECISION {decision}");

        await ApplyDecisionAsync(txId, decision, legs.Select(l => l.Branch).ToList(), ct).ConfigureAwait(false);

        _journal.Append(new JournalEntry { Kind = JournalKind.Settled, TxId = txId, Outcome = decision });
        return decision;
    }

    private async Task ApplyDecisionAsync(string txId, Outcome decision, IReadOnlyList<IResourceManager> branches, CancellationToken ct)
    {
        foreach (var b in branches)
            for (var attempt = 0; ; attempt++)
            {
                ct.ThrowIfCancellationRequested();
                try
                {
                    if (decision == Outcome.Commit) await b.CommitAsync(txId, ct).ConfigureAwait(false);
                    else await b.RollbackAsync(txId, ct).ConfigureAwait(false);
                    break;
                }
                catch (OperationCanceledException) { throw; }
                catch (Exception ex)
                {
                    _trace?.Invoke($"tx {txId}: phase-2 to {b.BranchId} attempt {attempt} failed: {ex.Message}");
                    await Task.Delay(100, ct).ConfigureAwait(false);
                }
            }
    }

    // Re-drive phase 2 for any transaction with a Decided record but no Settled.
    public async Task RecoverAsync(Func<string, IResourceManager?> resolve, CancellationToken ct = default)
    {
        var entries = _journal.ReadAll();
        var decided = new Dictionary<string, JournalEntry>();
        var settled = new HashSet<string>();
        foreach (var e in entries)
        {
            if (e.Kind == JournalKind.Decided) decided[e.TxId] = e;
            else if (e.Kind == JournalKind.Settled) settled.Add(e.TxId);
        }

        foreach (var (txId, rec) in decided)
        {
            if (settled.Contains(txId)) continue;
            var branches = new List<IResourceManager>();
            foreach (var id in rec.Branches)
            {
                var b = resolve(id);
                if (b != null) branches.Add(b);
            }
            _trace?.Invoke($"recovery: re-driving tx {txId} -> {rec.Outcome}");
            await ApplyDecisionAsync(txId, rec.Outcome, branches, ct).ConfigureAwait(false);
            _journal.Append(new JournalEntry { Kind = JournalKind.Settled, TxId = txId, Outcome = rec.Outcome });
        }
    }
}
