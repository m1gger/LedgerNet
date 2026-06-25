using LedgerNet.Consensus;

namespace LedgerNet.Ledger;

// The replicated account ledger of one branch. Every replica runs an identical
// copy; Paxos feeds commands in the same order everywhere, so all replicas hold
// identical balances. Execute is deterministic and exactly-once (deduped by
// OperationId), which keeps replicas consistent even when a command is
// re-proposed during leader recovery.
//
// Holds implement the local half of Two-Phase Commit: PrepareLeg reserves funds
// (Held), CommitLeg finalizes them, AbortLeg releases them. Cross-branch
// atomicity is the coordinator's job. Available balance = Balance - Held, so
// reserved money cannot be double-spent by a concurrent withdrawal.
public sealed class LedgerStateMachine : IReplicatedService
{
    private sealed class Acct
    {
        public long Balance;
        public long Held;
        public long Available => Balance - Held;
    }

    private enum TxState { Prepared, Committed, Aborted }

    private sealed class Tx
    {
        public TxState State;
        public List<LedgerEntry> Entries = new();
    }

    private readonly Dictionary<string, Acct> _accounts = new();
    private readonly Dictionary<string, Tx> _txs = new();
    private readonly Dictionary<string, object?> _applied = new(); // exactly-once

    public object? Execute(long index, Command command)
    {
        if (command is Filler) return null;
        if (_applied.TryGetValue(command.OperationId, out var cached)) return cached;

        object? result = command switch
        {
            OpenAccount c => DoOpen(c),
            Deposit c => DoDeposit(c),
            Withdraw c => DoWithdraw(c),
            ClaimBonus c => DoClaim(c),
            PrepareLeg c => DoPrepare(c),
            CommitLeg c => DoCommit(c),
            AbortLeg c => DoAbort(c),
            _ => null,
        };

        _applied[command.OperationId] = result;
        return result;
    }

    private AckResult DoOpen(OpenAccount c)
    {
        if (!_accounts.ContainsKey(c.AccountId))
            _accounts[c.AccountId] = new Acct { Balance = c.Balance };
        return new AckResult(true, null);
    }

    private MoneyResult DoDeposit(Deposit c)
    {
        if (c.Amount <= 0) return new MoneyResult(false, 0, "amount must be positive");
        if (!_accounts.TryGetValue(c.AccountId, out var a)) return new MoneyResult(false, 0, "no such account");
        a.Balance += c.Amount;
        return new MoneyResult(true, a.Balance, null);
    }

    private MoneyResult DoWithdraw(Withdraw c)
    {
        if (c.Amount <= 0) return new MoneyResult(false, 0, "amount must be positive");
        if (!_accounts.TryGetValue(c.AccountId, out var a)) return new MoneyResult(false, 0, "no such account");
        if (a.Available < c.Amount) return new MoneyResult(false, a.Balance, "insufficient funds");
        a.Balance -= c.Amount;
        return new MoneyResult(true, a.Balance, null);
    }

    private MoneyResult DoClaim(ClaimBonus c)
    {
        if (c.Amount <= 0) return new MoneyResult(false, 0, "amount must be positive");
        if (!_accounts.TryGetValue(c.PoolAccountId, out var pool)) return new MoneyResult(false, 0, "no pool");
        if (!_accounts.TryGetValue(c.ToAccountId, out var to)) return new MoneyResult(false, 0, "no target");
        if (pool.Available < c.Amount) return new MoneyResult(false, to.Balance, "pool depleted");
        pool.Balance -= c.Amount;
        to.Balance += c.Amount;
        return new MoneyResult(true, to.Balance, null);
    }

    private VoteResult DoPrepare(PrepareLeg c)
    {
        if (_txs.TryGetValue(c.TxId, out var existing))
            return new VoteResult(existing.State != TxState.Aborted,
                existing.State == TxState.Aborted ? "already aborted" : null);

        // validate every entry before mutating anything (all-or-nothing)
        foreach (var e in c.Entries)
        {
            if (!_accounts.TryGetValue(e.AccountId, out var a))
                return Vote(c.TxId, false, $"no account {e.AccountId}");
            if (e.Delta < 0 && a.Available < -e.Delta)
                return Vote(c.TxId, false, $"insufficient funds in {e.AccountId}");
        }

        // place holds for debits
        foreach (var e in c.Entries)
            if (e.Delta < 0) _accounts[e.AccountId].Held += -e.Delta;

        _txs[c.TxId] = new Tx { State = TxState.Prepared, Entries = c.Entries.ToList() };
        return new VoteResult(true, null);
    }

    private VoteResult Vote(string txId, bool yes, string? reason)
    {
        _txs[txId] = new Tx { State = yes ? TxState.Prepared : TxState.Aborted };
        return new VoteResult(yes, reason);
    }

    private AckResult DoCommit(CommitLeg c)
    {
        if (!_txs.TryGetValue(c.TxId, out var tx))
        {
            _txs[c.TxId] = new Tx { State = TxState.Committed };
            return new AckResult(true, null);
        }
        if (tx.State == TxState.Committed) return new AckResult(true, null);
        if (tx.State == TxState.Aborted) return new AckResult(false, "already aborted");

        foreach (var e in tx.Entries)
        {
            var a = _accounts[e.AccountId];
            if (e.Delta < 0) { a.Balance += e.Delta; a.Held -= -e.Delta; } // finalize debit
            else a.Balance += e.Delta;                                     // credit
        }
        tx.State = TxState.Committed;
        return new AckResult(true, null);
    }

    private AckResult DoAbort(AbortLeg c)
    {
        if (!_txs.TryGetValue(c.TxId, out var tx))
        {
            _txs[c.TxId] = new Tx { State = TxState.Aborted };
            return new AckResult(true, null);
        }
        if (tx.State == TxState.Aborted) return new AckResult(true, null);
        if (tx.State == TxState.Committed) return new AckResult(false, "already committed");

        foreach (var e in tx.Entries)
            if (e.Delta < 0) _accounts[e.AccountId].Held -= -e.Delta;
        tx.State = TxState.Aborted;
        return new AckResult(true, null);
    }

    // ---- read-only views ----

    public AccountView? Account(string id)
        => _accounts.TryGetValue(id, out var a) ? new AccountView(id, a.Balance, a.Held, a.Available) : null;

    public IReadOnlyList<AccountView> Snapshot()
    {
        var list = new List<AccountView>();
        foreach (var (id, a) in _accounts) list.Add(new AccountView(id, a.Balance, a.Held, a.Available));
        list.Sort((x, y) => string.CompareOrdinal(x.AccountId, y.AccountId));
        return list;
    }

    public long TotalBalance()
    {
        long sum = 0;
        foreach (var a in _accounts.Values) sum += a.Balance;
        return sum;
    }
}
