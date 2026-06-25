using LedgerNet.Consensus;

namespace LedgerNet.Ledger;

// ---- Commands replicated through Paxos (the ledger's input) ----
// All amounts are integer minor units (e.g. cents) to avoid float drift.

public sealed record OpenAccount : Command
{
    public string AccountId { get; init; } = "";
    public long Balance { get; init; }
}

public sealed record Deposit : Command
{
    public string AccountId { get; init; } = "";
    public long Amount { get; init; }
}

public sealed record Withdraw : Command
{
    public string AccountId { get; init; } = "";
    public long Amount { get; init; }
}

// Atomic intra-branch grant from a shared, limited pool to one account.
// Many agents race for this — the pool can be claimed only while funds remain.
public sealed record ClaimBonus : Command
{
    public string PoolAccountId { get; init; } = "";
    public string ToAccountId { get; init; } = "";
    public long Amount { get; init; }
}

// One side of a distributed transfer. Delta < 0 debits, Delta > 0 credits.
public sealed record LedgerEntry(string AccountId, long Delta);

// 2PC step 1 at one branch: validate + place holds for all entries (all-or-nothing).
public sealed record PrepareLeg : Command
{
    public string TxId { get; init; } = "";
    public List<LedgerEntry> Entries { get; init; } = new();
}

// 2PC step 2: apply the held entries / release them.
public sealed record CommitLeg : Command
{
    public string TxId { get; init; } = "";
}

public sealed record AbortLeg : Command
{
    public string TxId { get; init; } = "";
}

// ---- Results returned by LedgerStateMachine.Execute ----

public sealed record AckResult(bool Ok, string? Reason);
public sealed record MoneyResult(bool Ok, long Balance, string? Reason);
public sealed record VoteResult(bool Yes, string? Reason);

// ---- Read-only views ----

public sealed record AccountView(string AccountId, long Balance, long Held, long Available);
