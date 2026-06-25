using System.Text.Json.Serialization;

namespace LedgerNet.Consensus;

// The value that the replicated log agrees on. The consensus layer treats it as
// opaque; it only relies on OperationId to make state-machine application
// exactly-once (a value can be re-proposed at a different index when leadership
// changes, and must not be applied twice).
//
// Concrete commands live in the ledger domain. Filler is owned by consensus: a
// freshly elected leader proposes Filler into log holes it must close.
[JsonPolymorphic(TypeDiscriminatorPropertyName = "op")]
[JsonDerivedType(typeof(Filler), "filler")]
[JsonDerivedType(typeof(Ledger.OpenAccount), "open")]
[JsonDerivedType(typeof(Ledger.Deposit), "deposit")]
[JsonDerivedType(typeof(Ledger.Withdraw), "withdraw")]
[JsonDerivedType(typeof(Ledger.ClaimBonus), "claim_bonus")]
[JsonDerivedType(typeof(Ledger.PrepareLeg), "prepare_leg")]
[JsonDerivedType(typeof(Ledger.CommitLeg), "commit_leg")]
[JsonDerivedType(typeof(Ledger.AbortLeg), "abort_leg")]
public abstract record Command
{
    public string OperationId { get; init; } = Guid.NewGuid().ToString("N");
}

// A no-op used to fill log gaps during leader takeover.
public sealed record Filler : Command;
