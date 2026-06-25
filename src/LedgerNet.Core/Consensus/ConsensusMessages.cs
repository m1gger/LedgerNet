using System.Text.Json.Serialization;

namespace LedgerNet.Consensus;

// Messages exchanged between consensus nodes. This is Multi-Paxos: one Phase 1
// (Prepare/Promise) elects a leader for a round across all future indexes, then
// the leader streams Phase 2 (Accept/Accepted) per index. Learn announces a
// chosen value; Lease is the leader's liveness beacon.
[JsonPolymorphic(TypeDiscriminatorPropertyName = "m")]
[JsonDerivedType(typeof(Prepare), "prepare")]
[JsonDerivedType(typeof(Promise), "promise")]
[JsonDerivedType(typeof(Accept), "accept")]
[JsonDerivedType(typeof(Accepted), "accepted")]
[JsonDerivedType(typeof(Learn), "learn")]
[JsonDerivedType(typeof(Lease), "lease")]
public abstract record ConsensusMessage
{
    public int Sender { get; init; }
}

// Phase 1a: a candidate asks acceptors to promise on Round for all indexes >= From.
public sealed record Prepare : ConsensusMessage
{
    public Round Round { get; init; }
    public long From { get; init; }
}

// Phase 1b. Granted=false is a NACK carrying the higher round already promised.
// Votes reports every value the acceptor has accepted at index >= From so the
// new leader can re-propose in-flight values and preserve safety.
public sealed record Promise : ConsensusMessage
{
    public Round Round { get; init; }
    public long From { get; init; }
    public bool Granted { get; init; }
    public Round HighestSeen { get; init; }
    public List<PriorVote> Votes { get; init; } = new();
}

public sealed record Accept : ConsensusMessage
{
    public Round Round { get; init; }
    public long Index { get; init; }
    public Command Value { get; init; } = new Filler();
}

public sealed record Accepted : ConsensusMessage
{
    public Round Round { get; init; }
    public long Index { get; init; }
    public bool Granted { get; init; }
    public Round HighestSeen { get; init; }
}

public sealed record Learn : ConsensusMessage
{
    public long Index { get; init; }
    public Command Value { get; init; } = new Filler();
}

public sealed record Lease : ConsensusMessage
{
    public Round Round { get; init; }
}

public sealed record PriorVote
{
    public long Index { get; init; }
    public Round Round { get; init; }
    public Command Value { get; init; } = new Filler();
}
