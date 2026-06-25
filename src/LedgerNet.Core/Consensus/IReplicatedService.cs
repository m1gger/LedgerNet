namespace LedgerNet.Consensus;

// A deterministic replicated service. The log feeds committed commands in index
// order; Execute must be a pure function of (state, command) so every replica
// converges. The return value is routed back to whoever submitted the command
// (e.g. a transfer's YES/NO vote or a withdrawal outcome).
public interface IReplicatedService
{
    object? Execute(long index, Command command);
}
