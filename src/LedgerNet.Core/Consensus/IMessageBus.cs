namespace LedgerNet.Consensus;

// Outbound channel for a consensus node. The node never blocks on it — it just
// hands a message to the bus addressed to a peer. Implemented by an in-memory
// simulated bus (tests) and a TCP bus (the branch servers).
public interface IMessageBus
{
    void Dispatch(int target, ConsensusMessage message);
}
