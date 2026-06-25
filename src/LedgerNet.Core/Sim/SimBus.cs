using LedgerNet.Consensus;

namespace LedgerNet.Sim;

// Deterministic in-memory message bus for one branch cluster. Messages deliver
// FIFO when Pump() runs. A node can be crashed (stops acting, keeps its journal
// for recovery) or isolated (kept running but cut off — a partition). This lets
// tests reproduce failure, partition and recovery with no sockets and no timing
// flakiness.
public sealed class SimBus
{
    private sealed class Link : IMessageBus
    {
        private readonly SimBus _bus;
        public Link(SimBus bus) => _bus = bus;
        public void Dispatch(int target, ConsensusMessage message) => _bus.Enqueue(target, message);
    }

    private readonly Dictionary<int, ReplicaRuntime> _nodes = new();
    private readonly HashSet<int> _crashed = new();
    private readonly HashSet<int> _isolated = new();
    private readonly Queue<(int target, ConsensusMessage msg)> _queue = new();

    public IReadOnlyDictionary<int, ReplicaRuntime> Nodes => _nodes;

    public IMessageBus Endpoint() => new Link(this);
    public void Register(int id, ReplicaRuntime node) => _nodes[id] = node;

    private void Enqueue(int target, ConsensusMessage msg) => _queue.Enqueue((target, msg));

    public bool Reachable(int id) => !_crashed.Contains(id) && !_isolated.Contains(id);

    public void Crash(int id) => _crashed.Add(id);
    public void Revive(int id) => _crashed.Remove(id);
    public void Isolate(int id) => _isolated.Add(id);
    public void Heal(int id) => _isolated.Remove(id);

    public void Pump(int maxSteps = 1_000_000)
    {
        var steps = 0;
        while (_queue.Count > 0 && steps++ < maxSteps)
        {
            var (target, msg) = _queue.Dequeue();
            if (!Reachable(target) || !Reachable(msg.Sender)) continue;
            if (_nodes.TryGetValue(target, out var node)) node.Deliver(msg);
        }
    }
}
