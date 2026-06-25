namespace LedgerNet.Consensus;

// Drives a ConsensusNode against a replicated service:
//   * serializes all node interaction (one logical thread per replica);
//   * applies committed indexes to the service in strict contiguous order;
//   * lets callers await the concrete result of a command, matched by
//     OperationId, so a submitter learns its own outcome.
public sealed class ReplicaRuntime
{
    private readonly object _lock = new();
    private readonly ConsensusNode _node;
    private readonly IReplicatedService _service;
    private long _applied;
    private readonly Dictionary<string, TaskCompletionSource<object?>> _pending = new();

    public event Action<long, Command, object?>? Applied;

    public ReplicaRuntime(int id, IReadOnlyCollection<int> members, IMessageBus bus, IJournal wal, IReplicatedService service)
    {
        _service = service;
        _node = new ConsensusNode(id, members, bus, wal);
        _node.Learned += (_, _) => Drain();
        Drain(); // re-apply whatever recovery restored
    }

    public int ServerId => _node.ServerId;
    public bool IsLeader { get { lock (_lock) return _node.IsLeader; } }
    public long AppliedIndex { get { lock (_lock) return _applied; } }
    public Round LeaderRound { get { lock (_lock) return _node.LeaderRound; } }
    public DateTime LastHeardUtc { get { lock (_lock) return _node.LastHeardUtc; } }
    public IReplicatedService Service => _service;

    public void BeginElection()
    {
        lock (_lock) { _node.BeginElection(); Drain(); }
    }

    public void BeginElectionIfFollower()
    {
        lock (_lock)
        {
            if (!_node.IsLeader) { _node.BeginElection(); Drain(); }
        }
    }

    public void Heartbeat()
    {
        lock (_lock) _node.LeaderHeartbeat();
    }

    public void Deliver(ConsensusMessage message)
    {
        lock (_lock) { _node.Deliver(message); Drain(); }
    }

    public bool Submit(Command command)
    {
        lock (_lock) { var ok = _node.Submit(command); Drain(); return ok; }
    }

    public Task<object?> SubmitAndAwait(Command command, CancellationToken ct = default)
    {
        TaskCompletionSource<object?> tcs;
        lock (_lock)
        {
            tcs = new TaskCompletionSource<object?>(TaskCreationOptions.RunContinuationsAsynchronously);
            _pending[command.OperationId] = tcs;
            _node.Submit(command);
            Drain();
        }
        if (ct.CanBeCanceled)
            ct.Register(() =>
            {
                lock (_lock) _pending.Remove(command.OperationId);
                tcs.TrySetCanceled();
            });
        return tcs.Task;
    }

    private void Drain() // call under _lock
    {
        while (_node.TryGetChosen(_applied + 1, out var value))
        {
            var index = _applied + 1;
            var result = _service.Execute(index, value);
            _applied = index;

            if (_pending.TryGetValue(value.OperationId, out var tcs))
            {
                _pending.Remove(value.OperationId);
                tcs.TrySetResult(result);
            }
            Applied?.Invoke(index, value, result);
        }
    }
}
