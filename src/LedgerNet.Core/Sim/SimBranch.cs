using LedgerNet.Consensus;
using LedgerNet.Ledger;
using LedgerNet.TwoPhase;

namespace LedgerNet.Sim;

// A branch cluster running entirely in-memory over a SimBus: N replicas, each
// with its own journal and LedgerStateMachine, kept consistent by Paxos. Used
// by tests and the offline demo. It also implements IResourceManager so a
// TransferCoordinator can run real 2PC across several SimBranches.
public sealed class SimBranch : IResourceManager
{
    private readonly SimBus _bus = new();
    private readonly Dictionary<int, IJournal> _journals = new();
    private readonly Dictionary<int, LedgerStateMachine> _ledgers = new();
    private readonly int _size;
    private int _leader = -1;

    public string BranchId { get; }
    public SimBus Bus => _bus;
    public int Size => _size;

    public SimBranch(string branchId, int size)
    {
        BranchId = branchId;
        _size = size;
        var members = Enumerable.Range(0, size).ToList();
        for (var id = 0; id < size; id++)
        {
            var wal = new MemoryJournal();
            var ledger = new LedgerStateMachine();
            _journals[id] = wal;
            _ledgers[id] = ledger;
            _bus.Register(id, new ReplicaRuntime(id, members, _bus.Endpoint(), wal, ledger));
        }
    }

    public ReplicaRuntime Node(int id) => _bus.Nodes[id];
    public LedgerStateMachine Ledger(int id) => _ledgers[id];

    public void Crash(int id) { _bus.Crash(id); if (_leader == id) _leader = -1; }

    // Rebuild a crashed node from its persisted journal: a fresh ReplicaRuntime
    // and LedgerStateMachine that recover purely from the WAL.
    public void Restart(int id)
    {
        var members = Enumerable.Range(0, _size).ToList();
        var ledger = new LedgerStateMachine();
        _ledgers[id] = ledger;
        _bus.Register(id, new ReplicaRuntime(id, members, _bus.Endpoint(), _journals[id], ledger));
        _bus.Revive(id);
    }

    public void Isolate(int id) { _bus.Isolate(id); if (_leader == id) _leader = -1; }
    public void Heal(int id) => _bus.Heal(id);
    public void Pump() => _bus.Pump();

    public ReplicaRuntime EnsureLeader()
    {
        if (_leader >= 0 && _bus.Reachable(_leader) && _bus.Nodes[_leader].IsLeader)
            return _bus.Nodes[_leader];

        for (var id = 0; id < _size; id++)
        {
            if (!_bus.Reachable(id)) continue;
            _bus.Nodes[id].BeginElection();
            _bus.Pump();
            if (_bus.Nodes[id].IsLeader) { _leader = id; return _bus.Nodes[id]; }
        }
        throw new InvalidOperationException($"branch {BranchId}: no reachable node could win an election");
    }

    public async Task<object?> SubmitAsync(Command command)
    {
        var leader = EnsureLeader();
        var task = leader.SubmitAndAwait(command);
        _bus.Pump();
        if (!task.IsCompleted)
            throw new TimeoutException($"branch {BranchId}: command {command.OperationId} not committed");
        return await task.ConfigureAwait(false);
    }

    public LedgerStateMachine LeaderLedger() => _ledgers[EnsureLeader().ServerId];

    // ---- IResourceManager (2PC) ----

    public async Task<bool> VoteAsync(string txId, IReadOnlyList<LedgerEntry> entries, CancellationToken ct)
    {
        var r = (VoteResult)(await SubmitAsync(new PrepareLeg { TxId = txId, Entries = entries.ToList() }).ConfigureAwait(false))!;
        return r.Yes;
    }

    public async Task CommitAsync(string txId, CancellationToken ct)
        => await SubmitAsync(new CommitLeg { TxId = txId }).ConfigureAwait(false);

    public async Task RollbackAsync(string txId, CancellationToken ct)
        => await SubmitAsync(new AbortLeg { TxId = txId }).ConfigureAwait(false);
}
