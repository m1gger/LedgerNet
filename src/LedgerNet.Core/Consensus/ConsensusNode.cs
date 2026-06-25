namespace LedgerNet.Consensus;

// A single Multi-Paxos node: acceptor + proposer/leader + learner.
//
// Leadership: a node runs Phase 1 (Prepare/Promise) once for a round, covering
// all indexes from its first uncommitted index onward; while it stays leader it
// only runs Phase 2 (Accept/Accepted) per index. A value is chosen once a
// quorum accepts it; the leader then broadcasts Learn so all learners converge.
//
// Safety rests on three persisted facts: (1) rounds are globally unique and
// totally ordered; (2) an acceptor never promises/accepts below its promised
// round; (3) a new leader re-proposes, per index, the highest-round value any
// quorum member already accepted, so a possibly-chosen value is never lost.
//
// The node is purely reactive: it touches neither the clock nor the network
// directly (it emits via IMessageBus and surfaces commits via Learned), which
// makes it fully testable on a simulated bus. The owning ReplicaRuntime
// serializes all calls.
public sealed class ConsensusNode
{
    private enum Role { Follower, Candidate, Leader }

    private sealed class Slot
    {
        public Round AcceptedRound;
        public Command? AcceptedValue;
        public bool Chosen;
        public Command? ChosenValue;
    }

    private sealed class Vote
    {
        public Round Round;
        public Command Value = new Filler();
        public readonly HashSet<int> Acks = new();
        public bool Done;
    }

    // Marks already-chosen values when answering a Prepare, so the next leader
    // always re-proposes the chosen value.
    private static readonly Round ChosenRound = new(long.MaxValue, int.MaxValue);

    private readonly int _self;
    private readonly int[] _peers;
    private readonly int _clusterSize;
    private readonly int _quorum;
    private readonly IMessageBus _bus;
    private readonly IJournal _wal;

    private readonly Dictionary<long, Slot> _slots = new();
    private readonly Dictionary<long, Vote> _phase2 = new();
    private readonly Dictionary<int, Promise> _grants = new();
    private readonly List<Command> _backlog = new();

    private Round _promised = Round.Zero;
    private Round _myRound = Round.Zero;
    private Role _role = Role.Follower;
    private long _electFrom = 1;
    private long _nextIndex = 1;
    private long _firstOpen = 1;

    public int ServerId => _self;
    public bool IsLeader => _role == Role.Leader;
    public Round LeaderRound { get; private set; } = Round.Zero;
    public DateTime LastHeardUtc { get; private set; } = DateTime.UtcNow;

    // Raised when an index is committed (chosen). The runtime applies committed
    // indexes to the service in contiguous order.
    public Action<long, Command>? Learned;

    public ConsensusNode(int self, IReadOnlyCollection<int> members, IMessageBus bus, IJournal wal)
    {
        _self = self;
        _clusterSize = members.Count;
        _quorum = _clusterSize / 2 + 1;
        _bus = bus;
        _wal = wal;

        var peers = new List<int>();
        foreach (var m in members) if (m != self) peers.Add(m);
        _peers = peers.ToArray();

        Recover();
    }

    // ---- recovery: rebuild acceptor + learner state from the journal ----
    private void Recover()
    {
        foreach (var rec in _wal.Replay())
        {
            switch (rec)
            {
                case PromiseRec p:
                    if (p.Round > _promised) _promised = p.Round;
                    break;
                case AcceptRec a:
                    var sa = SlotOf(a.Index);
                    sa.AcceptedRound = a.Round;
                    sa.AcceptedValue = a.Value;
                    if (a.Round > _promised) _promised = a.Round;
                    break;
                case LearnRec l:
                    var sl = SlotOf(l.Index);
                    sl.Chosen = true;
                    sl.ChosenValue = l.Value;
                    sl.AcceptedValue ??= l.Value;
                    break;
            }
        }
        AdvanceFirstOpen();
        _nextIndex = _firstOpen;
    }

    private Slot SlotOf(long index)
    {
        if (!_slots.TryGetValue(index, out var s)) _slots[index] = s = new Slot();
        return s;
    }

    public long FirstOpenIndex()
    {
        AdvanceFirstOpen();
        return _firstOpen;
    }

    private void AdvanceFirstOpen()
    {
        while (_slots.TryGetValue(_firstOpen, out var s) && s.Chosen) _firstOpen++;
    }

    public bool TryGetChosen(long index, out Command value)
    {
        if (_slots.TryGetValue(index, out var s) && s.Chosen && s.ChosenValue != null)
        {
            value = s.ChosenValue;
            return true;
        }
        value = new Filler();
        return false;
    }

    // ---------------- proposer / leader ----------------

    public void BeginElection()
    {
        var seq = Math.Max(_myRound.Seq, _promised.Seq) + 1;
        _myRound = new Round(seq, _self);
        _role = Role.Candidate;
        _electFrom = FirstOpenIndex();
        _grants.Clear();
        _phase2.Clear();

        _promised = _myRound;
        _wal.Write(new PromiseRec { Round = _promised });
        _grants[_self] = MakePromise(_myRound, _electFrom, granted: true);

        Broadcast(new Prepare { Sender = _self, Round = _myRound, From = _electFrom });

        if (_grants.Count >= _quorum) PromoteToLeader();
    }

    public bool Submit(Command command)
    {
        if (_role == Role.Leader)
        {
            Propose(command);
            return true;
        }
        _backlog.Add(command);
        return false;
    }

    private void PromoteToLeader()
    {
        _role = Role.Leader;
        LeaderRound = _myRound;

        // Per index >= electFrom, re-propose the highest-round accepted value
        // reported by the promise quorum; fill holes with Filler.
        var best = new Dictionary<long, (Round round, Command value)>();
        long top = _electFrom - 1;
        foreach (var promise in _grants.Values)
            foreach (var v in promise.Votes)
            {
                if (v.Index < _electFrom) continue;
                if (v.Index > top) top = v.Index;
                if (!best.TryGetValue(v.Index, out var cur) || v.Round > cur.round)
                    best[v.Index] = (v.Round, v.Value);
            }

        for (long i = _electFrom; i <= top; i++)
        {
            if (SlotOf(i).Chosen) continue;
            var value = best.TryGetValue(i, out var b) ? b.value : (Command)new Filler();
            Propose(value, i);
        }

        _nextIndex = Math.Max(top + 1, FirstOpenIndex());

        var pending = _backlog.ToList();
        _backlog.Clear();
        foreach (var c in pending) Propose(c);

        Broadcast(new Lease { Sender = _self, Round = _myRound });
    }

    private void Propose(Command command)
    {
        long i = _nextIndex;
        while (_slots.TryGetValue(i, out var s) && s.Chosen) i++;
        _nextIndex = i + 1;
        Propose(command, i);
    }

    private void Propose(Command command, long index)
    {
        var vote = new Vote { Round = _myRound, Value = command };
        vote.Acks.Add(_self);
        _phase2[index] = vote;

        var s = SlotOf(index);
        s.AcceptedRound = _myRound;
        s.AcceptedValue = command;
        _promised = _myRound;
        _wal.Write(new AcceptRec { Index = index, Round = _myRound, Value = command });

        Broadcast(new Accept { Sender = _self, Round = _myRound, Index = index, Value = command });

        if (vote.Acks.Count >= _quorum) Commit(index, command);
    }

    // ---------------- acceptor ----------------

    public void Deliver(ConsensusMessage message)
    {
        switch (message)
        {
            case Prepare m: OnPrepare(m); break;
            case Promise m: OnPromise(m); break;
            case Accept m: OnAccept(m); break;
            case Accepted m: OnAccepted(m); break;
            case Learn m: MarkChosen(m.Index, m.Value); break;
            case Lease m: OnLease(m); break;
        }
    }

    private void OnPrepare(Prepare m)
    {
        if (m.Round >= _promised)
        {
            _promised = m.Round;
            _wal.Write(new PromiseRec { Round = _promised });
            if (m.Round > _myRound) Demote(m.Round);
            _bus.Dispatch(m.Sender, MakePromise(m.Round, m.From, granted: true));
        }
        else
        {
            _bus.Dispatch(m.Sender, new Promise
            {
                Sender = _self, Round = m.Round, From = m.From, Granted = false, HighestSeen = _promised,
            });
        }
    }

    private Promise MakePromise(Round round, long from, bool granted)
    {
        var votes = new List<PriorVote>();
        foreach (var (index, s) in _slots)
        {
            if (index < from) continue;
            if (s.Chosen && s.ChosenValue != null)
                votes.Add(new PriorVote { Index = index, Round = ChosenRound, Value = s.ChosenValue });
            else if (s.AcceptedValue != null)
                votes.Add(new PriorVote { Index = index, Round = s.AcceptedRound, Value = s.AcceptedValue });
        }
        return new Promise
        {
            Sender = _self, Round = round, From = from, Granted = granted,
            HighestSeen = _promised, Votes = votes,
        };
    }

    private void OnAccept(Accept m)
    {
        if (m.Round >= _promised)
        {
            _promised = m.Round;
            LastHeardUtc = DateTime.UtcNow;
            var s = SlotOf(m.Index);
            // A chosen index is immutable. Re-proposal guarantees the same
            // value anyway, but we never overwrite it.
            if (s.Chosen)
            {
                _bus.Dispatch(m.Sender, new Accepted
                {
                    Sender = _self, Round = m.Round, Index = m.Index, Granted = true, HighestSeen = _promised,
                });
                return;
            }
            s.AcceptedRound = m.Round;
            s.AcceptedValue = m.Value;
            _wal.Write(new AcceptRec { Index = m.Index, Round = m.Round, Value = m.Value });
            if (m.Round > _myRound) Demote(m.Round);
            _bus.Dispatch(m.Sender, new Accepted
            {
                Sender = _self, Round = m.Round, Index = m.Index, Granted = true, HighestSeen = _promised,
            });
        }
        else
        {
            _bus.Dispatch(m.Sender, new Accepted
            {
                Sender = _self, Round = m.Round, Index = m.Index, Granted = false, HighestSeen = _promised,
            });
        }
    }

    // ---------------- proposer reactions ----------------

    private void OnPromise(Promise m)
    {
        if (_role != Role.Candidate || m.Round != _myRound) return;
        if (!m.Granted)
        {
            if (m.HighestSeen > _myRound) Demote(m.HighestSeen);
            return;
        }
        _grants[m.Sender] = m;
        if (_role == Role.Candidate && _grants.Count >= _quorum) PromoteToLeader();
    }

    private void OnAccepted(Accepted m)
    {
        if (!m.Granted)
        {
            if (m.HighestSeen > _myRound) Demote(m.HighestSeen);
            return;
        }
        if (m.Round != _myRound) return;
        if (!_phase2.TryGetValue(m.Index, out var vote) || vote.Done) return;
        vote.Acks.Add(m.Sender);
        if (vote.Acks.Count >= _quorum) Commit(m.Index, vote.Value);
    }

    private void Commit(long index, Command value)
    {
        if (_phase2.TryGetValue(index, out var vote)) vote.Done = true;
        MarkChosen(index, value);
        Broadcast(new Learn { Sender = _self, Index = index, Value = value });
    }

    private void MarkChosen(long index, Command value)
    {
        var s = SlotOf(index);
        if (s.Chosen) return;
        s.Chosen = true;
        s.ChosenValue = value;
        s.AcceptedValue ??= value;
        _wal.Write(new LearnRec { Index = index, Value = value });
        AdvanceFirstOpen();
        Learned?.Invoke(index, value);
    }

    private void OnLease(Lease m)
    {
        if (m.Round >= _promised)
        {
            LeaderRound = m.Round;
            LastHeardUtc = DateTime.UtcNow;
            if (m.Round > _myRound) Demote(m.Round);
        }
    }

    public void LeaderHeartbeat()
    {
        if (_role == Role.Leader)
            Broadcast(new Lease { Sender = _self, Round = _myRound });
    }

    private void Demote(Round higher)
    {
        _role = Role.Follower;
        if (higher > LeaderRound) LeaderRound = higher;
    }

    private void Broadcast(ConsensusMessage message)
    {
        foreach (var p in _peers) _bus.Dispatch(p, message);
    }
}
