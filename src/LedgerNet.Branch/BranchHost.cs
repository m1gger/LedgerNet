using System.Net;
using System.Net.Sockets;
using LedgerNet.Common;
using LedgerNet.Consensus;
using LedgerNet.Ledger;
using LedgerNet.Net;

namespace LedgerNet.BranchApp;

// Hosts one replica of one branch cluster over TCP. Wires a ReplicaRuntime
// (Paxos + LedgerStateMachine) to a peer mesh (ConsensusFrame traffic), an
// inbound listener serving peers and tellers, an election timer (leader
// heartbeats + timeout elections), and the directory (enroll + ping).
public sealed class BranchHost
{
    public sealed record Options(
        string BranchId,
        int NodeId,
        IReadOnlyDictionary<int, (string host, int port)> Endpoints, // all nodes incl. self
        string JournalPath,
        string? DirectoryHost,
        int DirectoryPort,
        string? DbConnectionString = null); // when set, the WAL lives in PostgreSQL instead of a file

    private readonly Options _opt;
    private readonly Log _log;
    private readonly LedgerStateMachine _ledger = new();
    private readonly ReplicaRuntime _runtime;
    private readonly IJournal _wal;
    private readonly (string host, int port) _self;
    private static readonly TimeSpan SubmitTimeout = TimeSpan.FromSeconds(5);

    public BranchHost(Options opt, Log log, CancellationToken ct)
    {
        _opt = opt;
        _log = log;
        _self = opt.Endpoints[opt.NodeId];

        var peers = new Dictionary<int, (string, int)>();
        foreach (var (id, ep) in opt.Endpoints) if (id != opt.NodeId) peers[id] = ep;

        var bus = new TcpMessageBus(peers, ct);
        _wal = opt.DbConnectionString is { } cs
            ? new PostgresJournal(cs, $"{opt.BranchId}-node{opt.NodeId}")
            : new FileJournal(opt.JournalPath);
        _runtime = new ReplicaRuntime(opt.NodeId, opt.Endpoints.Keys.ToList(), bus, _wal, _ledger);
        _runtime.Applied += (index, cmd, _) => _log.Info($"applied #{index}: {cmd.GetType().Name}");
        _log.Info(opt.DbConnectionString is null ? $"WAL: file {opt.JournalPath}" : "WAL: PostgreSQL");
    }

    public async Task RunAsync(CancellationToken ct)
    {
        var listener = new TcpListener(IPAddress.Any, _self.port);
        listener.Start();
        _log.Info($"branch {_opt.BranchId}/{_opt.NodeId} listening on :{_self.port}");

        var accept = AcceptLoopAsync(listener, ct);
        var timer = ElectionTimerAsync(ct);
        var directory = DirectoryLoopAsync(ct);

        try { await Task.WhenAll(accept, timer, directory).ConfigureAwait(false); }
        catch (OperationCanceledException) { }
        finally
        {
            if (_opt.DirectoryHost is not null)
                await Link.AskAsync(_opt.DirectoryHost, _opt.DirectoryPort,
                    new DropBranch(_opt.BranchId, _opt.NodeId), TimeSpan.FromSeconds(1), CancellationToken.None)
                    .ConfigureAwait(false);
            listener.Stop();
            _wal.Dispose();
        }
    }

    private async Task AcceptLoopAsync(TcpListener listener, CancellationToken ct)
    {
        while (!ct.IsCancellationRequested)
        {
            TcpClient client;
            try { client = await listener.AcceptTcpClientAsync(ct).ConfigureAwait(false); }
            catch (OperationCanceledException) { return; }
            _ = ServeAsync(client, ct);
        }
    }

    private async Task ServeAsync(TcpClient client, CancellationToken ct)
    {
        using (client)
        await using (var stream = client.GetStream())
        {
            try
            {
                while (!ct.IsCancellationRequested)
                {
                    var msg = await Link.ReceiveAsync(stream, ct).ConfigureAwait(false);
                    if (msg is null) return;
                    var reply = await DispatchAsync(msg, ct).ConfigureAwait(false);
                    if (reply is not null) await Link.SendAsync(stream, reply, ct).ConfigureAwait(false);
                }
            }
            catch (OperationCanceledException) { }
            catch (Exception ex) { _log.Warn($"connection error: {ex.Message}"); }
        }
    }

    private async Task<Envelope?> DispatchAsync(Envelope msg, CancellationToken ct)
    {
        switch (msg)
        {
            case ConsensusFrame f:
                _runtime.Deliver(f.Message);
                return null;

            case WhoLeads:
                return Hint();

            case BalanceReq b:
            {
                var all = _ledger.Snapshot();
                var list = b.AccountId is null ? all.ToList() : all.Where(a => a.AccountId == b.AccountId).ToList();
                return new AccountsReply(list);
            }

            case OpenReq o:
            {
                if (!_runtime.IsLeader) return new AckReply(false, "not leader", Hint());
                var r = await SubmitAsync(new OpenAccount { AccountId = o.AccountId, Balance = o.Balance }, ct);
                return r is AckResult a ? new AckReply(a.Ok, a.Reason, null) : new AckReply(false, "timeout", null);
            }

            case DepositReq d:
            {
                if (!_runtime.IsLeader) return new MoneyReply(false, 0, "not leader", Hint());
                var r = await SubmitAsync(new Deposit { AccountId = d.AccountId, Amount = d.Amount }, ct);
                return r is MoneyResult m ? new MoneyReply(m.Ok, m.Balance, m.Reason, null) : new MoneyReply(false, 0, "timeout", null);
            }

            case WithdrawReq w:
            {
                if (!_runtime.IsLeader) return new MoneyReply(false, 0, "not leader", Hint());
                var r = await SubmitAsync(new Withdraw { AccountId = w.AccountId, Amount = w.Amount }, ct);
                return r is MoneyResult m ? new MoneyReply(m.Ok, m.Balance, m.Reason, null) : new MoneyReply(false, 0, "timeout", null);
            }

            case ClaimReq c:
            {
                if (!_runtime.IsLeader) return new MoneyReply(false, 0, "not leader", Hint());
                var r = await SubmitAsync(new ClaimBonus { PoolAccountId = c.PoolAccountId, ToAccountId = c.ToAccountId, Amount = c.Amount }, ct);
                return r is MoneyResult m ? new MoneyReply(m.Ok, m.Balance, m.Reason, null) : new MoneyReply(false, 0, "timeout", null);
            }

            case VoteReq v:
            {
                if (!_runtime.IsLeader) return new VoteReply(false, "not leader", Hint());
                var r = await SubmitAsync(new PrepareLeg { TxId = v.TxId, Entries = v.Entries }, ct);
                return r is VoteResult vr ? new VoteReply(vr.Yes, vr.Reason, null) : new VoteReply(false, "timeout", null);
            }

            case CommitReq cm:
            {
                if (!_runtime.IsLeader) return new SettleReply(false, "not leader", Hint());
                var r = await SubmitAsync(new CommitLeg { TxId = cm.TxId }, ct);
                return r is AckResult a ? new SettleReply(a.Ok, a.Reason, null) : new SettleReply(false, "timeout", null);
            }

            case AbortReq ab:
            {
                if (!_runtime.IsLeader) return new SettleReply(false, "not leader", Hint());
                var r = await SubmitAsync(new AbortLeg { TxId = ab.TxId }, ct);
                return r is AckResult a ? new SettleReply(a.Ok, a.Reason, null) : new SettleReply(false, "timeout", null);
            }

            default:
                return new Fault($"unsupported {msg.GetType().Name}");
        }
    }

    private async Task<object?> SubmitAsync(Command cmd, CancellationToken ct)
    {
        using var cts = CancellationTokenSource.CreateLinkedTokenSource(ct);
        cts.CancelAfter(SubmitTimeout);
        try { return await _runtime.SubmitAndAwait(cmd, cts.Token).ConfigureAwait(false); }
        catch (OperationCanceledException) { return null; }
    }

    private LeaderReply Hint()
    {
        if (_runtime.IsLeader) return new LeaderReply(_opt.NodeId, _self.host, _self.port, true);
        var r = _runtime.LeaderRound;
        if (r.IsZero) return new LeaderReply(-1, null, 0, false);
        if (_opt.Endpoints.TryGetValue(r.Server, out var ep)) return new LeaderReply(r.Server, ep.host, ep.port, true);
        return new LeaderReply(r.Server, null, 0, true);
    }

    private async Task ElectionTimerAsync(CancellationToken ct)
    {
        var timeout = TimeSpan.FromMilliseconds(600 + _opt.NodeId * 300);
        var rnd = new Random(_opt.NodeId * 6271 + 3);
        try
        {
            while (!ct.IsCancellationRequested)
            {
                await Task.Delay(150, ct).ConfigureAwait(false);
                _runtime.Heartbeat();
                if (!_runtime.IsLeader)
                {
                    var idle = DateTime.UtcNow - _runtime.LastHeardUtc;
                    if (idle > timeout + TimeSpan.FromMilliseconds(rnd.Next(0, 150)))
                    {
                        _log.Info($"election timeout ({idle.TotalMilliseconds:F0} ms) -> standing for leader");
                        _runtime.BeginElectionIfFollower();
                    }
                }
            }
        }
        catch (OperationCanceledException) { }
    }

    private async Task DirectoryLoopAsync(CancellationToken ct)
    {
        if (_opt.DirectoryHost is null) return;
        var enroll = new EnrollBranch(_opt.BranchId, _opt.NodeId, _self.host, _self.port);
        try
        {
            while (!ct.IsCancellationRequested)
            {
                await Link.AskAsync(_opt.DirectoryHost, _opt.DirectoryPort, enroll, TimeSpan.FromSeconds(2), ct).ConfigureAwait(false);
                await Task.Delay(TimeSpan.FromSeconds(2), ct).ConfigureAwait(false);
                await Link.AskAsync(_opt.DirectoryHost, _opt.DirectoryPort,
                    new BranchPing(_opt.BranchId, _opt.NodeId), TimeSpan.FromSeconds(2), ct).ConfigureAwait(false);
            }
        }
        catch (OperationCanceledException) { }
    }
}
