using System.Net;
using System.Net.Sockets;
using LedgerNet.Common;
using LedgerNet.Net;

namespace LedgerNet.DirectoryApp;

// The system's single centralized service: a directory only. It records which
// nodes belong to which branch cluster and which clients exist, and hands that
// map out so peers/tellers can find each other. It holds NO money — all account
// state lives in the distributed, replicated branch clusters, which keep
// serving even when the directory is down.
public sealed class DirectoryServer
{
    private readonly IPEndPoint _endpoint;
    private readonly Log _log;
    private readonly object _lock = new();
    private readonly Dictionary<(string branch, int node), NodeAddr> _nodes = new();
    private readonly HashSet<string> _clients = new();

    public DirectoryServer(IPEndPoint endpoint, Log log)
    {
        _endpoint = endpoint;
        _log = log;
    }

    public async Task RunAsync(CancellationToken ct)
    {
        var listener = new TcpListener(_endpoint);
        listener.Start();
        _log.Info($"directory listening on {_endpoint}");
        try
        {
            while (!ct.IsCancellationRequested)
            {
                var client = await listener.AcceptTcpClientAsync(ct).ConfigureAwait(false);
                _ = ServeAsync(client, ct);
            }
        }
        finally { listener.Stop(); }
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

                    Envelope reply = msg switch
                    {
                        EnrollBranch e => Enroll(e),
                        DropBranch d => Drop(d),
                        EnrollClient c => EnrollClientId(c),
                        BranchPing => new Ack(true, null),
                        ListBranches => Catalog(),
                        _ => new Fault("unsupported request"),
                    };
                    await Link.SendAsync(stream, reply, ct).ConfigureAwait(false);
                }
            }
            catch (OperationCanceledException) { }
            catch (Exception ex) { _log.Warn($"connection error: {ex.Message}"); }
        }
    }

    private Ack Enroll(EnrollBranch e)
    {
        lock (_lock) _nodes[(e.BranchId, e.NodeId)] = new NodeAddr(e.BranchId, e.NodeId, e.Host, e.Port);
        _log.Info($"enrolled {e.BranchId}/{e.NodeId} at {e.Host}:{e.Port}");
        return new Ack(true, null);
    }

    private Ack Drop(DropBranch d)
    {
        lock (_lock) _nodes.Remove((d.BranchId, d.NodeId));
        _log.Info($"dropped {d.BranchId}/{d.NodeId}");
        return new Ack(true, null);
    }

    private Ack EnrollClientId(EnrollClient c)
    {
        lock (_lock) _clients.Add(c.ClientId);
        _log.Info($"enrolled client {c.ClientId}");
        return new Ack(true, null);
    }

    private BranchCatalog Catalog()
    {
        lock (_lock)
        {
            var byBranch = new Dictionary<string, List<NodeAddr>>();
            foreach (var ((branch, _), addr) in _nodes)
            {
                if (!byBranch.TryGetValue(branch, out var list)) byBranch[branch] = list = new List<NodeAddr>();
                list.Add(addr);
            }
            var branches = new List<BranchInfo>();
            foreach (var (branch, list) in byBranch)
            {
                list.Sort((a, b) => a.NodeId.CompareTo(b.NodeId));
                branches.Add(new BranchInfo(branch, list));
            }
            branches.Sort((a, b) => string.CompareOrdinal(a.BranchId, b.BranchId));
            return new BranchCatalog(branches);
        }
    }
}
