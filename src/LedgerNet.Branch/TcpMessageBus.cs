using System.Net.Sockets;
using System.Threading.Channels;
using LedgerNet.Common;
using LedgerNet.Consensus;
using LedgerNet.Net;

namespace LedgerNet.BranchApp;

// TCP implementation of IMessageBus: one auto-reconnecting outbound connection
// per peer, each fed by a bounded channel. Dispatch never blocks the consensus
// thread — it just drops the message into the peer's channel; if the peer is
// unreachable the oldest messages are dropped, which is safe because Paxos makes
// progress through heartbeats / re-election.
public sealed class TcpMessageBus : IMessageBus
{
    private sealed class Peer
    {
        private readonly string _host;
        private readonly int _port;
        private readonly CancellationToken _ct;
        private readonly Channel<Envelope> _channel =
            Channel.CreateBounded<Envelope>(new BoundedChannelOptions(2048)
            {
                FullMode = BoundedChannelFullMode.DropOldest,
                SingleReader = true,
            });

        public Peer(string host, int port, CancellationToken ct)
        {
            _host = host;
            _port = port;
            _ct = ct;
            _ = Task.Run(RunAsync);
        }

        public void Push(Envelope message) => _channel.Writer.TryWrite(message);

        private async Task RunAsync()
        {
            while (!_ct.IsCancellationRequested)
            {
                try
                {
                    using var client = new TcpClient();
                    await client.ConnectAsync(_host, _port, _ct).ConfigureAwait(false);
                    await using var stream = client.GetStream();
                    await foreach (var msg in _channel.Reader.ReadAllAsync(_ct).ConfigureAwait(false))
                        await Link.SendAsync(stream, msg, _ct).ConfigureAwait(false);
                }
                catch (OperationCanceledException) { return; }
                catch
                {
                    try { await Task.Delay(300, _ct).ConfigureAwait(false); }
                    catch (OperationCanceledException) { return; }
                }
            }
        }
    }

    private readonly Dictionary<int, Peer> _peers = new();

    public TcpMessageBus(IReadOnlyDictionary<int, (string host, int port)> peers, CancellationToken ct)
    {
        foreach (var (id, ep) in peers) _peers[id] = new Peer(ep.host, ep.port, ct);
    }

    public void Dispatch(int target, ConsensusMessage message)
    {
        if (_peers.TryGetValue(target, out var peer))
            peer.Push(new ConsensusFrame(message));
    }
}
