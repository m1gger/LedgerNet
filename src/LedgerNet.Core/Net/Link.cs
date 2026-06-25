using System.Net.Sockets;
using LedgerNet.Common;

namespace LedgerNet.Net;

// Binds WireCodec to the Envelope hierarchy so the console apps don't repeat
// the serializer plumbing.
public static class Link
{
    public static Task SendAsync(Stream stream, Envelope message, CancellationToken ct = default)
        => WireCodec.SendAsync(stream, message, Serialization.Json, ct);

    public static Task<Envelope?> ReceiveAsync(Stream stream, CancellationToken ct = default)
        => WireCodec.ReceiveAsync<Envelope>(stream, Serialization.Json, ct);

    // One-shot request/response: connect, send one, read one, close.
    public static async Task<Envelope?> AskAsync(string host, int port, Envelope request,
        TimeSpan timeout, CancellationToken ct = default)
    {
        using var client = new TcpClient();
        using var cts = CancellationTokenSource.CreateLinkedTokenSource(ct);
        cts.CancelAfter(timeout);
        try
        {
            await client.ConnectAsync(host, port, cts.Token).ConfigureAwait(false);
            await using var stream = client.GetStream();
            await SendAsync(stream, request, cts.Token).ConfigureAwait(false);
            return await ReceiveAsync(stream, cts.Token).ConfigureAwait(false);
        }
        catch (Exception)
        {
            return null;
        }
    }
}
