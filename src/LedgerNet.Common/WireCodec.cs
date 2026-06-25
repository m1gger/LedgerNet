using System.Buffers.Binary;
using System.Text;
using System.Text.Json;

namespace LedgerNet.Common;

// Message framing used by every TCP link: a 4-byte big-endian length prefix
// followed by a UTF-8 JSON body. Generic over the message base type so the same
// framing transports directory traffic, client traffic and consensus traffic.
public static class WireCodec
{
    private const int MaxBody = 32 * 1024 * 1024;

    public static byte[] Frame<T>(T message, JsonSerializerOptions json)
    {
        var body = JsonSerializer.SerializeToUtf8Bytes(message, json);
        if (body.Length > MaxBody)
            throw new InvalidOperationException($"frame too large: {body.Length} bytes");

        var frame = new byte[4 + body.Length];
        BinaryPrimitives.WriteInt32BigEndian(frame.AsSpan(0, 4), body.Length);
        Buffer.BlockCopy(body, 0, frame, 4, body.Length);
        return frame;
    }

    public static T Unframe<T>(ReadOnlySpan<byte> body, JsonSerializerOptions json)
        => JsonSerializer.Deserialize<T>(body, json)
           ?? throw new InvalidDataException("decoded a null message");

    public static async Task SendAsync<T>(Stream stream, T message, JsonSerializerOptions json, CancellationToken ct = default)
    {
        var frame = Frame(message, json);
        await stream.WriteAsync(frame, ct).ConfigureAwait(false);
        await stream.FlushAsync(ct).ConfigureAwait(false);
    }

    // Returns default(T)/null when the peer closes cleanly at a frame boundary.
    public static async Task<T?> ReceiveAsync<T>(Stream stream, JsonSerializerOptions json, CancellationToken ct = default)
    {
        var header = new byte[4];
        if (!await FillAsync(stream, header, ct).ConfigureAwait(false))
            return default;

        var len = BinaryPrimitives.ReadInt32BigEndian(header);
        if (len < 0 || len > MaxBody)
            throw new InvalidDataException($"bad frame length: {len}");

        var body = new byte[len];
        if (!await FillAsync(stream, body, ct).ConfigureAwait(false))
            throw new EndOfStreamException("stream ended mid-frame");

        return Unframe<T>(body, json);
    }

    private static async Task<bool> FillAsync(Stream stream, byte[] buffer, CancellationToken ct)
    {
        var off = 0;
        while (off < buffer.Length)
        {
            var n = await stream.ReadAsync(buffer.AsMemory(off), ct).ConfigureAwait(false);
            if (n == 0) return off == 0 ? false : throw new EndOfStreamException("closed mid-frame");
            off += n;
        }
        return true;
    }

    public static string ToJson<T>(T message, JsonSerializerOptions json)
        => Encoding.UTF8.GetString(JsonSerializer.SerializeToUtf8Bytes(message, json));
}
