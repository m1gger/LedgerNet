using System.Text;
using System.Text.Json;
using System.Text.Json.Serialization;
using LedgerNet.Common;
using Npgsql;

namespace LedgerNet.Consensus;

// Crash-recovery journal. A node persists every fact Paxos safety depends on
// before acting on it: the promised round, an accepted (index, round, value),
// and a learned (chosen) value. On restart the journal is replayed to rebuild
// acceptor state and to re-run committed commands against the service — that is
// how a crashed node recovers and rejoins.
[JsonPolymorphic(TypeDiscriminatorPropertyName = "w")]
[JsonDerivedType(typeof(PromiseRec), "promise")]
[JsonDerivedType(typeof(AcceptRec), "accept")]
[JsonDerivedType(typeof(LearnRec), "learn")]
public abstract record WalRecord;

public sealed record PromiseRec : WalRecord
{
    public Round Round { get; init; }
}

public sealed record AcceptRec : WalRecord
{
    public long Index { get; init; }
    public Round Round { get; init; }
    public Command Value { get; init; } = new Filler();
}

public sealed record LearnRec : WalRecord
{
    public long Index { get; init; }
    public Command Value { get; init; } = new Filler();
}

public interface IJournal : IDisposable
{
    void Write(WalRecord record);
    IReadOnlyList<WalRecord> Replay();
}

// Durable JSON-lines journal; every Write is flushed to disk so anything
// written before a crash survives.
public sealed class FileJournal : IJournal
{
    private readonly object _lock = new();
    private readonly FileStream _fs;

    public FileJournal(string path)
    {
        var dir = Path.GetDirectoryName(Path.GetFullPath(path));
        if (!string.IsNullOrEmpty(dir)) Directory.CreateDirectory(dir);
        _fs = new FileStream(path, FileMode.OpenOrCreate, FileAccess.ReadWrite, FileShare.Read);
        _fs.Seek(0, SeekOrigin.End);
    }

    public void Write(WalRecord record)
    {
        var bytes = Encoding.UTF8.GetBytes(JsonSerializer.Serialize(record, Serialization.Json) + "\n");
        lock (_lock)
        {
            _fs.Write(bytes, 0, bytes.Length);
            _fs.Flush(flushToDisk: true);
        }
    }

    public IReadOnlyList<WalRecord> Replay()
    {
        lock (_lock)
        {
            var records = new List<WalRecord>();
            var save = _fs.Position;
            _fs.Seek(0, SeekOrigin.Begin);
            using var reader = new StreamReader(_fs, Encoding.UTF8, false, 1 << 16, leaveOpen: true);
            string? line;
            while ((line = reader.ReadLine()) != null)
            {
                if (string.IsNullOrWhiteSpace(line)) continue;
                var rec = JsonSerializer.Deserialize<WalRecord>(line, Serialization.Json);
                if (rec != null) records.Add(rec);
            }
            _fs.Seek(save, SeekOrigin.Begin);
            return records;
        }
    }

    public void Dispose() => _fs.Dispose();
}

// Durable PostgreSQL-backed journal. Each replica owns the rows tagged with its
// own `node` key, so one database serves a whole cluster (and several clusters).
// PostgreSQL commits each INSERT synchronously (fsync), so a record written
// before a crash survives — the same durability contract as FileJournal, but the
// "disk" is now a real database. Replay re-reads this node's rows in insert order.
public sealed class PostgresJournal : IJournal
{
    private readonly object _lock = new();
    private readonly NpgsqlConnection _conn;
    private readonly string _node;

    public PostgresJournal(string connectionString, string node)
    {
        _node = node;
        _conn = new NpgsqlConnection(connectionString);
        _conn.Open();
        // Schema is owned by the database (db/init.sql), not created here.
    }

    public void Write(WalRecord record)
    {
        var json = JsonSerializer.Serialize(record, Serialization.Json);
        lock (_lock)
        {
            using var cmd = _conn.CreateCommand();
            cmd.CommandText = "INSERT INTO wal_record (node, payload) VALUES (@n, @p)";
            cmd.Parameters.AddWithValue("n", _node);
            cmd.Parameters.AddWithValue("p", json);
            cmd.ExecuteNonQuery();
        }
    }

    public IReadOnlyList<WalRecord> Replay()
    {
        lock (_lock)
        {
            var records = new List<WalRecord>();
            using var cmd = _conn.CreateCommand();
            cmd.CommandText = "SELECT payload FROM wal_record WHERE node = @n ORDER BY seq";
            cmd.Parameters.AddWithValue("n", _node);
            using var reader = cmd.ExecuteReader();
            while (reader.Read())
            {
                var rec = JsonSerializer.Deserialize<WalRecord>(reader.GetString(0), Serialization.Json);
                if (rec != null) records.Add(rec);
            }
            return records;
        }
    }

    public void Dispose() => _conn.Dispose();
}

// In-memory journal for simulation tests. To model a crash+restart, keep the
// same instance and feed it to a new ConsensusNode — the records survive just
// like an on-disk WAL.
public sealed class MemoryJournal : IJournal
{
    private readonly object _lock = new();
    private readonly List<WalRecord> _records = new();

    public void Write(WalRecord record)
    {
        // round-trip through JSON to mimic a real on-disk write
        var json = JsonSerializer.Serialize(record, Serialization.Json);
        var clone = JsonSerializer.Deserialize<WalRecord>(json, Serialization.Json)!;
        lock (_lock) _records.Add(clone);
    }

    public IReadOnlyList<WalRecord> Replay()
    {
        lock (_lock) return _records.ToList();
    }

    public void Dispose() { }
}
