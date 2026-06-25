using System.Text;
using System.Text.Json;
using LedgerNet.Common;
using Npgsql;

namespace LedgerNet.TwoPhase;

public enum Outcome { Commit, Abort }

// The coordinator's durable record. Started is written before phase 1; Decided
// is written before phase 2 — the classic 2PC durability point that makes the
// global decision recoverable across a coordinator crash. Settled marks the
// transaction fully acknowledged so recovery can skip it.
public enum JournalKind { Started, Decided, Settled }

public sealed record JournalEntry
{
    public JournalKind Kind { get; init; }
    public string TxId { get; init; } = "";
    public Outcome Outcome { get; init; }
    public List<string> Branches { get; init; } = new();
}

public interface IDecisionJournal : IDisposable
{
    void Append(JournalEntry entry);
    IReadOnlyList<JournalEntry> ReadAll();
}

public sealed class FileDecisionJournal : IDecisionJournal
{
    private readonly object _lock = new();
    private readonly FileStream _fs;

    public FileDecisionJournal(string path)
    {
        var dir = Path.GetDirectoryName(Path.GetFullPath(path));
        if (!string.IsNullOrEmpty(dir)) Directory.CreateDirectory(dir);
        _fs = new FileStream(path, FileMode.OpenOrCreate, FileAccess.ReadWrite, FileShare.Read);
        _fs.Seek(0, SeekOrigin.End);
    }

    public void Append(JournalEntry entry)
    {
        var bytes = Encoding.UTF8.GetBytes(JsonSerializer.Serialize(entry, Serialization.Json) + "\n");
        lock (_lock)
        {
            _fs.Write(bytes, 0, bytes.Length);
            _fs.Flush(flushToDisk: true);
        }
    }

    public IReadOnlyList<JournalEntry> ReadAll()
    {
        lock (_lock)
        {
            var list = new List<JournalEntry>();
            var save = _fs.Position;
            _fs.Seek(0, SeekOrigin.Begin);
            using var reader = new StreamReader(_fs, Encoding.UTF8, false, 1 << 16, leaveOpen: true);
            string? line;
            while ((line = reader.ReadLine()) != null)
            {
                if (string.IsNullOrWhiteSpace(line)) continue;
                var e = JsonSerializer.Deserialize<JournalEntry>(line, Serialization.Json);
                if (e != null) list.Add(e);
            }
            _fs.Seek(save, SeekOrigin.Begin);
            return list;
        }
    }

    public void Dispose() => _fs.Dispose();
}

// Durable PostgreSQL-backed coordinator journal. Rows are tagged with the
// coordinator's `coordinator` key, so on restart RecoverAsync re-reads exactly
// this coordinator's Started/Decided/Settled entries and re-drives any decided
// but unsettled transaction. PostgreSQL fsyncs each INSERT, so the decision is
// durable before phase 2 — the 2PC recovery point — just like FileDecisionJournal.
public sealed class PostgresDecisionJournal : IDecisionJournal
{
    private readonly object _lock = new();
    private readonly NpgsqlConnection _conn;
    private readonly string _coordinator;

    public PostgresDecisionJournal(string connectionString, string coordinator)
    {
        _coordinator = coordinator;
        _conn = new NpgsqlConnection(connectionString);
        _conn.Open();
        // Schema is owned by the database (db/init.sql), not created here.
    }

    public void Append(JournalEntry entry)
    {
        var json = JsonSerializer.Serialize(entry, Serialization.Json);
        lock (_lock)
        {
            using var cmd = _conn.CreateCommand();
            cmd.CommandText = "INSERT INTO decision_entry (coordinator, payload) VALUES (@c, @p)";
            cmd.Parameters.AddWithValue("c", _coordinator);
            cmd.Parameters.AddWithValue("p", json);
            cmd.ExecuteNonQuery();
        }
    }

    public IReadOnlyList<JournalEntry> ReadAll()
    {
        lock (_lock)
        {
            var list = new List<JournalEntry>();
            using var cmd = _conn.CreateCommand();
            cmd.CommandText = "SELECT payload FROM decision_entry WHERE coordinator = @c ORDER BY seq";
            cmd.Parameters.AddWithValue("c", _coordinator);
            using var reader = cmd.ExecuteReader();
            while (reader.Read())
            {
                var e = JsonSerializer.Deserialize<JournalEntry>(reader.GetString(0), Serialization.Json);
                if (e != null) list.Add(e);
            }
            return list;
        }
    }

    public void Dispose() => _conn.Dispose();
}

public sealed class MemoryDecisionJournal : IDecisionJournal
{
    private readonly object _lock = new();
    private readonly List<JournalEntry> _entries = new();

    public void Append(JournalEntry entry) { lock (_lock) _entries.Add(entry); }
    public IReadOnlyList<JournalEntry> ReadAll() { lock (_lock) return _entries.ToList(); }
    public void Dispose() { }
}
