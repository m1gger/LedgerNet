namespace LedgerNet.Common;

// Tiny thread-safe logger shared by all console processes. Optionally mirrors
// to a file so a crashed/restarted branch leaves an inspectable trail.
public sealed class Log : IDisposable
{
    private readonly object _lock = new();
    private readonly string _name;
    private readonly StreamWriter? _sink;

    public Log(string name, string? file = null)
    {
        _name = name;
        if (!string.IsNullOrWhiteSpace(file))
        {
            var dir = Path.GetDirectoryName(Path.GetFullPath(file));
            if (!string.IsNullOrEmpty(dir)) Directory.CreateDirectory(dir);
            _sink = new StreamWriter(new FileStream(file, FileMode.Append, FileAccess.Write, FileShare.Read))
            {
                AutoFlush = true,
            };
        }
    }

    public void Info(string text) => Emit("INFO", text);
    public void Warn(string text) => Emit("WARN", text);
    public void Error(string text) => Emit("ERR ", text);

    private void Emit(string level, string text)
    {
        var line = $"{DateTime.Now:HH:mm:ss.fff} {level} [{_name}] {text}";
        lock (_lock)
        {
            Console.WriteLine(line);
            _sink?.WriteLine(line);
        }
    }

    public void Dispose() => _sink?.Dispose();
}
