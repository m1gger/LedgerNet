namespace LedgerNet.Consensus;

// A Paxos proposal number ("ballot"). Totally ordered by (Seq, Server); the
// Server tiebreak makes every round globally unique, so two branches can never
// mint the same round. Zero is the "nothing yet" sentinel — real rounds always
// have Seq >= 1.
public readonly record struct Round(long Seq, int Server) : IComparable<Round>
{
    public static readonly Round Zero = new(0, 0);

    public bool IsZero => Seq == 0 && Server == 0;

    public int CompareTo(Round other)
    {
        var c = Seq.CompareTo(other.Seq);
        return c != 0 ? c : Server.CompareTo(other.Server);
    }

    public static bool operator <(Round a, Round b) => a.CompareTo(b) < 0;
    public static bool operator >(Round a, Round b) => a.CompareTo(b) > 0;
    public static bool operator <=(Round a, Round b) => a.CompareTo(b) <= 0;
    public static bool operator >=(Round a, Round b) => a.CompareTo(b) >= 0;

    public override string ToString() => $"r{Seq}.{Server}";
}
