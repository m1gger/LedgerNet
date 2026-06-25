using LedgerNet.Common;
using LedgerNet.Consensus;
using LedgerNet.Ledger;
using LedgerNet.Net;

namespace LedgerNet.Tests;

public class WireCodecTests
{
    private static T RoundTrip<T>(T message)
    {
        var framed = WireCodec.Frame(message, Serialization.Json);
        return WireCodec.Unframe<T>(framed.AsSpan(4), Serialization.Json); // skip 4-byte length
    }

    [Fact]
    public void Envelope_with_nested_consensus_and_command_round_trips()
    {
        Envelope msg = new ConsensusFrame(new Accept
        {
            Sender = 2,
            Round = new Round(3, 2),
            Index = 7,
            Value = new Deposit { OperationId = "op-1", AccountId = "BR-acc0", Amount = 250 },
        });

        var back = RoundTrip(msg);
        var frame = Assert.IsType<ConsensusFrame>(back);
        var accept = Assert.IsType<Accept>(frame.Message);
        Assert.Equal(new Round(3, 2), accept.Round);
        Assert.Equal(7, accept.Index);
        var dep = Assert.IsType<Deposit>(accept.Value);
        Assert.Equal("BR-acc0", dep.AccountId);
        Assert.Equal(250, dep.Amount);
    }

    [Fact]
    public void Transfer_leg_command_round_trips()
    {
        Command cmd = new PrepareLeg
        {
            OperationId = "p1",
            TxId = "tx9",
            Entries = new List<LedgerEntry> { new("A-acc0", -100), new("B-acc0", +100) },
        };
        var back = Assert.IsType<PrepareLeg>(RoundTrip(cmd));
        Assert.Equal("tx9", back.TxId);
        Assert.Equal(2, back.Entries.Count);
        Assert.Equal(-100, back.Entries[0].Delta);
    }

    [Fact]
    public void Wal_record_round_trips()
    {
        WalRecord rec = new AcceptRec
        {
            Index = 4,
            Round = new Round(1, 0),
            Value = new ClaimBonus { OperationId = "c1", PoolAccountId = "BR-POOL", ToAccountId = "BR-acc1", Amount = 10 },
        };
        var back = Assert.IsType<AcceptRec>(RoundTrip(rec));
        var claim = Assert.IsType<ClaimBonus>(back.Value);
        Assert.Equal("BR-POOL", claim.PoolAccountId);
        Assert.Equal(10, claim.Amount);
    }

    [Fact]
    public void Branch_catalog_round_trips()
    {
        Envelope msg = new BranchCatalog(new List<BranchInfo>
        {
            new("BR", new List<NodeAddr> { new("BR", 0, "127.0.0.1", 7000), new("BR", 1, "127.0.0.1", 7001) }),
        });
        var back = Assert.IsType<BranchCatalog>(RoundTrip(msg));
        Assert.Single(back.Branches);
        Assert.Equal(2, back.Branches[0].Nodes.Count);
    }
}
