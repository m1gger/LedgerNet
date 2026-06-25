using LedgerNet.Ledger;
using LedgerNet.Sim;
using LedgerNet.TwoPhase;

namespace LedgerNet.Tests;

// End-to-end resilience: a 5-node branch keeps processing through the loss of
// its leader and then a second node, never creates or destroys money, and a
// crashed node recovers its state from its log. Plus money conservation across
// a 2PC transfer.
public class FaultToleranceTests
{
    [Fact]
    public async Task Branch_keeps_serving_through_failures_and_conserves_money()
    {
        var br = new SimBranch("BR", 5);
        await br.SubmitAsync(new OpenAccount { AccountId = "pool", Balance = 500 });
        await br.SubmitAsync(new OpenAccount { AccountId = "a", Balance = 0 });

        for (var i = 0; i < 20; i++)
            await br.SubmitAsync(new ClaimBonus { PoolAccountId = "pool", ToAccountId = "a", Amount = 10 });
        br.Pump();
        Assert.Equal(500, br.Ledger(0).TotalBalance());
        Assert.Equal(300, TestKit.Balance(br.Ledger(0), "pool"));

        // leader crashes; a new leader keeps serving
        br.Crash(0);
        for (var i = 0; i < 10; i++)
            await br.SubmitAsync(new ClaimBonus { PoolAccountId = "pool", ToAccountId = "a", Amount = 10 });
        br.Pump();

        var ref1 = TestKit.SnapshotJson(br.Ledger(1));
        Assert.Equal(ref1, TestKit.SnapshotJson(br.Ledger(2)));
        Assert.Equal(ref1, TestKit.SnapshotJson(br.Ledger(3)));
        Assert.Equal(ref1, TestKit.SnapshotJson(br.Ledger(4)));
        Assert.Equal(500, br.Ledger(1).TotalBalance());
        Assert.Equal(200, TestKit.Balance(br.Ledger(1), "pool"));

        // a second node crashes; 3 of 5 remain -> still a quorum
        br.Crash(1);
        for (var i = 0; i < 5; i++)
            await br.SubmitAsync(new ClaimBonus { PoolAccountId = "pool", ToAccountId = "a", Amount = 10 });
        br.Pump();
        Assert.Equal(500, br.Ledger(2).TotalBalance());            // money conserved throughout
        Assert.Equal(150, TestKit.Balance(br.Ledger(2), "pool"));
        Assert.Equal(350, TestKit.Balance(br.Ledger(2), "a"));

        // the first crashed node restarts and recovers its pre-crash state
        br.Restart(0);
        Assert.Equal(500, br.Ledger(0).TotalBalance());
        Assert.Equal(300, TestKit.Balance(br.Ledger(0), "pool")); // state as of its crash (20 claims)
    }

    [Fact]
    public async Task Cross_branch_transfer_conserves_total_money()
    {
        var a = new SimBranch("A", 3);
        var b = new SimBranch("B", 3);
        await a.SubmitAsync(new OpenAccount { AccountId = "src", Balance = 100 });
        await b.SubmitAsync(new OpenAccount { AccountId = "dst", Balance = 100 });

        var before = a.Ledger(0).TotalBalance() + b.Ledger(0).TotalBalance();

        var coord = new TransferCoordinator(new MemoryDecisionJournal());
        await coord.RunAsync("t1", new[]
        {
            new TransferCoordinator.Leg(a, new List<LedgerEntry> { new("src", -60) }),
            new TransferCoordinator.Leg(b, new List<LedgerEntry> { new("dst", +60) }),
        });
        a.Pump(); b.Pump();

        var after = a.Ledger(0).TotalBalance() + b.Ledger(0).TotalBalance();
        Assert.Equal(before, after);
        Assert.Equal(40, TestKit.Balance(a.Ledger(0), "src"));
        Assert.Equal(160, TestKit.Balance(b.Ledger(0), "dst"));
    }
}
