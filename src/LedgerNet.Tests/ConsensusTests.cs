using LedgerNet.Ledger;
using LedgerNet.Sim;

namespace LedgerNet.Tests;

// Consensus-level tests over the deterministic in-memory SimBus.
public class ConsensusTests
{
    [Fact]
    public async Task All_replicas_converge()
    {
        var br = new SimBranch("BR", 3);
        await br.SubmitAsync(new OpenAccount { AccountId = "a", Balance = 0 });
        await br.SubmitAsync(new Deposit { AccountId = "a", Amount = 10 });
        await br.SubmitAsync(new Deposit { AccountId = "a", Amount = 30 });
        br.Pump();

        var s0 = TestKit.SnapshotJson(br.Ledger(0));
        Assert.Equal(s0, TestKit.SnapshotJson(br.Ledger(1)));
        Assert.Equal(s0, TestKit.SnapshotJson(br.Ledger(2)));
        Assert.Equal(40, TestKit.Balance(br.Ledger(0), "a"));
    }

    [Fact]
    public async Task Log_applies_in_the_same_order_on_every_replica()
    {
        var br = new SimBranch("BR", 5);
        await br.SubmitAsync(new OpenAccount { AccountId = "a", Balance = 0 });
        for (var i = 0; i < 20; i++)
            await br.SubmitAsync(new Deposit { AccountId = "a", Amount = 5 });
        br.Pump();

        var expected = TestKit.SnapshotJson(br.Ledger(0));
        for (var id = 1; id < 5; id++)
            Assert.Equal(expected, TestKit.SnapshotJson(br.Ledger(id)));
        Assert.Equal(100, TestKit.Balance(br.Ledger(0), "a"));
    }

    [Fact]
    public async Task Leader_failover_preserves_committed_state()
    {
        var br = new SimBranch("BR", 3);
        await br.SubmitAsync(new OpenAccount { AccountId = "a", Balance = 0 });
        await br.SubmitAsync(new Deposit { AccountId = "a", Amount = 70 });

        br.Crash(0); // leader dies
        await br.SubmitAsync(new Deposit { AccountId = "a", Amount = 5 });
        br.Pump();

        foreach (var id in new[] { 1, 2 })
            Assert.Equal(75, TestKit.Balance(br.Ledger(id), "a"));
    }

    [Fact]
    public async Task Crashed_node_recovers_from_its_write_ahead_log()
    {
        var br = new SimBranch("BR", 3);
        await br.SubmitAsync(new OpenAccount { AccountId = "a", Balance = 0 });
        await br.SubmitAsync(new Deposit { AccountId = "a", Amount = 10 });
        await br.SubmitAsync(new Deposit { AccountId = "a", Amount = 20 });
        br.Pump();
        var before = TestKit.SnapshotJson(br.Ledger(1));

        br.Crash(1);
        br.Restart(1); // rebuild from journal only

        Assert.Equal(30, TestKit.Balance(br.Ledger(1), "a"));
        Assert.Equal(before, TestKit.SnapshotJson(br.Ledger(1)));
    }

    [Fact]
    public async Task Progress_continues_while_a_minority_is_down()
    {
        var br = new SimBranch("BR", 5);
        await br.SubmitAsync(new OpenAccount { AccountId = "a", Balance = 0 });
        br.Crash(3);
        br.Crash(4); // 2 of 5 down -> quorum of 3 remains

        await br.SubmitAsync(new Deposit { AccountId = "a", Amount = 15 });
        br.Pump();
        Assert.Equal(15, TestKit.Balance(br.Ledger(0), "a"));
    }

    [Fact]
    public async Task No_progress_without_a_quorum()
    {
        var br = new SimBranch("BR", 5);
        await br.SubmitAsync(new OpenAccount { AccountId = "a", Balance = 0 });
        br.Crash(2);
        br.Crash(3);
        br.Crash(4); // only 2 of 5 reachable -> no quorum

        await Assert.ThrowsAnyAsync<Exception>(
            () => br.SubmitAsync(new Deposit { AccountId = "a", Amount = 15 }));
        Assert.Equal(0, TestKit.Balance(br.Ledger(0), "a"));
    }

    [Fact]
    public async Task Progress_continues_under_a_minority_partition()
    {
        var br = new SimBranch("BR", 5);
        await br.SubmitAsync(new OpenAccount { AccountId = "a", Balance = 0 });
        br.Isolate(3);
        br.Isolate(4); // partition off a minority; majority keeps working

        await br.SubmitAsync(new Deposit { AccountId = "a", Amount = 15 });
        br.Pump();
        Assert.Equal(15, TestKit.Balance(br.Ledger(0), "a"));
    }
}
