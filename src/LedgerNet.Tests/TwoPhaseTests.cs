using LedgerNet.Ledger;
using LedgerNet.Sim;
using LedgerNet.TwoPhase;

namespace LedgerNet.Tests;

public class TwoPhaseTests
{
    private static TransferCoordinator.Leg Leg(SimBranch b, string account, long delta)
        => new(b, new List<LedgerEntry> { new(account, delta) });

    [Fact]
    public async Task All_yes_commits_the_transfer_everywhere()
    {
        var a = new SimBranch("A", 3);
        var b = new SimBranch("B", 3);
        await a.SubmitAsync(new OpenAccount { AccountId = "src", Balance = 100 });
        await b.SubmitAsync(new OpenAccount { AccountId = "dst", Balance = 0 });

        var coord = new TransferCoordinator(new MemoryDecisionJournal());
        var outcome = await coord.RunAsync("t1", new[] { Leg(a, "src", -40), Leg(b, "dst", +40) });

        Assert.Equal(Outcome.Commit, outcome);
        a.Pump(); b.Pump();
        Assert.Equal(60, TestKit.Balance(a.Ledger(0), "src"));
        Assert.Equal(40, TestKit.Balance(b.Ledger(0), "dst"));
    }

    [Fact]
    public async Task One_no_aborts_and_releases_the_other_branch_hold()
    {
        var a = new SimBranch("A", 3);
        var b = new SimBranch("B", 3);
        await a.SubmitAsync(new OpenAccount { AccountId = "src", Balance = 100 });
        // dst is NOT opened in B -> B will vote NO on the credit entry

        var coord = new TransferCoordinator(new MemoryDecisionJournal());
        var outcome = await coord.RunAsync("t2", new[] { Leg(a, "src", -40), Leg(b, "dst", +40) });

        Assert.Equal(Outcome.Abort, outcome);
        a.Pump(); b.Pump();
        Assert.Equal(100, TestKit.Balance(a.Ledger(0), "src"));   // unchanged
        Assert.Equal(100, TestKit.Available(a.Ledger(0), "src")); // 40 hold released
    }

    [Fact]
    public async Task Participant_survives_leader_crash_between_vote_and_commit()
    {
        var a = new SimBranch("A", 3);
        await a.SubmitAsync(new OpenAccount { AccountId = "src", Balance = 100 });

        IResourceManager rm = a;
        Assert.True(await rm.VoteAsync("t3", new List<LedgerEntry> { new("src", -40) }, default));

        a.Crash(0); // the leader that held the funds dies
        await rm.CommitAsync("t3", default);
        a.Pump();

        Assert.Equal(60, TestKit.Balance(a.Ledger(1), "src"));
        Assert.Equal(60, TestKit.Balance(a.Ledger(2), "src"));
    }

    [Fact]
    public async Task Coordinator_recovers_an_in_doubt_decision_from_its_journal()
    {
        var a = new SimBranch("A", 1);
        var b = new SimBranch("B", 1);
        await a.SubmitAsync(new OpenAccount { AccountId = "src", Balance = 100 });
        await b.SubmitAsync(new OpenAccount { AccountId = "dst", Balance = 0 });

        // phase 1 done (funds held), decision journaled, but the coordinator
        // crashed before phase 2 reached the branches.
        IResourceManager ra = a, rb = b;
        await ra.VoteAsync("t4", new List<LedgerEntry> { new("src", -40) }, default);
        await rb.VoteAsync("t4", new List<LedgerEntry> { new("dst", +40) }, default);

        var journal = new MemoryDecisionJournal();
        journal.Append(new JournalEntry { Kind = JournalKind.Started, TxId = "t4", Branches = new() { "A", "B" } });
        journal.Append(new JournalEntry { Kind = JournalKind.Decided, TxId = "t4", Outcome = Outcome.Commit, Branches = new() { "A", "B" } });

        var recovered = new TransferCoordinator(journal);
        await recovered.RecoverAsync(id => id switch { "A" => a, "B" => b, _ => (IResourceManager?)null });

        a.Pump(); b.Pump();
        Assert.Equal(60, TestKit.Balance(a.Ledger(0), "src"));
        Assert.Equal(40, TestKit.Balance(b.Ledger(0), "dst"));
    }
}
