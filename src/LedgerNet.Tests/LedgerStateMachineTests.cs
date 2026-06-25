using LedgerNet.Ledger;

namespace LedgerNet.Tests;

public class LedgerStateMachineTests
{
    private static LedgerStateMachine WithAccount(string id, long balance)
    {
        var sm = new LedgerStateMachine();
        sm.Execute(1, new OpenAccount { AccountId = id, Balance = balance });
        return sm;
    }

    [Fact]
    public void Deposit_and_withdraw_update_balance()
    {
        var sm = WithAccount("a", 100);
        var d = (MoneyResult)sm.Execute(2, new Deposit { AccountId = "a", Amount = 50 })!;
        Assert.True(d.Ok);
        Assert.Equal(150, d.Balance);

        var w = (MoneyResult)sm.Execute(3, new Withdraw { AccountId = "a", Amount = 60 })!;
        Assert.True(w.Ok);
        Assert.Equal(90, w.Balance);
    }

    [Fact]
    public void Withdraw_never_overdraws()
    {
        var sm = WithAccount("a", 100);
        var w = (MoneyResult)sm.Execute(2, new Withdraw { AccountId = "a", Amount = 150 })!;
        Assert.False(w.Ok);
        Assert.Equal(100, TestKit.Balance(sm, "a"));
    }

    [Fact]
    public void Execute_is_idempotent_by_operation_id()
    {
        var sm = WithAccount("a", 100);
        var cmd = new Withdraw { OperationId = "X", AccountId = "a", Amount = 40 };
        var r1 = (MoneyResult)sm.Execute(2, cmd)!;
        var r2 = (MoneyResult)sm.Execute(3, cmd)!; // re-applied at a different index
        Assert.True(r1.Ok);
        Assert.Equal(r1.Balance, r2.Balance);
        Assert.Equal(60, TestKit.Balance(sm, "a")); // withdrawn only once
    }

    [Fact]
    public void Bonus_pool_can_be_claimed_only_while_funds_remain()
    {
        var sm = new LedgerStateMachine();
        sm.Execute(1, new OpenAccount { AccountId = "POOL", Balance = 25 });
        sm.Execute(2, new OpenAccount { AccountId = "x", Balance = 0 });

        int ok = 0, fail = 0;
        for (var i = 0; i < 5; i++) // 5 claims of 10 against a pool of 25 -> only 2 succeed
        {
            var r = (MoneyResult)sm.Execute(3 + i, new ClaimBonus { PoolAccountId = "POOL", ToAccountId = "x", Amount = 10 })!;
            if (r.Ok) ok++; else fail++;
        }
        Assert.Equal(2, ok);
        Assert.Equal(3, fail);
        Assert.Equal(5, TestKit.Balance(sm, "POOL")); // 25 - 2*10
        Assert.Equal(20, TestKit.Balance(sm, "x"));
    }

    [Fact]
    public void Prepare_holds_funds_then_commit_applies_entries()
    {
        var sm = new LedgerStateMachine();
        sm.Execute(1, new OpenAccount { AccountId = "src", Balance = 100 });
        sm.Execute(2, new OpenAccount { AccountId = "dst", Balance = 0 });

        var vote = (VoteResult)sm.Execute(3, new PrepareLeg
        {
            TxId = "t1",
            Entries = new List<LedgerEntry> { new("src", -40), new("dst", +40) },
        })!;
        Assert.True(vote.Yes);
        Assert.Equal(60, TestKit.Available(sm, "src")); // 40 held
        Assert.Equal(100, TestKit.Balance(sm, "src"));  // balance not moved yet

        sm.Execute(4, new CommitLeg { TxId = "t1" });
        Assert.Equal(60, TestKit.Balance(sm, "src"));
        Assert.Equal(40, TestKit.Balance(sm, "dst"));
        Assert.Equal(60, TestKit.Available(sm, "src")); // hold released into the debit
    }

    [Fact]
    public void Prepare_votes_no_on_insufficient_funds_and_holds_nothing()
    {
        var sm = new LedgerStateMachine();
        sm.Execute(1, new OpenAccount { AccountId = "src", Balance = 30 });
        var vote = (VoteResult)sm.Execute(2, new PrepareLeg
        {
            TxId = "t1",
            Entries = new List<LedgerEntry> { new("src", -40) },
        })!;
        Assert.False(vote.Yes);
        Assert.Equal(30, TestKit.Available(sm, "src")); // nothing held
    }

    [Fact]
    public void Abort_releases_holds()
    {
        var sm = new LedgerStateMachine();
        sm.Execute(1, new OpenAccount { AccountId = "src", Balance = 100 });
        sm.Execute(2, new PrepareLeg { TxId = "t1", Entries = new List<LedgerEntry> { new("src", -40) } });
        Assert.Equal(60, TestKit.Available(sm, "src"));

        sm.Execute(3, new AbortLeg { TxId = "t1" });
        Assert.Equal(100, TestKit.Available(sm, "src"));
        Assert.Equal(100, TestKit.Balance(sm, "src"));
    }

    [Fact]
    public void Held_funds_cannot_be_withdrawn()
    {
        var sm = new LedgerStateMachine();
        sm.Execute(1, new OpenAccount { AccountId = "src", Balance = 100 });
        sm.Execute(2, new PrepareLeg { TxId = "t1", Entries = new List<LedgerEntry> { new("src", -80) } });
        var w = (MoneyResult)sm.Execute(3, new Withdraw { AccountId = "src", Amount = 50 })!;
        Assert.False(w.Ok); // only 20 available
    }
}
