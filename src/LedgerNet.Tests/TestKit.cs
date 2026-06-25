using System.Text.Json;
using LedgerNet.Common;
using LedgerNet.Ledger;

namespace LedgerNet.Tests;

internal static class TestKit
{
    public static string SnapshotJson(LedgerStateMachine sm)
        => JsonSerializer.Serialize(sm.Snapshot(), Serialization.Json);

    public static long Balance(LedgerStateMachine sm, string account)
        => sm.Account(account)?.Balance ?? long.MinValue;

    public static long Available(LedgerStateMachine sm, string account)
        => sm.Account(account)?.Available ?? long.MinValue;
}
