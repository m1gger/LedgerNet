using System.Text.Json.Serialization;
using LedgerNet.Consensus;
using LedgerNet.Ledger;

namespace LedgerNet.Net;

// Every message on a TCP link is an Envelope, framed by WireCodec. Three
// conversations share the framing:
//   * directory <-> branch/teller (enroll / list)
//   * branch peer <-> branch peer (ConsensusFrame carries Paxos traffic)
//   * teller <-> branch leader     (account ops + 2PC steps)
[JsonPolymorphic(TypeDiscriminatorPropertyName = "t")]
// directory
[JsonDerivedType(typeof(EnrollBranch), "enroll_branch")]
[JsonDerivedType(typeof(DropBranch), "drop_branch")]
[JsonDerivedType(typeof(EnrollClient), "enroll_client")]
[JsonDerivedType(typeof(Ack), "ack")]
[JsonDerivedType(typeof(ListBranches), "list_branches")]
[JsonDerivedType(typeof(BranchCatalog), "branch_catalog")]
[JsonDerivedType(typeof(BranchPing), "branch_ping")]
// peer
[JsonDerivedType(typeof(ConsensusFrame), "consensus")]
// teller
[JsonDerivedType(typeof(WhoLeads), "who_leads")]
[JsonDerivedType(typeof(LeaderReply), "leader")]
[JsonDerivedType(typeof(OpenReq), "open_req")]
[JsonDerivedType(typeof(DepositReq), "deposit_req")]
[JsonDerivedType(typeof(WithdrawReq), "withdraw_req")]
[JsonDerivedType(typeof(ClaimReq), "claim_req")]
[JsonDerivedType(typeof(BalanceReq), "balance_req")]
[JsonDerivedType(typeof(AccountsReply), "accounts_reply")]
[JsonDerivedType(typeof(MoneyReply), "money_reply")]
[JsonDerivedType(typeof(AckReply), "ack_reply")]
[JsonDerivedType(typeof(VoteReq), "vote_req")]
[JsonDerivedType(typeof(VoteReply), "vote_reply")]
[JsonDerivedType(typeof(CommitReq), "commit_req")]
[JsonDerivedType(typeof(AbortReq), "abort_req")]
[JsonDerivedType(typeof(SettleReply), "settle_reply")]
[JsonDerivedType(typeof(Fault), "fault")]
public abstract record Envelope;

// ---- directory ----
public sealed record NodeAddr(string BranchId, int NodeId, string Host, int Port);
public sealed record EnrollBranch(string BranchId, int NodeId, string Host, int Port) : Envelope;
public sealed record DropBranch(string BranchId, int NodeId) : Envelope;
public sealed record EnrollClient(string ClientId) : Envelope;
public sealed record Ack(bool Ok, string? Message) : Envelope;
public sealed record ListBranches : Envelope;
public sealed record BranchInfo(string BranchId, List<NodeAddr> Nodes);
public sealed record BranchCatalog(List<BranchInfo> Branches) : Envelope;
public sealed record BranchPing(string BranchId, int NodeId) : Envelope;

// ---- peer ----
public sealed record ConsensusFrame(ConsensusMessage Message) : Envelope;

// ---- teller ----
public sealed record WhoLeads : Envelope;
public sealed record LeaderReply(int NodeId, string? Host, int Port, bool Known) : Envelope;

public sealed record OpenReq(string AccountId, long Balance) : Envelope;
public sealed record DepositReq(string AccountId, long Amount) : Envelope;
public sealed record WithdrawReq(string AccountId, long Amount) : Envelope;
public sealed record ClaimReq(string PoolAccountId, string ToAccountId, long Amount) : Envelope;
public sealed record BalanceReq(string? AccountId) : Envelope;
public sealed record AccountsReply(List<AccountView> Accounts) : Envelope;
public sealed record MoneyReply(bool Ok, long Balance, string? Reason, LeaderReply? Redirect) : Envelope;
public sealed record AckReply(bool Ok, string? Reason, LeaderReply? Redirect) : Envelope;

public sealed record VoteReq(string TxId, List<LedgerEntry> Entries) : Envelope;
public sealed record VoteReply(bool Yes, string? Reason, LeaderReply? Redirect) : Envelope;
public sealed record CommitReq(string TxId) : Envelope;
public sealed record AbortReq(string TxId) : Envelope;
public sealed record SettleReply(bool Ok, string? Reason, LeaderReply? Redirect) : Envelope;

public sealed record Fault(string Message) : Envelope;
