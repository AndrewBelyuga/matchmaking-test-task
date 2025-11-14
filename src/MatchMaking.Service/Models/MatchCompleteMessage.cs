namespace MatchMaking.Service.Models;

public sealed record MatchCompleteMessage(string MatchId, string[] UserIds);
