namespace MatchMaking.Worker.Models;

public sealed record MatchCompleteMessage(string MatchId, string[] UserIds);
