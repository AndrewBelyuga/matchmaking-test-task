using StackExchange.Redis;
using System.Text.Json;
using MatchMaking.Service.Models;

namespace MatchMaking.Service.Redis;

public interface IMatchRepository
{
    Task<bool> IsRequestAllowedAsync(string userId, TimeSpan minInterval, CancellationToken ct);
    Task StoreMatchAsync(MatchCompleteMessage match, CancellationToken ct);
    Task<MatchCompleteMessage?> GetLastMatchForUserAsync(string userId, CancellationToken ct);
}

public sealed class RedisMatchRepository : IMatchRepository
{
    private readonly IDatabase _db;
    private readonly ILogger<RedisMatchRepository> _logger;

    public RedisMatchRepository(IConnectionMultiplexer mux, ILogger<RedisMatchRepository> logger)
    {
        _db = mux.GetDatabase();
        _logger = logger;
    }

    private static string LastRequestKey(string userId) => $"user:last-request:{userId}";
    private static string LastMatchKey(string userId) => $"user:last-match:{userId}";
    private static string MatchKey(string matchId) => $"match:{matchId}";

    public async Task<bool> IsRequestAllowedAsync(string userId, TimeSpan minInterval, CancellationToken ct)
    {
        var key = LastRequestKey(userId);
        var nowTicks = DateTimeOffset.UtcNow.ToUnixTimeMilliseconds();

        var last = await _db.StringGetAsync(key);
        if (last.HasValue && long.TryParse(last!, out var lastMs))
        {
            var delta = nowTicks - lastMs;
            if (delta < minInterval.TotalMilliseconds)
            {
                _logger.LogWarning("Rate limit exceeded for user {UserId}: {Delta}ms < {Min}ms",
                    userId, delta, minInterval.TotalMilliseconds);
                return false;
            }
        }

        await _db.StringSetAsync(key, nowTicks.ToString());
        return true;
    }

    public async Task StoreMatchAsync(MatchCompleteMessage match, CancellationToken ct)
    {
        var json = JsonSerializer.Serialize(match);
        await _db.StringSetAsync(MatchKey(match.MatchId), json);

        var tasks = match.UserIds.Select(userId =>
            _db.StringSetAsync(LastMatchKey(userId), match.MatchId));

        await Task.WhenAll(tasks);
        _logger.LogInformation("Stored match {MatchId} for users {@Users}", match.MatchId, match.UserIds);
    }

    public async Task<MatchCompleteMessage?> GetLastMatchForUserAsync(string userId, CancellationToken ct)
    {
        var matchIdValue = await _db.StringGetAsync(LastMatchKey(userId));
        if (!matchIdValue.HasValue)
        {
            return null;
        }

        var matchJson = await _db.StringGetAsync(MatchKey(matchIdValue!));
        if (!matchJson.HasValue)
        {
            return null;
        }

        return JsonSerializer.Deserialize<MatchCompleteMessage>(matchJson!);
    }
}
