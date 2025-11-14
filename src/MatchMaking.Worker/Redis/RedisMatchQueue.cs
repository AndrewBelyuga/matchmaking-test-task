using StackExchange.Redis;

namespace MatchMaking.Worker.Redis;

public interface IMatchQueue
{
    Task EnqueueUserAsync(string userId, CancellationToken ct);
    Task<string[]?> TryDequeueMatchAsync(int usersPerMatch, CancellationToken ct);
}

public sealed class RedisMatchQueue : IMatchQueue
{
    private readonly IDatabase _db;
    private const string QueueKey = "matchmaking:queue";
    private const string LockKey = "matchmaking:lock";

    public RedisMatchQueue(IConnectionMultiplexer mux)
    {
        _db = mux.GetDatabase();
    }

    public async Task EnqueueUserAsync(string userId, CancellationToken ct)
    {
        await _db.ListRightPushAsync(QueueKey, userId);
    }

    public async Task<string[]?> TryDequeueMatchAsync(int usersPerMatch, CancellationToken ct)
    {
        var lockToken = Guid.NewGuid().ToString();
        if (!await _db.StringSetAsync(LockKey, lockToken, TimeSpan.FromSeconds(5), When.NotExists))
        {
            return null;
        }

        try
        {
            var length = await _db.ListLengthAsync(QueueKey);
            if (length < usersPerMatch)
            {
                return null;
            }

            var users = new List<string>(usersPerMatch);
            for (var i = 0; i < usersPerMatch; i++)
            {
                var val = await _db.ListLeftPopAsync(QueueKey);
                if (val.HasValue)
                {
                    users.Add(val!);
                }
            }

            return users.Count == usersPerMatch ? users.ToArray() : null;
        }
        finally
        {
            var current = await _db.StringGetAsync(LockKey);
            if (current == lockToken)
            {
                await _db.KeyDeleteAsync(LockKey);
            }
        }
    }
}
