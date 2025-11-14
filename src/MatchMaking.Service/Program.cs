using MatchMaking.Service.Kafka;
using MatchMaking.Service.Models;
using MatchMaking.Service.Redis;
using StackExchange.Redis;

var builder = WebApplication.CreateBuilder(args);

builder.Logging.ClearProviders();
builder.Logging.AddConsole();

var redisConnectionString = builder.Configuration.GetConnectionString("Redis") ?? "redis:6379";
builder.Services.AddSingleton<IConnectionMultiplexer>(_ =>
    ConnectionMultiplexer.Connect(redisConnectionString));
builder.Services.AddSingleton<IMatchRepository, RedisMatchRepository>();

builder.Services.AddSingleton<IKafkaProducerService, KafkaProducerService>();
builder.Services.AddHostedService<MatchCompleteConsumer>();

var app = builder.Build();

app.MapPost("/match/search", async (
    string userId,
    IMatchRepository repo,
    IKafkaProducerService producer,
    ILoggerFactory loggerFactory,
    CancellationToken ct) =>
{
    var logger = loggerFactory.CreateLogger("MatchSearch");
    if (string.IsNullOrWhiteSpace(userId))
    {
        return Results.BadRequest("userId is required");
    }

    var allowed = await repo.IsRequestAllowedAsync(userId, TimeSpan.FromMilliseconds(100), ct);
    if (!allowed)
    {
        return Results.BadRequest("Too many requests");
    }

    var msg = new MatchSearchRequestMessage(userId);
    await producer.PublishMatchSearchRequestAsync(msg, ct);

    logger.LogInformation("Accepted match search request for user {UserId}", userId);
    return Results.NoContent();
});

app.MapGet("/match", async (
    string userId,
    IMatchRepository repo,
    ILoggerFactory loggerFactory,
    CancellationToken ct) =>
{
    var logger = loggerFactory.CreateLogger("GetMatch");
    if (string.IsNullOrWhiteSpace(userId))
    {
        return Results.BadRequest("userId is required");
    }

    var match = await repo.GetLastMatchForUserAsync(userId, ct);
    if (match is null)
    {
        logger.LogInformation("No match found for user {UserId}", userId);
        return Results.NotFound();
    }

    var response = new
    {
        matchId = match.MatchId,
        userIds = match.UserIds
    };

    logger.LogInformation("Returned match {MatchId} for user {UserId}", match.MatchId, userId);
    return Results.Ok(response);
});

app.Run();
