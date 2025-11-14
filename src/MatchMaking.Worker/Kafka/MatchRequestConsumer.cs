using Confluent.Kafka;
using System.Text.Json;
using MatchMaking.Worker.Models;
using MatchMaking.Worker.Redis;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.Hosting;

namespace MatchMaking.Worker.Kafka;

public sealed class MatchRequestConsumer : BackgroundService
{
    private readonly ILogger<MatchRequestConsumer> _logger;
    private readonly IMatchQueue _queue;
    private readonly IKafkaProducerService _producer;
    private readonly IConsumer<string, string> _consumer;
    private readonly string _topic;
    private readonly int _usersPerMatch;

    public MatchRequestConsumer(IConfiguration config,
                                ILogger<MatchRequestConsumer> logger,
                                IMatchQueue queue,
                                IKafkaProducerService producer)
    {
        _logger = logger;
        _queue = queue;
        _producer = producer;

        var kafkaSection = config.GetSection("Kafka");
        var bootstrapServers = kafkaSection["BootstrapServers"] ?? "kafka:9092";
        _topic = kafkaSection["RequestTopic"] ?? "matchmaking.request";
        var groupId = kafkaSection["RequestGroupId"] ?? "matchmaking-worker";

        var consumerConfig = new ConsumerConfig
        {
            BootstrapServers = bootstrapServers,
            GroupId = groupId,
            AutoOffsetReset = AutoOffsetReset.Earliest
        };

        _consumer = new ConsumerBuilder<string, string>(consumerConfig).Build();
        _usersPerMatch = config.GetValue("UsersPerMatch", 3);
    }

    protected override Task ExecuteAsync(CancellationToken stoppingToken)
    {
        return Task.Run(() => RunLoop(stoppingToken), stoppingToken);
    }

    private async Task RunLoop(CancellationToken ct)
    {
        _consumer.Subscribe(_topic);
        _logger.LogInformation("MatchRequestConsumer subscribed to {Topic}", _topic);

        try
        {
            while (!ct.IsCancellationRequested)
            {
                try
                {
                    var result = _consumer.Consume(ct);
                    if (result is null)
                        continue;

                    var msg = JsonSerializer.Deserialize<MatchSearchRequestMessage>(result.Message.Value);
                    if (msg is null)
                    {
                        _logger.LogWarning("Received invalid matchmaking request message");
                        continue;
                    }

                    await _queue.EnqueueUserAsync(msg.UserId, ct);
                    _logger.LogInformation("Enqueued user {UserId} for matchmaking", msg.UserId);

                    var users = await _queue.TryDequeueMatchAsync(_usersPerMatch, ct);
                    if (users is { Length: > 0 })
                    {
                        var matchId = Guid.NewGuid().ToString();
                        var complete = new MatchCompleteMessage(matchId, users);
                        await _producer.PublishMatchCompleteAsync(complete, ct);
                        _logger.LogInformation("Completed match {MatchId} with users {@Users}", matchId, users);
                    }
                }
                catch (OperationCanceledException)
                {
                    break;
                }
                catch (Exception ex)
                {
                    _logger.LogError(ex, "Error while consuming matchmaking requests");
                }
            }
        }
        finally
        {
            _consumer.Close();
        }
    }

    public override void Dispose()
    {
        _consumer.Close();
        _consumer.Dispose();
        base.Dispose();
    }
}
