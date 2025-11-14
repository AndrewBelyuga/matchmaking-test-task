using Confluent.Kafka;
using System.Text.Json;
using MatchMaking.Service.Models;
using MatchMaking.Service.Redis;

namespace MatchMaking.Service.Kafka;

public sealed class MatchCompleteConsumer : BackgroundService
{
    private readonly ILogger<MatchCompleteConsumer> _logger;
    private readonly IMatchRepository _repository;
    private readonly IConsumer<string, string> _consumer;
    private readonly string _topic;

    public MatchCompleteConsumer(IConfiguration config,
                                 ILogger<MatchCompleteConsumer> logger,
                                 IMatchRepository repository)
    {
        _logger = logger;
        _repository = repository;

        var kafkaSection = config.GetSection("Kafka");
        var bootstrapServers = kafkaSection["BootstrapServers"] ?? "kafka:9092";
        _topic = kafkaSection["CompleteTopic"] ?? "matchmaking.complete";
        var groupId = kafkaSection["CompleteGroupId"] ?? "matchmaking-service-complete";

        var consumerConfig = new ConsumerConfig
        {
            BootstrapServers = bootstrapServers,
            GroupId = groupId,
            AutoOffsetReset = AutoOffsetReset.Earliest
        };

        _consumer = new ConsumerBuilder<string, string>(consumerConfig).Build();
    }

    protected override Task ExecuteAsync(CancellationToken stoppingToken)
    {
        return Task.Run(() => RunConsumerLoop(stoppingToken), stoppingToken);
    }

    private void RunConsumerLoop(CancellationToken ct)
    {
        _consumer.Subscribe(_topic);
        _logger.LogInformation("MatchCompleteConsumer subscribed to {Topic}", _topic);

        try
        {
            while (!ct.IsCancellationRequested)
            {
                try
                {
                    var result = _consumer.Consume(ct);
                    if (result is null)
                        continue;

                    var msg = JsonSerializer.Deserialize<MatchCompleteMessage>(result.Message.Value);
                    if (msg is null)
                    {
                        _logger.LogWarning("Received null or invalid match complete message");
                        continue;
                    }

                    _repository.StoreMatchAsync(msg, ct).GetAwaiter().GetResult();
                    _logger.LogInformation("Processed match complete message {MatchId}", msg.MatchId);
                }
                catch (OperationCanceledException)
                {
                    break;
                }
                catch (Exception ex)
                {
                    _logger.LogError(ex, "Error while consuming match complete messages");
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
