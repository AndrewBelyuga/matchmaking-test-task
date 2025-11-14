using Confluent.Kafka;
using System.Text.Json;
using MatchMaking.Worker.Models;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Configuration;

namespace MatchMaking.Worker.Kafka;

public interface IKafkaProducerService
{
    Task PublishMatchCompleteAsync(MatchCompleteMessage message, CancellationToken ct);
}

public sealed class KafkaProducerService : IKafkaProducerService, IAsyncDisposable
{
    private readonly IProducer<string, string> _producer;
    private readonly string _completeTopic;
    private readonly ILogger<KafkaProducerService> _logger;

    public KafkaProducerService(IConfiguration config, ILogger<KafkaProducerService> logger)
    {
        var kafkaSection = config.GetSection("Kafka");
        var bootstrapServers = kafkaSection["BootstrapServers"] ?? "kafka:9092";
        _completeTopic = kafkaSection["CompleteTopic"] ?? "matchmaking.complete";

        var producerConfig = new ProducerConfig
        {
            BootstrapServers = bootstrapServers
        };

        _producer = new ProducerBuilder<string, string>(producerConfig).Build();
        _logger = logger;
    }

    public async Task PublishMatchCompleteAsync(MatchCompleteMessage message, CancellationToken ct)
    {
        var json = JsonSerializer.Serialize(message);
        try
        {
            var result = await _producer.ProduceAsync(_completeTopic,
                new Message<string, string> { Key = message.MatchId, Value = json }, ct);

            _logger.LogInformation("Published match complete {MatchId} with users {@Users}",
                message.MatchId, message.UserIds);
        }
        catch (ProduceException<string, string> ex)
        {
            _logger.LogError(ex, "Failed to publish match complete {MatchId}", message.MatchId);
            throw;
        }
    }

    public async ValueTask DisposeAsync()
    {
        _producer.Flush(TimeSpan.FromSeconds(5));
        _producer.Dispose();
        await Task.CompletedTask;
    }
}
