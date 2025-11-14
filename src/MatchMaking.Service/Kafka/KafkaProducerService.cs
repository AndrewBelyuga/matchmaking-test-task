using Confluent.Kafka;
using System.Text.Json;
using MatchMaking.Service.Models;

namespace MatchMaking.Service.Kafka;

public interface IKafkaProducerService
{
    Task PublishMatchSearchRequestAsync(MatchSearchRequestMessage message, CancellationToken ct);
}

public sealed class KafkaProducerService : IKafkaProducerService, IAsyncDisposable
{
    private readonly IProducer<string, string> _producer;
    private readonly string _requestTopic;
    private readonly ILogger<KafkaProducerService> _logger;

    public KafkaProducerService(IConfiguration config, ILogger<KafkaProducerService> logger)
    {
        var kafkaSection = config.GetSection("Kafka");
        var bootstrapServers = kafkaSection["BootstrapServers"] ?? "kafka:9092";
        _requestTopic = kafkaSection["RequestTopic"] ?? "matchmaking.request";

        var producerConfig = new ProducerConfig
        {
            BootstrapServers = bootstrapServers
        };

        _producer = new ProducerBuilder<string, string>(producerConfig).Build();
        _logger = logger;
    }

    public async Task PublishMatchSearchRequestAsync(MatchSearchRequestMessage message, CancellationToken ct)
    {
        var json = JsonSerializer.Serialize(message);
        try
        {
            var result = await _producer.ProduceAsync(_requestTopic,
                new Message<string, string> { Key = message.UserId, Value = json }, ct);

            _logger.LogInformation("Published matchmaking request for user {UserId} to partition {Partition} offset {Offset}",
                message.UserId, result.Partition, result.Offset);
        }
        catch (ProduceException<string, string> ex)
        {
            _logger.LogError(ex, "Failed to publish matchmaking request for user {UserId}", message.UserId);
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
