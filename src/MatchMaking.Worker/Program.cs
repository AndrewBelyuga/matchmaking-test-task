using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using StackExchange.Redis;
using MatchMaking.Worker.Kafka;
using MatchMaking.Worker.Redis;
using Microsoft.Extensions.Configuration;

var host = Host.CreateDefaultBuilder(args)
    .ConfigureServices((context, services) =>
    {
        var config = context.Configuration;

        var redisConnectionString = config.GetConnectionString("Redis") ?? "redis:6379";

        services.AddSingleton<IConnectionMultiplexer>(_ =>
            ConnectionMultiplexer.Connect(redisConnectionString));

        services.AddSingleton<IMatchQueue, RedisMatchQueue>();
        services.AddSingleton<IKafkaProducerService, KafkaProducerService>();
        services.AddHostedService<MatchRequestConsumer>();
    })
    .ConfigureLogging(logging =>
    {
        logging.ClearProviders();
        logging.AddConsole();
    })
    .Build();

await host.RunAsync();
