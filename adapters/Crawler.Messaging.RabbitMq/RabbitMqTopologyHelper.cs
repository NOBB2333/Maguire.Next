using RabbitMQ.Client;

namespace Crawler.Messaging.RabbitMq;

/// <summary>
/// Shared AMQP connection-factory and durable exchange/queue/DLX/DLQ topology declaration helper.
/// </summary>
internal static class RabbitMqTopologyHelper
{
    public static ConnectionFactory CreateFactory(RabbitMqOptions options)
    {
        var factory = new ConnectionFactory
        {
            AutomaticRecoveryEnabled = false,
            TopologyRecoveryEnabled = false,
            RequestedConnectionTimeout = options.PublishTimeout,
        };

        if (options.EndpointUri is not null)
        {
            factory.Uri = options.EndpointUri;
        }
        else
        {
            factory.HostName = options.HostName.Trim();
            factory.Port = options.Port;
            factory.VirtualHost = options.VirtualHost;
            factory.UserName = options.UserName;
            factory.Password = options.Password;
        }

        return factory;
    }

    public static async ValueTask DeclareDurableTopologyAsync(
        IChannel channel,
        RabbitMqOptions options,
        bool declareQueueAndBindings,
        CancellationToken ct)
    {
        var exchange = options.ExchangeName.Trim();
        var dlx = options.EffectiveDeadLetterExchangeName;
        var dlq = options.EffectiveDeadLetterQueueName;
        var dlk = options.DeadLetterRoutingKey.Trim();

        await channel.ExchangeDeclareAsync(
            exchange: exchange,
            type: options.ExchangeType.Trim(),
            durable: true,
            autoDelete: false,
            arguments: null,
            cancellationToken: ct).ConfigureAwait(false);

        await channel.ExchangeDeclareAsync(
            exchange: dlx,
            type: ExchangeType.Direct,
            durable: true,
            autoDelete: false,
            arguments: null,
            cancellationToken: ct).ConfigureAwait(false);

        await channel.QueueDeclareAsync(
            queue: dlq,
            durable: true,
            exclusive: false,
            autoDelete: false,
            arguments: null,
            cancellationToken: ct).ConfigureAwait(false);

        await channel.QueueBindAsync(
            queue: dlq,
            exchange: dlx,
            routingKey: dlk,
            arguments: null,
            cancellationToken: ct).ConfigureAwait(false);

        if (declareQueueAndBindings)
        {
            var queueArgs = new Dictionary<string, object?>(StringComparer.Ordinal)
            {
                ["x-dead-letter-exchange"] = dlx,
                ["x-dead-letter-routing-key"] = dlk,
            };

            await channel.QueueDeclareAsync(
                queue: options.QueueName.Trim(),
                durable: true,
                exclusive: false,
                autoDelete: false,
                arguments: queueArgs,
                cancellationToken: ct).ConfigureAwait(false);

            await channel.QueueBindAsync(
                queue: options.QueueName.Trim(),
                exchange: exchange,
                routingKey: options.BindingRoutingKey.Trim(),
                arguments: null,
                cancellationToken: ct).ConfigureAwait(false);
        }
    }
}
