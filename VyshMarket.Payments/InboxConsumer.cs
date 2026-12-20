using System.Text;
using Microsoft.EntityFrameworkCore;
using RabbitMQ.Client;
using RabbitMQ.Client.Events;

namespace VyshMarket.Payments;

public class InboxConsumer : BackgroundService
{
    private readonly IServiceScopeFactory _scopeFactory;
    private readonly IConfiguration _configuration;
    private readonly ILogger<InboxConsumer> _logger;

    public InboxConsumer(IServiceScopeFactory scopeFactory, IConfiguration configuration, ILogger<InboxConsumer> logger)
    {
        _scopeFactory = scopeFactory;
        _configuration = configuration;
        _logger = logger;
    }

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        IConnection? connection = null;
        while (connection == null && !stoppingToken.IsCancellationRequested)
        {
            try
            {
                var factory = new ConnectionFactory();
                factory.HostName = _configuration["RabbitHost"] ?? "localhost";
                factory.DispatchConsumersAsync = true;
                factory.AutomaticRecoveryEnabled = true;
                connection = factory.CreateConnection();
            }
            catch (Exception ex)
            {
                _logger.LogWarning("Нет связи с RabbitMQ: {Error}", ex.Message);
                await Task.Delay(2000, stoppingToken);
            }
        }

        if (connection == null)
        {
            return;
        }

        var channel = connection.CreateModel();
        channel.QueueDeclare("payment-requests", true, false, false, null);
        channel.BasicQos(0, 10, false);

        var consumer = new AsyncEventingBasicConsumer(channel);
        consumer.Received += async (sender, ea) =>
        {
            try
            {
                await SaveToInbox(ea);
                channel.BasicAck(ea.DeliveryTag, false);
            }
            catch (Exception ex)
            {
                _logger.LogWarning("Не удалось сохранить сообщение: {Error}", ex.Message);
                channel.BasicNack(ea.DeliveryTag, false, true);
            }
        };

        channel.BasicConsume("payment-requests", false, consumer);

        await Task.Delay(Timeout.Infinite, stoppingToken);
    }

    private async Task SaveToInbox(BasicDeliverEventArgs ea)
    {
        var messageId = Guid.Parse(ea.BasicProperties.MessageId);
        var payload = Encoding.UTF8.GetString(ea.Body.ToArray());

        using (var scope = _scopeFactory.CreateScope())
        {
            var db = scope.ServiceProvider.GetRequiredService<PaymentsDb>();

            bool exists = await db.InboxMessages.AnyAsync(m => m.Id == messageId);
            if (exists)
            {
                return;
            }

            var message = new InboxMessage();
            message.Id = messageId;
            message.Payload = payload;
            message.ReceivedAt = DateTime.UtcNow;
            db.InboxMessages.Add(message);
            await db.SaveChangesAsync();
        }
    }
}