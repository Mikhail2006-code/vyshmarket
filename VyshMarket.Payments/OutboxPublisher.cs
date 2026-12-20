using System.Text;
using Microsoft.EntityFrameworkCore;
using RabbitMQ.Client;

namespace VyshMarket.Payments;

public class OutboxPublisher : BackgroundService
{
    private readonly IServiceScopeFactory _scopeFactory;
    private readonly IConfiguration _configuration;
    private readonly ILogger<OutboxPublisher> _logger;

    public OutboxPublisher(IServiceScopeFactory scopeFactory, IConfiguration configuration, ILogger<OutboxPublisher> logger)
    {
        _scopeFactory = scopeFactory;
        _configuration = configuration;
        _logger = logger;
    }

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        IConnection? connection = null;
        IModel? channel = null;

        while (!stoppingToken.IsCancellationRequested)
        {
            try
            {
                if (channel == null || channel.IsClosed)
                {
                    var factory = new ConnectionFactory();
                    factory.HostName = _configuration["RabbitHost"] ?? "localhost";
                    connection = factory.CreateConnection();
                    channel = connection.CreateModel();
                    channel.QueueDeclare("payment-results", true, false, false, null);
                    channel.ConfirmSelect();
                }

                await SendNewMessages(channel);
            }
            catch (Exception ex)
            {
                _logger.LogWarning("Не удалось отправить сообщения: {Error}", ex.Message);
                channel?.Dispose();
                connection?.Dispose();
                channel = null;
                connection = null;
            }

            await Task.Delay(1000, stoppingToken);
        }
    }

    private async Task SendNewMessages(IModel channel)
    {
        using (var scope = _scopeFactory.CreateScope())
        {
            var db = scope.ServiceProvider.GetRequiredService<PaymentsDb>();

            var messages = await db.OutboxMessages
                .Where(m => m.SentAt == null)
                .OrderBy(m => m.CreatedAt)
                .Take(50)
                .ToListAsync();

            foreach (var message in messages)
            {
                var properties = channel.CreateBasicProperties();
                properties.Persistent = true;
                properties.MessageId = message.Id.ToString();

                var body = Encoding.UTF8.GetBytes(message.Payload);
                channel.BasicPublish("", "payment-results", properties, body);
                channel.WaitForConfirmsOrDie(TimeSpan.FromSeconds(5));

                message.SentAt = DateTime.UtcNow;
                await db.SaveChangesAsync();
            }
        }
    }
}