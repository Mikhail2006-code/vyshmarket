using System.Text;
using System.Text.Json;
using Microsoft.EntityFrameworkCore;
using RabbitMQ.Client;
using RabbitMQ.Client.Events;

namespace VyshMarket.Orders;

public class PaymentResultConsumer : BackgroundService
{
    private readonly IServiceScopeFactory _scopeFactory;
    private readonly IConfiguration _configuration;
    private readonly ILogger<PaymentResultConsumer> _logger;

    public PaymentResultConsumer(IServiceScopeFactory scopeFactory, IConfiguration configuration, ILogger<PaymentResultConsumer> logger)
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
        channel.QueueDeclare("payment-results", true, false, false, null);
        channel.BasicQos(0, 10, false);

        var consumer = new AsyncEventingBasicConsumer(channel);
        consumer.Received += async (sender, ea) =>
        {
            try
            {
                await HandleResult(ea);
                channel.BasicAck(ea.DeliveryTag, false);
            }
            catch (Exception ex)
            {
                _logger.LogWarning("Не удалось обработать результат оплаты: {Error}", ex.Message);
                channel.BasicNack(ea.DeliveryTag, false, true);
            }
        };

        channel.BasicConsume("payment-results", false, consumer);

        await Task.Delay(Timeout.Infinite, stoppingToken);
    }

    private async Task HandleResult(BasicDeliverEventArgs ea)
    {
        var payload = Encoding.UTF8.GetString(ea.Body.ToArray());
        var result = JsonSerializer.Deserialize<PaymentResult>(payload);
        if (result == null)
        {
            return;
        }

        string newStatus;
        if (result.Success)
        {
            newStatus = "FINISHED";
        }
        else
        {
            newStatus = "CANCELLED";
        }

        using (var scope = _scopeFactory.CreateScope())
        {
            var db = scope.ServiceProvider.GetRequiredService<OrdersDb>();

            await db.Orders
                .Where(o => o.Id == result.OrderId && o.Status == "NEW")
                .ExecuteUpdateAsync(s => s.SetProperty(o => o.Status, newStatus));
        }
    }
}