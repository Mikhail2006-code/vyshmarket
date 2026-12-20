using System.Text.Json;
using Microsoft.EntityFrameworkCore;

namespace VyshMarket.Payments;

public class InboxProcessor : BackgroundService
{
    private readonly IServiceScopeFactory _scopeFactory;
    private readonly ILogger<InboxProcessor> _logger;

    public InboxProcessor(IServiceScopeFactory scopeFactory, ILogger<InboxProcessor> logger)
    {
        _scopeFactory = scopeFactory;
        _logger = logger;
    }

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        while (!stoppingToken.IsCancellationRequested)
        {
            try
            {
                List<Guid> ids;
                using (var scope = _scopeFactory.CreateScope())
                {
                    var db = scope.ServiceProvider.GetRequiredService<PaymentsDb>();
                    ids = await db.InboxMessages
                        .Where(m => m.ProcessedAt == null)
                        .OrderBy(m => m.ReceivedAt)
                        .Select(m => m.Id)
                        .Take(50)
                        .ToListAsync();
                }

                foreach (var id in ids)
                {
                    try
                    {
                        await ProcessMessage(id);
                    }
                    catch (Exception ex)
                    {
                        _logger.LogWarning("Не удалось обработать сообщение {Id}: {Error}", id, ex.Message);
                    }
                }
            }
            catch (Exception ex)
            {
                _logger.LogWarning("Ошибка обработки inbox: {Error}", ex.Message);
            }

            await Task.Delay(1000, stoppingToken);
        }
    }

    private async Task ProcessMessage(Guid id)
    {
        using (var scope = _scopeFactory.CreateScope())
        {
            var db = scope.ServiceProvider.GetRequiredService<PaymentsDb>();

            using (var transaction = await db.Database.BeginTransactionAsync())
            {
                var message = await db.InboxMessages.FindAsync(id);
                if (message == null || message.ProcessedAt != null)
                {
                    return;
                }

                var request = JsonSerializer.Deserialize<PaymentRequest>(message.Payload);
                if (request != null)
                {
                    bool alreadyPaid = await db.Payments.AnyAsync(p => p.OrderId == request.OrderId);
                    if (!alreadyPaid)
                    {
                        bool success;
                        string reason;

                        var account = await db.Accounts.FindAsync(request.UserId);
                        if (account == null)
                        {
                            success = false;
                            reason = "Счёт не найден.";
                        }
                        else
                        {
                            int changed = await db.Accounts
                                .Where(a => a.UserId == request.UserId && a.Balance >= request.Amount)
                                .ExecuteUpdateAsync(s => s.SetProperty(a => a.Balance, a => a.Balance - request.Amount));

                            if (changed == 1)
                            {
                                success = true;
                                reason = "";
                            }
                            else
                            {
                                success = false;
                                reason = "Недостаточно средств.";
                            }
                        }

                        var payment = new Payment();
                        payment.OrderId = request.OrderId;
                        payment.UserId = request.UserId;
                        payment.Amount = request.Amount;
                        payment.Success = success;
                        payment.CreatedAt = DateTime.UtcNow;
                        db.Payments.Add(payment);

                        var result = new PaymentResult(request.OrderId, success, reason);
                        var outbox = new OutboxMessage();
                        outbox.Id = Guid.NewGuid();
                        outbox.Payload = JsonSerializer.Serialize(result);
                        outbox.CreatedAt = DateTime.UtcNow;
                        db.OutboxMessages.Add(outbox);
                    }
                }

                message.ProcessedAt = DateTime.UtcNow;
                await db.SaveChangesAsync();
                await transaction.CommitAsync();
            }
        }
    }
}