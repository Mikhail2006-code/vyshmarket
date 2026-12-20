using System.Text.Json;
using Microsoft.AspNetCore.Mvc;
using Microsoft.EntityFrameworkCore;
using VyshMarket.Orders;

var builder = WebApplication.CreateBuilder(args);

string? connectionString = builder.Configuration.GetConnectionString("Db");
if (connectionString == null)
{
    connectionString = "Host=localhost;Port=5433;Username=orders;Password=orders;Database=orders";
}
builder.Services.AddDbContext<OrdersDb>(options => options.UseNpgsql(connectionString));
builder.Services.AddHostedService<OutboxPublisher>();
builder.Services.AddHostedService<PaymentResultConsumer>();

var app = builder.Build();

using (var scope = app.Services.CreateScope())
{
    var db = scope.ServiceProvider.GetRequiredService<OrdersDb>();
    db.Database.EnsureCreated();
}

app.MapPost("/orders", async ([FromHeader(Name = "X-User-Id")] string userId, CreateOrderRequest request, OrdersDb db) =>
{
    if (request.Amount <= 0)
    {
        return Results.BadRequest(new { error = "Сумма заказа должна быть больше нуля." });
    }

    var order = new Order();
    order.Id = Guid.NewGuid();
    order.UserId = userId;
    order.Amount = request.Amount;
    order.Description = request.Description;
    order.Status = "NEW";

    var paymentRequest = new PaymentRequest(order.Id, order.UserId, order.Amount);

    var message = new OutboxMessage();
    message.Id = Guid.NewGuid();
    message.Payload = JsonSerializer.Serialize(paymentRequest);
    message.CreatedAt = DateTime.UtcNow;

    using (var transaction = await db.Database.BeginTransactionAsync())
    {
        db.Orders.Add(order);
        db.OutboxMessages.Add(message);
        await db.SaveChangesAsync();
        await transaction.CommitAsync();
    }

    return Results.Ok(order);
});

app.MapGet("/orders", async ([FromHeader(Name = "X-User-Id")] string userId, OrdersDb db) =>
{
    var orders = await db.Orders.Where(o => o.UserId == userId).ToListAsync();
    return Results.Ok(orders);
});

app.MapGet("/orders/{id:guid}", async (Guid id, [FromHeader(Name = "X-User-Id")] string userId, OrdersDb db) =>
{
    var order = await db.Orders.FindAsync(id);
    if (order == null || order.UserId != userId)
    {
        return Results.NotFound(new { error = "Заказ не найден." });
    }

    return Results.Ok(new { id = order.Id, status = order.Status });
});

app.Run();

record CreateOrderRequest(decimal Amount, string Description);

record PaymentRequest(Guid OrderId, string UserId, decimal Amount);
record PaymentResult(Guid OrderId, bool Success, string Reason);