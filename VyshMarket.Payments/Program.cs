using Microsoft.AspNetCore.Mvc;
using Microsoft.EntityFrameworkCore;
using VyshMarket.Payments;

var builder = WebApplication.CreateBuilder(args);

string? connectionString = builder.Configuration.GetConnectionString("Db");
if (connectionString == null)
{
    connectionString = "Host=localhost;Port=5434;Username=payments;Password=payments;Database=payments";
}

builder.Services.AddDbContext<PaymentsDb>(options => options.UseNpgsql(connectionString));
builder.Services.AddHostedService<InboxConsumer>();
builder.Services.AddHostedService<InboxProcessor>();
builder.Services.AddHostedService<OutboxPublisher>();

var app = builder.Build();

using (var scope = app.Services.CreateScope())
{
    var db = scope.ServiceProvider.GetRequiredService<PaymentsDb>();
    db.Database.EnsureCreated();
}

app.MapPost("/accounts", async ([FromHeader(Name = "X-User-Id")] string userId, PaymentsDb db) =>
{
    var account = await db.Accounts.FindAsync(userId);
    if (account != null)
    {
        return Results.Conflict(new { error = "Счёт уже существует." });
    }

    account = new Account();
    account.UserId = userId;
    account.Balance = 0;
    db.Accounts.Add(account);

    try
    {
        await db.SaveChangesAsync();
    }
    catch (DbUpdateException)
    {
        return Results.Conflict(new { error = "Счёт уже существует." });
    }

    return Results.Ok(new { userId = userId, balance = account.Balance });
});

app.MapPost("/accounts/deposit", async ([FromHeader(Name = "X-User-Id")] string userId, DepositRequest request, PaymentsDb db) =>
{
    if (request.Amount <= 0)
    {
        return Results.BadRequest(new { error = "Сумма пополнения должна быть больше нуля." });
    }

    int changed = await db.Accounts
        .Where(a => a.UserId == userId)
        .ExecuteUpdateAsync(s => s.SetProperty(a => a.Balance, a => a.Balance + request.Amount));

    if (changed == 0)
    {
        return Results.NotFound(new { error = "Счёт не найден." });
    }

    var account = await db.Accounts.AsNoTracking().FirstAsync(a => a.UserId == userId);
    return Results.Ok(new { userId = userId, balance = account.Balance });
});

app.MapGet("/accounts/balance", async ([FromHeader(Name = "X-User-Id")] string userId, PaymentsDb db) =>
{
    var account = await db.Accounts.FindAsync(userId);
    if (account == null)
    {
        return Results.NotFound(new { error = "Счёт не найден." });
    }

    return Results.Ok(new { userId = userId, balance = account.Balance });
});

app.Run();

record DepositRequest(decimal Amount);