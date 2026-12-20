using Microsoft.EntityFrameworkCore;

namespace VyshMarket.Payments;

public class PaymentsDb : DbContext
{
    public PaymentsDb(DbContextOptions<PaymentsDb> options) : base(options)
    {
    }

    public DbSet<Account> Accounts => Set<Account>();
    public DbSet<InboxMessage> InboxMessages => Set<InboxMessage>();
    public DbSet<OutboxMessage> OutboxMessages => Set<OutboxMessage>();
    public DbSet<Payment> Payments => Set<Payment>();

    protected override void OnModelCreating(ModelBuilder modelBuilder)
    {
        modelBuilder.Entity<Account>().HasKey(a => a.UserId);
        modelBuilder.Entity<Payment>().HasKey(p => p.OrderId);
    }
}