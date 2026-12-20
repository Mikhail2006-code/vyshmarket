namespace VyshMarket.Payments;

public class Payment
{
    public Guid OrderId { get; set; }
    public string UserId { get; set; } = "";
    public decimal Amount { get; set; }
    public bool Success { get; set; }
    public DateTime CreatedAt { get; set; }
}