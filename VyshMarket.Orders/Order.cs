namespace VyshMarket.Orders;

public class Order
{
    public Guid Id { get; set; }
    public string UserId { get; set; } = "";
    public decimal Amount { get; set; }
    public string Description { get; set; } = "";
    public string Status { get; set; } = "";
}