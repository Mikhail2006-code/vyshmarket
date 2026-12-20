namespace VyshMarket.Payments;

public class InboxMessage
{
    public Guid Id { get; set; }
    public string Payload { get; set; } = "";
    public DateTime ReceivedAt { get; set; }
    public DateTime? ProcessedAt { get; set; }
}