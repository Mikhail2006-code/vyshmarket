namespace VyshMarket.Payments;

public record PaymentRequest(Guid OrderId, string UserId, decimal Amount);

public record PaymentResult(Guid OrderId, bool Success, string Reason);