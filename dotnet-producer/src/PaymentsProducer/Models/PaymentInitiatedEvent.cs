namespace PaymentsProducer.Models;

/// <summary>
/// Domain event published to the payment-initiated Kafka topic.
///
/// fromAccount and toAccount are first-class fields.
/// fromAccount is also used as the Kafka message key so all events
/// from the same account land on the same partition — preserving order.
/// </summary>
public sealed record PaymentInitiatedEvent
{
    public string EventId       { get; init; } = Guid.NewGuid().ToString();
    public string FromAccount   { get; init; } = string.Empty;
    public string ToAccount     { get; init; } = string.Empty;
    public decimal Amount       { get; init; }
    public string Currency      { get; init; } = string.Empty;
    public string Reference     { get; init; } = string.Empty;
    public DateTimeOffset InitiatedAt { get; init; } = DateTimeOffset.UtcNow;
    public string Source        { get; init; } = "dotnet-producer";
}
