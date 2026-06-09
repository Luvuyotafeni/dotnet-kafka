using System.Text.Json;
using Confluent.Kafka;
using PaymentsProducer.Models;
using Serilog;

namespace PaymentsProducer.Kafka;

/// <summary>
/// Sends PaymentInitiatedEvent messages to Kafka.
///
/// Key design decisions:
/// - Async ProduceAsync — never blocks the calling thread.
/// - fromAccount is the partition key: all events from the same account
///   land on the same partition, preserving order.
/// - Fatal errors route to DLT immediately; retriable errors surface here
///   after MessageTimeoutMs is exhausted.
/// - DLT write failures fall back to a structured DLT_FALLBACK log entry.
/// </summary>
public sealed class PaymentProducerService : IDisposable
{
    private static readonly JsonSerializerOptions JsonOptions = new()
    {
        PropertyNamingPolicy = JsonNamingPolicy.CamelCase,
        WriteIndented         = false
    };

    /// <summary>Error types that will never succeed on retry — route to DLT immediately.</summary>
    private static readonly HashSet<ErrorCode> FatalErrorCodes = new()
    {
        ErrorCode.MsgSizeTooLarge,
        ErrorCode.TopicAuthorizationFailed,
        ErrorCode.ClusterAuthorizationFailed,
        ErrorCode.InvalidMsg,
        ErrorCode.UnknownTopicOrPart,
    };

    private readonly IProducer<string, string> _producer;
    private readonly string _topic;
    private readonly string _dltTopic;

    public PaymentProducerService(IProducer<string, string> producer, string topic)
    {
        _producer = producer;
        _topic    = topic;
        _dltTopic = topic + ".dlt";
    }

    /// <summary>
    /// Publishes a payment-initiated event asynchronously.
    /// Returns immediately — the callback handles ack/error.
    /// </summary>
    public async Task SendAsync(PaymentInitiatedEvent evt, CancellationToken ct = default)
    {
        var payload = JsonSerializer.Serialize(evt, JsonOptions);

        // fromAccount as partition key: all events from the same account are
        // written to the same partition in arrival order.
        var message = new Message<string, string>
        {
            Key   = evt.FromAccount,
            Value = payload
        };

        Log.Information(
            "[PRODUCER] Sending event EventId={EventId} FromAccount={From} ToAccount={To} Amount={Amount} {Currency}",
            evt.EventId, evt.FromAccount, evt.ToAccount, evt.Amount, evt.Currency);

        try
        {
            // ── Async send ───────────────────────────────────────────────────
            // ProduceAsync awaits the broker ack (or error) without blocking
            // a thread pool thread — the Confluent client uses I/O completion.
            var result = await _producer.ProduceAsync(_topic, message, ct);

            Log.Information(
                "[PRODUCER] ACK received EventId={EventId} Topic={Topic} Partition={Partition} Offset={Offset}",
                evt.EventId, result.Topic, result.Partition.Value, result.Offset.Value);
        }
        catch (ProduceException<string, string> ex)
        {
            await HandleProduceException(evt, ex, ct);
        }
    }

    // ── Private helpers ──────────────────────────────────────────────────────

    private async Task HandleProduceException(
        PaymentInitiatedEvent evt,
        ProduceException<string, string> ex,
        CancellationToken ct)
    {
        var isFatal = FatalErrorCodes.Contains(ex.Error.Code);

        if (isFatal)
        {
            Log.Error(
                "[PRODUCER] FATAL error EventId={EventId} ErrorCode={Code} Message={Msg} — routing to DLT",
                evt.EventId, ex.Error.Code, ex.Error.Reason);
        }
        else
        {
            Log.Error(
                "[PRODUCER] RETRIABLE error exhausted EventId={EventId} ErrorCode={Code} Message={Msg} — routing to DLT",
                evt.EventId, ex.Error.Code, ex.Error.Reason);
        }

        await SendToDltAsync(evt, ex, ct);
    }

    /// <summary>
    /// Writes a failed record to the dead-letter topic with diagnostic headers.
    /// Falls back to a structured DLT_FALLBACK log entry if the DLT write fails.
    /// </summary>
    private async Task SendToDltAsync(
        PaymentInitiatedEvent evt,
        ProduceException<string, string> originalEx,
        CancellationToken ct)
    {
        var payload = JsonSerializer.Serialize(evt, JsonOptions);

        var dltMessage = new Message<string, string>
        {
            Key   = evt.FromAccount,
            Value = payload,
            // Diagnostic headers so a replay consumer can filter by error type
            Headers = new Headers
            {
                { "x-error-type",    System.Text.Encoding.UTF8.GetBytes(originalEx.Error.Code.ToString()) },
                { "x-error-message", System.Text.Encoding.UTF8.GetBytes(originalEx.Error.Reason ?? "unknown") },
                { "x-source-topic",  System.Text.Encoding.UTF8.GetBytes(_topic) },
                { "x-service-id",    System.Text.Encoding.UTF8.GetBytes("dotnet-producer") },
                { "x-failed-at",     System.Text.Encoding.UTF8.GetBytes(DateTimeOffset.UtcNow.ToString("O")) },
            }
        };

        try
        {
            var dltResult = await _producer.ProduceAsync(_dltTopic, dltMessage, ct);
            Log.Warning("[DLT] Record written EventId={EventId} DltTopic={DltTopic} Offset={Offset}",
                evt.EventId, _dltTopic, dltResult.Offset.Value);
        }
        catch (Exception dltEx)
        {
            // DLT write also failed — last-resort structured log.
            // Your log aggregator alert should fire on the DLT_FALLBACK marker.
            Log.Error(
                "DLT_FALLBACK EventId={EventId} Payload={Payload} OriginalError={OrigErr} DltError={DltErr}",
                evt.EventId, payload, originalEx.Error.Reason, dltEx.Message);
        }
    }

    public void Dispose()
    {
        // Flush ensures in-flight messages are delivered before shutdown.
        _producer.Flush(TimeSpan.FromSeconds(10));
        _producer.Dispose();
    }
}
