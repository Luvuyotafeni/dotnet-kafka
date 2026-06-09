using PaymentsProducer.Kafka;
using PaymentsProducer.Models;
using Serilog;

// ── Logging ───────────────────────────────────────────────────────────────────
Log.Logger = new LoggerConfiguration()
    .ReadFrom.Configuration(new ConfigurationBuilder()
        .AddJsonFile("appsettings.json")
        .Build())
    .CreateLogger();

var builder = WebApplication.CreateBuilder(args);
builder.Host.UseSerilog();

// ── Services ──────────────────────────────────────────────────────────────────
builder.Services.AddSingleton(sp =>
    KafkaProducerFactory.Create(sp.GetRequiredService<IConfiguration>()));

builder.Services.AddSingleton(sp =>
{
    var producer = sp.GetRequiredService<Confluent.Kafka.IProducer<string, string>>();
    var topic    = sp.GetRequiredService<IConfiguration>()["Kafka:Topic"]
                   ?? throw new InvalidOperationException("Kafka:Topic is required");
    return new PaymentProducerService(producer, topic);
});

var app = builder.Build();

// ── Endpoints ─────────────────────────────────────────────────────────────────

/// <summary>
/// POST /payments/initiate
///
/// Body:
/// {
///   "fromAccount": "ACC-001",
///   "toAccount":   "ACC-002",
///   "amount":      500.00,
///   "currency":    "ZAR",
///   "reference":   "INV-2024-001"
/// }
/// </summary>
app.MapPost("/payments/initiate", async (
    PaymentRequest req,
    PaymentProducerService producerService,
    CancellationToken ct) =>
{
    var evt = new PaymentInitiatedEvent
    {
        FromAccount = req.FromAccount,
        ToAccount   = req.ToAccount,
        Amount      = req.Amount,
        Currency    = req.Currency,
        Reference   = req.Reference
    };

    // Fire-and-forget: the controller returns 202 immediately;
    // the async send + callback runs in the background.
    _ = producerService.SendAsync(evt, ct);

    return Results.Accepted("/payments/initiate", new
    {
        eventId = evt.EventId,
        status  = "accepted",
        message = "Payment event queued for publishing"
    });
});

app.MapGet("/health", () => Results.Ok(new { status = "healthy" }));

app.Run();

// ── Request model ─────────────────────────────────────────────────────────────
public sealed record PaymentRequest(
    string  FromAccount,
    string  ToAccount,
    decimal Amount,
    string  Currency,
    string  Reference
);
