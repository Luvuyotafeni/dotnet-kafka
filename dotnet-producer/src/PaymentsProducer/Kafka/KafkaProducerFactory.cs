using Confluent.Kafka;
using Microsoft.Extensions.Configuration;

namespace PaymentsProducer.Kafka;

/// <summary>
/// Builds a Confluent IProducer&lt;string, string&gt; with every best-practice
/// setting from our Kafka producer design guidelines applied and annotated.
/// </summary>
public static class KafkaProducerFactory
{
    public static IProducer<string, string> Create(IConfiguration configuration)
    {
        var bootstrapServers = configuration["Kafka:BootstrapServers"]
            ?? throw new InvalidOperationException("Kafka:BootstrapServers is required");

        var config = new ProducerConfig
        {
            // ── Connectivity ─────────────────────────────────────────────────
            BootstrapServers = bootstrapServers,

            // ── Reliability ───────────────────────────────────────────────────
            // Acks.All: leader waits for all ISRs before acknowledging.
            // Combined with min.insync.replicas=2 on a 3-broker cluster this
            // guarantees no data loss even if one broker dies after the ack.
            Acks = Acks.All,

            // Idempotence: the broker assigns a Producer ID and tracks per-
            // partition sequence numbers. Retried duplicates are dropped
            // server-side — exactly-once within this producer session.
            // Enabling this implicitly forces Acks=All and MaxInFlight ≤ 5.
            EnableIdempotence = true,

            // Total delivery timeout including all retry attempts and backoff.
            // 120 000 ms (2 min) is the production default.
            MessageTimeoutMs = 120_000,

            // Backoff between retries — avoids hammering a recovering broker.
            RetryBackoffMs = 100,

            // Must be ≤ 5 when idempotence is enabled.
            MaxInFlight = 5,

            // ── Performance ───────────────────────────────────────────────────
            // Wait up to 5 ms to fill a batch before flushing to the broker.
            LingerMs = 5,

            // Maximum batch size in bytes before an immediate flush.
            BatchSize = 32_768,

            // lz4: best default compression. Near-zero decompression overhead,
            // good ratio on JSON. Applied per batch before the network write.
            CompressionType = CompressionType.Lz4,

            // Total accumulator memory across all partition queues (in KB).
            QueueBufferingMaxKbytes = 32_768,

            // How long Produce() blocks for buffer space before throwing.
            QueueBufferingMaxMs = 5_000,
        };

        return new ProducerBuilder<string, string>(config).Build();
    }
}
