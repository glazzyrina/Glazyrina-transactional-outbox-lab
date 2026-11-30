using Dapper;
using Npgsql;

public class OutboxRelay : BackgroundService
{
    private readonly DbConnectionFactory _factory;
    private readonly RabbitPublisher _publisher;
    private const int MaxAttempts = 3; // N попыток

    public OutboxRelay(DbConnectionFactory factory, RabbitPublisher publisher)
        => (_factory, _publisher) = (factory, publisher);

    private const string TakeBatchSql = """
        SELECT id, type, payload::text AS payload, attempts
        FROM outbox_messages
        WHERE dispatched_at IS NULL
          AND next_retry_at <= now()
        ORDER BY created_at
        LIMIT 50
        FOR UPDATE SKIP LOCKED;
        """;

    private const string MarkDispatchedSql = """
        UPDATE outbox_messages
        SET dispatched_at = now()
        WHERE id = @Id;
        """;

    private const string MarkFailedSql = """
        UPDATE outbox_messages
        SET attempts = @Attempts,
            next_retry_at = now() + (@DelaySeconds * interval '1 second')
        WHERE id = @Id;
        """;

    protected override async Task ExecuteAsync(CancellationToken ct)
    {
        while (!ct.IsCancellationRequested)
        {
            try
            {
                await DispatchBatchAsync(ct);
            }
            catch (Exception ex)
            {
                Console.WriteLine($"[relay] ошибка батча: {ex.Message}");
            }
            await Task.Delay(1000, ct);
        }
    }

    private async Task DispatchBatchAsync(CancellationToken ct)
    {
        await using var conn = _factory.Create();
        await using var tx = await conn.BeginTransactionAsync(ct);

        var batch = (await conn.QueryAsync<OutboxRow>(
            new CommandDefinition(TakeBatchSql, transaction: tx, cancellationToken: ct)))
            .ToList();

        foreach (var row in batch)
        {
            try
            {
                _publisher.Publish(row.Type, row.Payload);

                await conn.ExecuteAsync(new CommandDefinition(
                    MarkDispatchedSql,
                    new { row.Id },
                    transaction: tx,
                    cancellationToken: ct));

                Console.WriteLine($"[relay] published {row.Id} ({row.Type})");
            }
            catch (Exception ex)
            {
                var nextAttempt = row.Attempts + 1;
                if (nextAttempt >= MaxAttempts)
                {
                    await conn.ExecuteAsync(new CommandDefinition(
                        MarkDispatchedSql,
                        new { row.Id },
                        transaction: tx,
                        cancellationToken: ct));

                    Console.WriteLine($"[relay] {row.Id} не ушло за {MaxAttempts} попыток ({ex.Message}) -> помечено как dispatched");
                }
                else
                {
                    var delaySeconds = Math.Pow(2, nextAttempt); // 2с, 4с, 8с...
                    await conn.ExecuteAsync(new CommandDefinition(
                        MarkFailedSql,
                        new { row.Id, Attempts = nextAttempt, DelaySeconds = delaySeconds },
                        transaction: tx,
                        cancellationToken: ct));

                    Console.WriteLine($"[relay] ошибка отправки {row.Id}, попытка {nextAttempt}/{MaxAttempts}, повтор через {delaySeconds}с");
                }
            }
        }

        await tx.CommitAsync(ct);
    }

    private class OutboxRow
    {
        public Guid Id { get; set; }
        public string Type { get; set; } = null!;
        public string Payload { get; set; } = null!;
        public int Attempts { get; set; }
    }
}
