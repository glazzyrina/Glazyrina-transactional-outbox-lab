using Dapper;

public class EventRelay : BackgroundService
{
    private readonly DbConnectionFactory _factory;
    private readonly RabbitPublisher _publisher;

    public EventRelay(DbConnectionFactory factory, RabbitPublisher publisher)
        => (_factory, _publisher) = (factory, publisher);

    private const string LockCursorSql = """
        SELECT last_seq FROM dispatch_cursor WHERE id = 1 FOR UPDATE;
        """;

    private const string ReadEventsSql = """
        SELECT seq, id, stream_id AS StreamId, version, type, payload::text AS Payload
        FROM events
        WHERE seq > @LastSeq
        ORDER BY seq
        LIMIT 100;
        """;

    private const string UpdateCursorSql = """
        UPDATE dispatch_cursor SET last_seq = @LastSeq WHERE id = 1;
        """;

    protected override async Task ExecuteAsync(CancellationToken ct)
    {
        // Небольшая пауза при старте, чтобы EsDbInitializer успел создать таблицы
        await Task.Delay(1000, ct);

        while (!ct.IsCancellationRequested)
        {
            try
            {
                await DispatchAsync(ct);
            }
            catch (Exception ex)
            {
                Console.WriteLine($"[es-relay] ошибка: {ex.Message}");
            }
            await Task.Delay(1000, ct);
        }
    }

    private async Task DispatchAsync(CancellationToken ct)
    {
        await using var conn = _factory.Create();
        await using var tx = await conn.BeginTransactionAsync(ct);

        var lastSeq = await conn.ExecuteScalarAsync<long>(
            new CommandDefinition(LockCursorSql, transaction: tx, cancellationToken: ct));

        var events = (await conn.QueryAsync<EventRow>(
            new CommandDefinition(ReadEventsSql, new { LastSeq = lastSeq }, transaction: tx, cancellationToken: ct)))
            .ToList();

        if (events.Count > 0)
        {
            foreach (var ev in events)
            {
                _publisher.Publish(ev.Type, ev.Payload);
                Console.WriteLine($"[es-relay] seq={ev.Seq} stream={ev.StreamId} v={ev.Version} ({ev.Type})");
            }

            var newCursor = events.Max(e => e.Seq);
            await conn.ExecuteAsync(new CommandDefinition(
                UpdateCursorSql,
                new { LastSeq = newCursor },
                transaction: tx,
                cancellationToken: ct));
        }

        await tx.CommitAsync(ct);
    }

    private class EventRow
    {
        public long Seq { get; set; }
        public Guid Id { get; set; }
        public Guid StreamId { get; set; }
        public int Version { get; set; }
        public string Type { get; set; } = null!;
        public string Payload { get; set; } = null!;
    }
}
