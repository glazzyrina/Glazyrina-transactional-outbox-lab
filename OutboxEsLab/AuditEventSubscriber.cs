using Dapper;

public class AuditEventSubscriber : BackgroundService
{
    private readonly DbConnectionFactory _factory;
    private const int CursorId = 2; // отдельный курсор для аудита

    public AuditEventSubscriber(DbConnectionFactory factory) => _factory = factory;

    private const string LockCursorSql = """
        SELECT last_seq FROM dispatch_cursor WHERE id = @CursorId FOR UPDATE;
        """;

    private const string ReadEventsSql = """
        SELECT seq, id, stream_id AS StreamId, version, type, payload::text AS Payload, created_at AS CreatedAt
        FROM events
        WHERE seq > @LastSeq
        ORDER BY seq
        LIMIT 100;
        """;

    private const string UpdateCursorSql = """
        UPDATE dispatch_cursor SET last_seq = @LastSeq WHERE id = @CursorId;
        """;

    protected override async Task ExecuteAsync(CancellationToken ct)
    {
        await Task.Delay(1200, ct);

        while (!ct.IsCancellationRequested)
        {
            try
            {
                await ProcessAuditBatchAsync(ct);
            }
            catch (Exception ex)
            {
                Console.WriteLine($"[audit] ошибка: {ex.Message}");
            }
            await Task.Delay(1000, ct);
        }
    }

    private async Task ProcessAuditBatchAsync(CancellationToken ct)
    {
        await using var conn = _factory.Create();
        await using var tx = await conn.BeginTransactionAsync(ct);

        var lastSeq = await conn.ExecuteScalarAsync<long>(
            new CommandDefinition(LockCursorSql, new { CursorId }, transaction: tx, cancellationToken: ct));

        var events = (await conn.QueryAsync<AuditRow>(
            new CommandDefinition(ReadEventsSql, new { LastSeq = lastSeq }, transaction: tx, cancellationToken: ct)))
            .ToList();

        if (events.Count > 0)
        {
            var lines = events.Select(ev =>
                $"[{ev.CreatedAt:O}] seq={ev.Seq} stream={ev.StreamId} v={ev.Version} type={ev.Type} payload={ev.Payload}");

            await File.AppendAllLinesAsync("audit.log", lines, ct);

            var newCursor = events.Max(e => e.Seq);
            await conn.ExecuteAsync(new CommandDefinition(
                UpdateCursorSql,
                new { CursorId, LastSeq = newCursor },
                transaction: tx,
                cancellationToken: ct));

            Console.WriteLine($"[audit] записано {events.Count} событий в audit.log (cursor id=2 -> {newCursor})");
        }

        await tx.CommitAsync(ct);
    }

    private class AuditRow
    {
        public long Seq { get; set; }
        public Guid Id { get; set; }
        public Guid StreamId { get; set; }
        public int Version { get; set; }
        public string Type { get; set; } = null!;
        public string Payload { get; set; } = null!;
        public DateTime CreatedAt { get; set; }
    }
}
