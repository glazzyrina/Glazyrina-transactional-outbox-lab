using Dapper;

public class OutboxCleanupService : BackgroundService
{
    private readonly DbConnectionFactory _factory;

    public OutboxCleanupService(DbConnectionFactory factory) => _factory = factory;

    private const string CleanupSql = """
        DELETE FROM outbox_messages
        WHERE dispatched_at IS NOT NULL
          AND dispatched_at < now() - interval '24 hours';
        """;

    protected override async Task ExecuteAsync(CancellationToken ct)
    {
        // Запускаем очистку раз в час (и один раз при старте через 5 секунд)
        await Task.Delay(5000, ct);
        while (!ct.IsCancellationRequested)
        {
            try
            {
                await using var conn = _factory.Create();
                var deleted = await conn.ExecuteAsync(new CommandDefinition(CleanupSql, cancellationToken: ct));
                Console.WriteLine($"[cleanup] удалено старых записей outbox (> 24ч): {deleted}");
            }
            catch (Exception ex)
            {
                Console.WriteLine($"[cleanup] ошибка: {ex.Message}");
            }

            await Task.Delay(TimeSpan.FromHours(1), ct);
        }
    }
}
