using Dapper;
using Npgsql;

public class EventStoreRepository
{
    private readonly DbConnectionFactory _factory;

    public EventStoreRepository(DbConnectionFactory factory) => _factory = factory;

    private const string LoadSql = """
        SELECT id, stream_id AS StreamId, version, type, payload::text AS PayloadJson, created_at AS CreatedAt
        FROM events
        WHERE stream_id = @StreamId
        ORDER BY version;
        """;

    private const string LoadAllSql = """
        SELECT id, stream_id AS StreamId, version, type, payload::text AS PayloadJson, created_at AS CreatedAt
        FROM events
        ORDER BY seq;
        """;

    private const string AppendSql = """
        INSERT INTO events (id, stream_id, stream_type, version, type, payload, created_at)
        VALUES (@Id, @StreamId, 'order', @Version, @Type, @Payload::jsonb, @CreatedAt);
        """;

    private const string ProjectCreatedSql = """
        INSERT INTO orders_rm (id, customer, amount, status, version, updated_at)
        VALUES (@Id, @Customer, @Amount, 'created', @Version, @Now);
        """;

    private const string ProjectStatusSql = """
        UPDATE orders_rm
        SET status = @Status, version = @Version, updated_at = @Now
        WHERE id = @Id;
        """;

    public async Task<IReadOnlyList<DomainEvent>> LoadStreamAsync(Guid streamId, CancellationToken ct = default)
    {
        await using var conn = _factory.Create();
        var rows = await conn.QueryAsync<DomainEvent>(
            new CommandDefinition(LoadSql, new { StreamId = streamId }, cancellationToken: ct));
        return rows.ToList();
    }

    public async Task AppendAsync(DomainEvent ev, int expectedVersion, CancellationToken ct = default)
    {
        if (ev.Version != expectedVersion + 1)
            throw new ConcurrencyException($"Ожидалась версия {expectedVersion + 1}, получена {ev.Version}");

        await using var conn = _factory.Create();
        await using var tx = await conn.BeginTransactionAsync(ct);

        try
        {
            await conn.ExecuteAsync(new CommandDefinition(AppendSql, new
            {
                ev.Id,
                ev.StreamId,
                ev.Version,
                ev.Type,
                Payload = ev.PayloadJson,
                ev.CreatedAt
            }, transaction: tx, cancellationToken: ct));
        }
        catch (PostgresException pg) when (pg.SqlState == "23505")
        {
            throw new ConcurrencyException($"Конфликт версий для потока {ev.StreamId}: версия {ev.Version} уже существует");
        }

        if (ev.Type == "order.created")
        {
            using var doc = System.Text.Json.JsonDocument.Parse(ev.PayloadJson);
            var root = doc.RootElement;
            await conn.ExecuteAsync(new CommandDefinition(ProjectCreatedSql, new
            {
                Id = ev.StreamId,
                Customer = root.GetProperty("customer").GetString()!,
                Amount = root.GetProperty("amount").GetDecimal(),
                ev.Version,
                Now = ev.CreatedAt
            }, transaction: tx, cancellationToken: ct));
        }
        else
        {
            var newStatus = ev.Type switch
            {
                "order.paid" => "paid",
                "order.shipped" => "shipped",
                "order.cancelled" => "cancelled",
                _ => throw new InvalidOperationException($"Неизвестный тип события: {ev.Type}")
            };

            await conn.ExecuteAsync(new CommandDefinition(ProjectStatusSql, new
            {
                Id = ev.StreamId,
                Status = newStatus,
                ev.Version,
                Now = ev.CreatedAt
            }, transaction: tx, cancellationToken: ct));
        }

        await tx.CommitAsync(ct);
    }

    // Задание 2: цикл повторов при конфликте версий (максимум 3 попытки)
    public async Task ExecuteWithRetryAsync(
        Guid streamId,
        Func<OrderAggregate, DomainEvent> command,
        int maxAttempts = 3,
        CancellationToken ct = default)
    {
        for (int attempt = 1; attempt <= maxAttempts; attempt++)
        {
            var history = await LoadStreamAsync(streamId, ct);
            var agg = OrderAggregate.Rehydrate(history);
            var ev = command(agg);

            try
            {
                await AppendAsync(ev, agg.Version, ct);
                Console.WriteLine($"[retry] команда {ev.Type} выполнена успешно с попытки {attempt} (v={ev.Version})");
                return;
            }
            catch (ConcurrencyException ex)
            {
                Console.WriteLine($"[retry] попытка {attempt}/{maxAttempts} конфликт: {ex.Message}");
                if (attempt == maxAttempts)
                    throw;
            }
        }
    }

    // Задание 5: полная пересборка проекции orders_rm с нуля из журнала events
    public async Task RebuildProjectionAsync(CancellationToken ct = default)
    {
        await using var conn = _factory.Create();
        await using var tx = await conn.BeginTransactionAsync(ct);

        await conn.ExecuteAsync(new CommandDefinition("TRUNCATE TABLE orders_rm;", transaction: tx, cancellationToken: ct));

        var allEvents = (await conn.QueryAsync<DomainEvent>(
            new CommandDefinition(LoadAllSql, transaction: tx, cancellationToken: ct))).ToList();

        var streams = allEvents.GroupBy(e => e.StreamId);
        int rebuiltCount = 0;

        foreach (var stream in streams)
        {
            var ordered = stream.OrderBy(e => e.Version).ToList();
            var agg = OrderAggregate.Rehydrate(ordered);
            var lastEvent = ordered.Last();

            await conn.ExecuteAsync(new CommandDefinition("""
                INSERT INTO orders_rm (id, customer, amount, status, version, updated_at)
                VALUES (@Id, @Customer, @Amount, @Status, @Version, @Now);
                """,
                new
                {
                    agg.Id,
                    agg.Customer,
                    agg.Amount,
                    agg.Status,
                    agg.Version,
                    Now = lastEvent.CreatedAt
                },
                transaction: tx,
                cancellationToken: ct));

            rebuiltCount++;
        }

        await tx.CommitAsync(ct);
        Console.WriteLine($"[rebuild] проекция orders_rm полностью пересобрана из {allEvents.Count} событий ({rebuiltCount} заказов)");
    }
}
