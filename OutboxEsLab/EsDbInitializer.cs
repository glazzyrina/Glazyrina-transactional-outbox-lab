using Dapper;

public class EsDbInitializer : BackgroundService
{
    private readonly DbConnectionFactory _factory;

    public EsDbInitializer(DbConnectionFactory factory) => _factory = factory;

    private const string Sql = """
        CREATE TABLE IF NOT EXISTS events (
            seq          bigserial PRIMARY KEY,
            id           uuid NOT NULL UNIQUE,
            stream_id    uuid NOT NULL,
            stream_type  text NOT NULL,
            version      int  NOT NULL,
            type         text NOT NULL,
            payload      jsonb NOT NULL,
            created_at   timestamptz NOT NULL DEFAULT now(),
            UNIQUE (stream_id, version)
        );

        CREATE INDEX IF NOT EXISTS ix_events_stream ON events (stream_id, version);

        CREATE TABLE IF NOT EXISTS orders_rm (
            id          uuid PRIMARY KEY,
            customer    text NOT NULL,
            amount      numeric(10,2) NOT NULL,
            status      text NOT NULL,
            version     int  NOT NULL,
            updated_at  timestamptz NOT NULL
        );

        CREATE TABLE IF NOT EXISTS dispatch_cursor (
            id        int PRIMARY KEY,
            last_seq  bigint NOT NULL
        );

        ALTER TABLE dispatch_cursor DROP CONSTRAINT IF EXISTS dispatch_cursor_id_check;

        INSERT INTO dispatch_cursor (id, last_seq)
        VALUES (1, 0), (2, 0)
        ON CONFLICT DO NOTHING;
        """;

    protected override async Task ExecuteAsync(CancellationToken ct)
    {
        await using var conn = _factory.Create();
        await conn.ExecuteAsync(Sql);
        Console.WriteLine("[es-db] схема Event Sourcing обновлена (2 курсора)");
    }
}
