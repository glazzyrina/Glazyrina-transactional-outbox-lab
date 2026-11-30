using Dapper;
using Npgsql;

public class OrderWriter
{
    private readonly DbConnectionFactory _factory;

    public OrderWriter(DbConnectionFactory factory) => _factory = factory;

    private const string Sql = """
        INSERT INTO orders (id, customer, amount, status)
        VALUES (@Id, @Customer, @Amount, 'created')
        ON CONFLICT (id) DO NOTHING;

        INSERT INTO outbox_messages (id, order_id, type, payload)
        VALUES (
            @EventId,
            @Id,
            'order.created',
            jsonb_build_object(
                'eventId',   @EventId,
                'orderId',   @Id,
                'customer',  @Customer,
                'amount',    @Amount,
                'createdAt', now()
            )
        )
        ON CONFLICT (order_id) DO NOTHING;
        """;

    public async Task CreateOrderAsync(string customer, decimal amount, CancellationToken ct = default, Guid? customOrderId = null)
    {
        var orderId = customOrderId ?? Guid.NewGuid();
        var eventId = Guid.NewGuid();

        await using var conn = _factory.Create();
        await using var tx = await conn.BeginTransactionAsync(ct);

        await conn.ExecuteAsync(new CommandDefinition(
            Sql,
            new { Id = orderId, EventId = eventId, Customer = customer, Amount = amount },
            transaction: tx,
            cancellationToken: ct));

        await tx.CommitAsync(ct);
    }
}
