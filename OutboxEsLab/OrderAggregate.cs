using System.Text.Json;

public record DomainEvent(
    Guid Id,
    Guid StreamId,
    int Version,
    string Type,
    string PayloadJson,
    DateTime CreatedAt);

public class ConcurrencyException(string msg) : Exception(msg);

public class OrderAggregate
{
    public Guid Id { get; private set; }
    public string Customer { get; private set; } = "";
    public decimal Amount { get; private set; }
    public string Status { get; private set; } = "new";
    public int Version { get; private set; } = 0;

    public static OrderAggregate Rehydrate(IEnumerable<DomainEvent> events)
    {
        var agg = new OrderAggregate();
        foreach (var e in events) agg.Apply(e);
        return agg;
    }

    public void Apply(DomainEvent e)
    {
        using var doc = JsonDocument.Parse(e.PayloadJson);
        var root = doc.RootElement;
        switch (e.Type)
        {
            case "order.created":
                Id = e.StreamId;
                Customer = root.GetProperty("customer").GetString()!;
                Amount = root.GetProperty("amount").GetDecimal();
                Status = "created";
                break;
            case "order.paid":
                Status = "paid";
                break;
            case "order.shipped":
                Status = "shipped";
                break;
            case "order.cancelled":
                Status = "cancelled";
                break;
        }
        Version = e.Version;
    }

    public DomainEvent Create(Guid id, string customer, decimal amount)
    {
        if (Version != 0) throw new InvalidOperationException("Заказ уже создан");
        var payload = JsonSerializer.Serialize(new { eventId = Guid.NewGuid(), orderId = id, customer, amount });
        return new(Guid.NewGuid(), id, 1, "order.created", payload, DateTime.UtcNow);
    }

    public DomainEvent Pay()
    {
        if (Status != "created") throw new InvalidOperationException($"Нельзя оплатить из статуса {Status}");
        var payload = JsonSerializer.Serialize(new { eventId = Guid.NewGuid(), orderId = Id, amount = Amount });
        return new(Guid.NewGuid(), Id, Version + 1, "order.paid", payload, DateTime.UtcNow);
    }

    public DomainEvent Ship(string trackingNumber)
    {
        if (Status != "created" && Status != "paid")
            throw new InvalidOperationException($"Нельзя отгрузить из статуса {Status}");
        var payload = JsonSerializer.Serialize(new { eventId = Guid.NewGuid(), orderId = Id, trackingNumber });
        return new(Guid.NewGuid(), Id, Version + 1, "order.shipped", payload, DateTime.UtcNow);
    }

    public DomainEvent Cancel(string reason)
    {
        if (Status != "created") throw new InvalidOperationException($"Нельзя отменить из статуса {Status}");
        var payload = JsonSerializer.Serialize(new { eventId = Guid.NewGuid(), orderId = Id, reason });
        return new(Guid.NewGuid(), Id, Version + 1, "order.cancelled", payload, DateTime.UtcNow);
    }
}
