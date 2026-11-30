public class EsDemoRunner : BackgroundService
{
    private readonly EventStoreRepository _repo;

    public EsDemoRunner(EventStoreRepository repo) => _repo = repo;

    protected override async Task ExecuteAsync(CancellationToken ct)
    {
        await Task.Delay(2000, ct);

        Console.WriteLine("\n=== ЗАДАНИЕ 1: Событие OrderShipped с expectedVersion = 1 ===");
        var shipOrderId = Guid.NewGuid();
        var agg1 = new OrderAggregate();
        await _repo.AppendAsync(agg1.Create(shipOrderId, "Ivanov", 2900), expectedVersion: 0, ct);

        var stream1 = await _repo.LoadStreamAsync(shipOrderId, ct);
        var loaded1 = OrderAggregate.Rehydrate(stream1);
        await _repo.AppendAsync(loaded1.Ship("TRACK-1001"), expectedVersion: 1, ct);
        Console.WriteLine($"[demo] заказ {shipOrderId} отгружен с expectedVersion=1 -> версия 2, статус в orders_rm = shipped");

        Console.WriteLine("\n=== ЗАДАНИЕ 2: Цикл повторов при конфликте версий (до 3 попыток) ===");
        var retryOrderId = Guid.NewGuid();
        var agg2 = new OrderAggregate();
        await _repo.AppendAsync(agg2.Create(retryOrderId, "Petrova", 7400), expectedVersion: 0, ct);

        var taskPay = _repo.ExecuteWithRetryAsync(retryOrderId, a => a.Pay(), maxAttempts: 3, ct);
        var taskShip = _repo.ExecuteWithRetryAsync(retryOrderId, a => a.Ship("TRACK-2002"), maxAttempts: 3, ct);
        await Task.WhenAll(taskPay, taskShip);

        Console.WriteLine("\n=== ЗАДАНИЕ 5 (*): Полная пересборка проекции orders_rm из журнала (rebuild) ===");
        await _repo.RebuildProjectionAsync(ct);
    }
}
