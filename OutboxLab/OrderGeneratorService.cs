public class OrderGeneratorService : BackgroundService
{
    private readonly OrderWriter _writer;
    private readonly string[] _customers = ["Ivanov", "Petrova", "Smirnov", "Kuznetsova"];

    public OrderGeneratorService(OrderWriter writer) => _writer = writer;

    protected override async Task ExecuteAsync(CancellationToken ct)
    {
        using var timer = new PeriodicTimer(TimeSpan.FromSeconds(10));
        while (await timer.WaitForNextTickAsync(ct))
        {
            var customer = _customers[Random.Shared.Next(_customers.Length)];
            var amount = Random.Shared.Next(100, 10_000);
            await _writer.CreateOrderAsync(customer, amount, ct);
            Console.WriteLine($"[generator] заказ для {customer} ({amount} RUB) + событие в outbox");
        }
    }
}
