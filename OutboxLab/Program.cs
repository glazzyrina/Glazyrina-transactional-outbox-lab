using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;

var builder = Host.CreateApplicationBuilder(args);

builder.Services.AddSingleton(new DbConnectionFactory(
    builder.Configuration.GetConnectionString("Postgres")!));
builder.Services.AddSingleton<RabbitPublisher>();
builder.Services.AddSingleton<OrderWriter>();

builder.Services.AddHostedService<DbInitializer>();
builder.Services.AddHostedService<OrderGeneratorService>();
builder.Services.AddHostedService<OutboxRelay>();
builder.Services.AddHostedService<OutboxCleanupService>();

await builder.Build().RunAsync();
