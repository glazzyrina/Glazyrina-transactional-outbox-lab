using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;

var builder = Host.CreateApplicationBuilder(args);

builder.Services.AddSingleton(new DbConnectionFactory(
    builder.Configuration.GetConnectionString("Postgres")!));
builder.Services.AddSingleton<RabbitPublisher>();
builder.Services.AddSingleton<EventStoreRepository>();

builder.Services.AddHostedService<EsDbInitializer>();
builder.Services.AddHostedService<EsDemoRunner>();
builder.Services.AddHostedService<EventRelay>();
builder.Services.AddHostedService<AuditEventSubscriber>();

await builder.Build().RunAsync();
