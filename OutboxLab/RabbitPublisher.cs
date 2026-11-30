using System.Text;
using Microsoft.Extensions.Configuration;
using RabbitMQ.Client;

public class RabbitPublisher : IDisposable
{
    private readonly IConnection _connection;
    private readonly IModel _channel;

    public RabbitPublisher(IConfiguration config)
    {
        var factory = new ConnectionFactory
        {
            HostName = config["RabbitMq:Host"] ?? "localhost",
            UserName = config["RabbitMq:UserName"] ?? "rabbit",
            Password = config["RabbitMq:Password"] ?? "rabbit"
        };
        _connection = factory.CreateConnection();
        _channel = _connection.CreateModel();

        _channel.QueueDeclare(
            queue: "orders.events",
            durable: true,
            exclusive: false,
            autoDelete: false);
    }

    public void Publish(string type, string json)
    {
        var props = _channel.CreateBasicProperties();
        props.Persistent = true;   // сообщение переживает перезапуск брокера
        props.Type = type;

        _channel.BasicPublish(
            exchange: "",
            routingKey: "orders.events",
            basicProperties: props,
            body: Encoding.UTF8.GetBytes(json));
    }

    public void Dispose()
    {
        _channel.Dispose();
        _connection.Dispose();
    }
}
