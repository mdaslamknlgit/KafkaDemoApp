using System;
using System.Text.Json;
using System.Threading.Tasks;
using Confluent.Kafka;

class Program
{
    static async Task Main(string[] args)
    {
        Console.Clear();
        var config = new ProducerConfig
        {
            BootstrapServers = "localhost:9092",
            Acks = Acks.All,
            EnableIdempotence = true,
            MessageSendMaxRetries = 5,
            RetryBackoffMs = 200
        };

        using var producer = new ProducerBuilder<string, string>(config).Build();

        Console.WriteLine("JSON Producer started...");
        Console.WriteLine("Enter OrderId (or type 'exit' to stop).");

        while (true)
        {
            Console.Write("OrderId: ");
            var orderId = Console.ReadLine();

            if (orderId == null || orderId.Trim().ToLower() == "exit")
                break;

            // Build enterprise JSON event
            var orderEvent = new
            {
                schemaVersion = "1.0",
                eventType = "OrderCreated",
                eventTime = DateTime.UtcNow.ToString("o"),
                traceId = Guid.NewGuid().ToString(),
                payload = new
                {
                    orderId = orderId,
                    amount = 100,
                    createdAt = DateTime.UtcNow.ToString("o")
                }
            };

            var json = JsonSerializer.Serialize(orderEvent);

            try
            {
                var message = new Message<string, string>
                {
                    Key = orderId,       // partitioning + ordering guarantee
                    Value = json
                };

                var delivery = await producer.ProduceAsync("orders", message);

                Console.WriteLine($"Delivered to {delivery.TopicPartitionOffset}");
            }
            catch (ProduceException<string, string> ex)
            {
                Console.WriteLine($"Producer error: {ex.Message}");
            }
        }

        Console.WriteLine("Producer stopped.");
    }
}
