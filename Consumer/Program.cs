using System;
using System.Text.Json;
using Confluent.Kafka;

class Program
{
    private const string MainTopic = "orders";
    private const string RetryTopic = "orders-retry";
    private const string DlqTopic = "orders-dlq";

    static void Main(string[] args)
    {
        Console.Clear();
        var consumerConfig = new ConsumerConfig
        {
            BootstrapServers = "localhost:9092",
            GroupId = "orders-processor",
            AutoOffsetReset = AutoOffsetReset.Earliest,
            EnableAutoCommit = false
        };

        using var consumer = new ConsumerBuilder<string, string>(consumerConfig).Build();

        var producerConfig = new ProducerConfig
        {
            BootstrapServers = "localhost:9092",
            Acks = Acks.All,
            EnableIdempotence = true
        };

        using var producer = new ProducerBuilder<string, string>(producerConfig).Build();

        consumer.Subscribe(MainTopic);

        Console.WriteLine("JSON Consumer started...");
        Console.WriteLine("Listening on topic: orders");

        while (true)
        {
            try
            {
                var result = consumer.Consume();

                var key = result.Message.Key;
                var json = result.Message.Value;

                var orderEvent = JsonSerializer.Deserialize<OrderEvent>(json);

                Console.WriteLine(
                    $"Processing OrderId: {orderEvent.payload.orderId}, TraceId: {orderEvent.traceId}"
                );

                // Simulate business logic:
                ProcessOrder(orderEvent);

                consumer.Commit(result);
            }
            catch (Exception ex)
            {
                Console.WriteLine($"Error processing message: {ex.Message}");

                // Send to retry
                var failedRecord = consumer.Consume();
                SendToRetry(producer, failedRecord.Message.Key, failedRecord.Message.Value);

                consumer.Commit();
            }
        }
    }

    static void ProcessOrder(OrderEvent orderEvent)
    {
        // Dummy business logic
        Console.WriteLine($"Order processed successfully: {orderEvent.payload.orderId}");
    }

    static void SendToRetry(IProducer<string, string> producer, string key, string value)
    {
        Console.WriteLine("Sending message to retry topic...");

        producer.Produce(
            RetryTopic,
            new Message<string, string> { Key = key, Value = value }
        );

        Console.WriteLine("Message sent to retry topic.");
    }
}

public class OrderEvent
{
    public string schemaVersion { get; set; }
    public string eventType { get; set; }
    public string eventTime { get; set; }
    public string traceId { get; set; }
    public OrderPayload payload { get; set; }
}

public class OrderPayload
{
    public string orderId { get; set; }
    public int amount { get; set; }
    public string createdAt { get; set; }
}
