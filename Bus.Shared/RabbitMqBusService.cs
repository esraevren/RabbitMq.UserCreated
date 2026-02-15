using Bus.Shared.Events;
using Bus.Shared.Options;
using Microsoft.VisualBasic.FileIO;
using RabbitMQ.Client;
using System.Text.Json;

namespace Bus.Shared
{
    public class RabbitMqBusService : IBusService
    {
        private IConnection? _connection;
        private readonly ServiceBusOption _busOption;
        private IChannel? _channelWithAck;
        private IChannel? _channelWithNoAck;
        public static Dictionary<object, string> ExchangeList = new();

        public RabbitMqBusService(ServiceBusOption busOption)
        {
            _busOption = busOption;
        }

        public async Task Init()
        {
            //Factory Method Design method
            ConnectionFactory connectionFactory = new ConnectionFactory
            {
                Uri = new Uri(_busOption.RabbitMqConnectionString)
            };
            _connection = await connectionFactory.CreateConnectionAsync();

            _channelWithAck = await _connection!.CreateChannelAsync(new CreateChannelOptions(true, true));
            _channelWithNoAck = await _connection!.CreateChannelAsync();
        }
        public async Task PublishWithNoAck<T>(T message) where T : BaseEvent
        {
            //Act No, No Retry
            //At-Most once
            //fire and forget

            string exchangeName = GetExchangeName<UserCreatedEvent>();

            await _channelWithNoAck.ExchangeDeclareAsync(exchangeName, ExchangeType.Fanout, true, false, null);

            // type => json string => binary data

            string eventAsJsonData = JsonSerializer.Serialize(message);

            byte[] body = System.Text.Encoding.UTF8.GetBytes(eventAsJsonData);


            // create properties

            BasicProperties properties = new BasicProperties
            {
                Persistent = true
            };

            await _channelWithNoAck.BasicPublishAsync(exchangeName, string.Empty, false, properties, body);
        }

        public async Task PublishWithAck<T>(T message) where T : BaseEvent
        {
            //Act Yes, Yes Retry
            //At-Least once

            string exchangeName = GetExchangeName<UserCreatedEvent>();

            await _channelWithAck.ExchangeDeclareAsync(exchangeName, ExchangeType.Fanout, true, false, null);

            // type => json string => binary data

            string eventAsJsonData = JsonSerializer.Serialize(message);

            byte[] body = System.Text.Encoding.UTF8.GetBytes(eventAsJsonData);


            // create properties

            BasicProperties properties = new BasicProperties
            {
                Persistent = true
            };

            const int maxRetries = 3;
            int attempt = 0;

            while (attempt < maxRetries)
            {
                try
                {
                    attempt++;
                    await
                        _channelWithAck.BasicPublishAsync(exchangeName, string.Empty, true, properties, body);
                    break;
                }
                catch (Exception) when (attempt < maxRetries)
                {
                    await Task.Delay(TimeSpan.FromSeconds(Math.Pow(2, attempt - 1)));
                }
            }
        }

        public static string GetExchangeName<T>()
        {
            return $"{typeof(T).Name.ToLower()}-exchange";
        }

        public async Task CreateExchanges()
        {
            IChannel channel = await _connection!.CreateChannelAsync();
            foreach (KeyValuePair<object, string> exchange in ExchangeList)
            {
                await channel.ExchangeDeclareAsync(exchange.Value, ExchangeType.Fanout, true, false, null);
            }
            await channel.DisposeAsync();
        }

        public Task<IChannel> CreateChannel()
        {
            return _connection!.CreateChannelAsync();
        }

    }
}