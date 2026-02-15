using Bus.Shared;
using Bus.Shared.Events;
using RabbitMQ.Client;
using RabbitMQ.Client.Events;
using System;
using System.Collections.Generic;
using System.Linq;
using System.Text;
using System.Text.Json;
using System.Threading.Tasks;

namespace WorkerService.Consumers
{
    //Singleton > Scoped > Transient
    public class UserCreatedEventConsumer : BackgroundService
    {
        //  hooks
        private IChannel? _channel;
        private readonly IBusService _busService;

        public UserCreatedEventConsumer(IBusService busService)
        {
            _busService = busService;
        }

        public override async Task StartAsync(CancellationToken cancellationToken)
        {
            _channel = await _busService.CreateChannel();
            //prefetch count
            await _channel.BasicQosAsync(0, 4, true, cancellationToken);

            string exchangeName = RabbitMqBusService.GetExchangeName<UserCreatedEvent>();
            await _channel!.QueueDeclareAsync("worker-service-1.event-queue", true, false, false, null, cancellationToken: cancellationToken);


            await _channel.QueueBindAsync("worker-service-1.event-queue", exchangeName, string.Empty, null, cancellationToken: cancellationToken);
            await base.StartAsync(cancellationToken);
        }

        //gracefully shutdown
        public override async Task StopAsync(CancellationToken cancellationToken)
        {
            await _channel!.DisposeAsync();
            await base.StopAsync(cancellationToken);
        }

        protected override async Task ExecuteAsync(CancellationToken stoppingToken)
        {
            AsyncEventingBasicConsumer consumer = new AsyncEventingBasicConsumer(_channel!);

            consumer.ReceivedAsync += Consumer_ReceivedAsync;

            await _channel!.BasicConsumeAsync("worker-service-1.event-queue", false, "worker-service-1-consumer.tag",
                 consumer, cancellationToken: stoppingToken);

            //push ( rabbbitMQ)
            //pull (Kafka,Redis)
        }

        private async Task Consumer_ReceivedAsync(object sender, BasicDeliverEventArgs args)
        {
            try
            {
                string eventAsJsonString = System.Text.Encoding.UTF8.GetString(args.Body.ToArray());


                UserCreatedEvent? userCreatedEvent = JsonSerializer.Deserialize<UserCreatedEvent>(eventAsJsonString);
                Console.WriteLine($"Worker Service 1: {userCreatedEvent?.UserId} - {userCreatedEvent?.Email}");

                await _channel!.BasicAckAsync(args.DeliveryTag, true);

            }
            catch (Exception)
            {
                //requeue true olduğundan exception durumunda mesaj kuyruğa geri döner
                await _channel!.BasicRejectAsync(args.DeliveryTag, true);
            }
        }
    }
}
