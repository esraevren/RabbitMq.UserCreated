using Bus.Shared;
using Bus.Shared.Events;

namespace RabbitMQApp.API.Services
{
    public class UserService
    {
        private readonly IBusService _busService;

        public UserService(IBusService busService)
        {
            _busService = busService;
        }

        public async Task CreateUser()
        {
            foreach (int i in Enumerable.Range(1, 10).ToList())
            {
                await _busService.PublishWithNoAck(new UserCreatedEvent(i, "ahmet16", "ahmet16@outlook.com", "555 555 55 55"));
            }
        }
    }
}