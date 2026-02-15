using Bus.Shared;
using Bus.Shared.Options;
using Microsoft.Extensions.Options;
using RabbitMQApp.API.Services;

var builder = WebApplication.CreateBuilder(args);

// Add services to the container.

builder.Services.AddControllers();
// Learn more about configuring Swagger/OpenAPI at https://aka.ms/aspnetcore/swashbuckle
builder.Services.AddEndpointsApiExplorer();
builder.Services.AddSwaggerGen();

builder.Services.Configure<ServiceBusOption>(
    builder.Configuration.GetSection(nameof(ServiceBusOption)));

builder.Services.AddSingleton<ServiceBusOption>(sp =>
{
    IOptions<ServiceBusOption> optionsServiceBus = sp.GetRequiredService<IOptions<ServiceBusOption>>();
    return optionsServiceBus.Value;
});
builder.Services.AddScoped<UserService>();
builder.Services.AddSingleton<IBusService, RabbitMqBusService>(sp =>
{
    ServiceBusOption serviceBusOptions = sp.GetRequiredService<ServiceBusOption>();

    RabbitMqBusService rabbitMqBus = new RabbitMqBusService(serviceBusOptions);
    rabbitMqBus.Init().Wait();
    return rabbitMqBus;
});

var app = builder.Build();

// Configure the HTTP request pipeline.
if (app.Environment.IsDevelopment())
{
    app.UseSwagger();
    app.UseSwaggerUI();
}

app.UseHttpsRedirection();

app.UseAuthorization();

app.MapControllers();

app.MapPost("/api/users", async (UserService userService) =>
{

    await userService.CreateUser();

    return Results.Ok();

})
.WithName("create user");

app.Run();
