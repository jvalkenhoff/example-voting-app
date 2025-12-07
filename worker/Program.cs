using VotingAppWorker;

var builder = Host.CreateApplicationBuilder(args);

// Adds the postgresoptions class and binds it to appsettings.json
builder.Services
    .AddOptions<PostgresOptions>()
    .Bind(builder.Configuration.GetSection("Postgres"))
    .ValidateDataAnnotations()
    .ValidateOnStart();

// Adds the redisoptions class and binds it to appsettings.json
builder.Services
    .AddOptions<RedisOptions>()
    .Bind(builder.Configuration.GetSection("Redis"))
    .ValidateDataAnnotations()
    .ValidateOnStart();

builder.Services.AddHostedService<Worker>();

var host = builder.Build();
host.Run();
