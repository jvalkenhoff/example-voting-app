using Microsoft.Extensions.Options;
using Npgsql;
using StackExchange.Redis;
using System.Data.Common;
using System.Net.Sockets;
using System.Text.Json;

namespace VotingAppWorker
{
    public class Worker : BackgroundService
    {
        private readonly ILogger<Worker> _logger;
        private readonly PostgresOptions _postgres;
        private readonly RedisOptions _redis;

        public Worker(
            ILogger<Worker> logger,
            IOptions<PostgresOptions> pgOptions,
            IOptions<RedisOptions> redisOptions
            )
        {
            _logger = logger;
            _postgres = pgOptions.Value;
            _redis = redisOptions.Value;
        }

        // Represents JSON payload received from redis
        private record VoteMessage(string voterId, string vote);

        // Opens a postgres connection with retry logic
        // Should create the votes table before returning
        private async Task<NpgsqlConnection> OpenDbConnectionAsync(string connString, CancellationToken ct)
        {
            while (!ct.IsCancellationRequested)
            {
                try
                {
                    var connection = new NpgsqlConnection(connString);
                    await connection.OpenAsync(ct);

                    _logger.LogInformation("Connected to DB");

                    // Create vote table here
                    await using var command = connection.CreateCommand();
                    command.CommandText = @"CREATE TABLE IF NOT EXISTS votes (
                            id VARCHAR(255) PRIMARY KEY,
                            vote VARCHAR(255) NOT NULL
                        )";

                    await command.ExecuteNonQueryAsync(ct);

                    return connection;
                }

                // Retry on network or db errors
                catch (Exception ex) when (ex is SocketException || ex is DbException)
                {
                    _logger.LogWarning(ex, "Waiting for DB...");
                    await Task.Delay(1000, ct);
                }
            }

            // throw when stopping 
            throw new OperationCanceledException(ct);
        }

        // Opens redis connection
        private async Task<ConnectionMultiplexer> OpenRedisConnectionAsync(string connString, CancellationToken ct)
        {
            while (!ct.IsCancellationRequested)
            {
                try
                {
                    _logger.LogInformation("Connecting to redis...");
                    var conn = await ConnectionMultiplexer.ConnectAsync(connString);
                    _logger.LogInformation("Connected to redis");
                    return conn;
                    
                } 
                // Retries on connection failures
                catch (RedisConnectionException ex)
                {
                    _logger.LogWarning(ex, "Waiting for redis...");
                    await Task.Delay(1000, ct);
                }
            }

            // throw when stopping
            throw new OperationCanceledException(ct);
        }

        // Inserts or updates the votes table
        // uses an upsert on the primary key
        private static async Task UpdateVoteAsync(
            NpgsqlConnection connection, 
            string voterId, 
            string vote, 
            CancellationToken ct)
        {
            await using var command = connection.CreateCommand();
            command.CommandText = @"
                INSERT INTO votes (id, vote) 
                VALUES (@id, @vote)
                ON CONFLICT (id)
                DO UPDATE SET vote = EXCLUDED.vote";

            command.Parameters.AddWithValue("@id", voterId);
            command.Parameters.AddWithValue("@vote", vote);

            await command.ExecuteNonQueryAsync(ct);
        }

        // attempts to get a single vote from redis
        // updates the vote in postgres
        // uses ping to keep connection warm
        private async Task<DateTimeOffset> ProcessMessageOrPingAsync(
            IDatabase redis,
            NpgsqlConnection postgresConn,
            JsonSerializerOptions options,
            DateTimeOffset lastPing,
            CancellationToken ct)
        {
            var newLastPing = lastPing;

            // pop the next vote from the left in redis
            var json = await redis.ListLeftPopAsync("votes");
            if (json.HasValue)
            {
                VoteMessage? msg = null;
                try
                {
                    // deserialize json into VoteMessage
                    msg = JsonSerializer.Deserialize<VoteMessage>(json.ToString(), options);
                }
                catch (JsonException ex)
                {
                    _logger.LogError(ex, "Failed to deserialize vote message: {Json}", json.ToString());
                }

                if (msg is not null)
                {
                    // upserts vote in postgres
                    await UpdateVoteAsync(postgresConn, msg.voterId, msg.vote, ct);
                }
            }

            // Keeps connection warm
            else if ((DateTimeOffset.UtcNow - lastPing) > TimeSpan.FromMinutes(1))
            {
                await using var keepAlive = postgresConn.CreateCommand();
                keepAlive.CommandText = "SELECT 1";
                await keepAlive.ExecuteNonQueryAsync(ct);
                newLastPing = DateTimeOffset.UtcNow;
            }

            return newLastPing;
        }


        protected override async Task ExecuteAsync(CancellationToken stoppingToken)
        {
            _logger.LogInformation("Using Postgres at {Host}:{Port}", _postgres.Host, _postgres.Port);
            _logger.LogInformation("Using Redis at {Host}:{Port}", _redis.Host, _redis.Port);

            // connection strings
            var postgresString = $"Host={_postgres.Host};Port={_postgres.Port};Username={_postgres.Username};Password={_postgres.Password};Database={_postgres.Database}";
            var redisString = $"{_redis.Host}:{_redis.Port}";

            NpgsqlConnection? postgresConn = null;
            ConnectionMultiplexer? redisConn = null;
            IDatabase? redis = null;

            // tracks postgres ping
            var lastPing = DateTimeOffset.UtcNow;


            var options = new JsonSerializerOptions { PropertyNameCaseInsensitive = true };

            try
            {
                // Initial connections for postgres and redis
                redisConn = await OpenRedisConnectionAsync(redisString, stoppingToken);
                postgresConn = await OpenDbConnectionAsync(postgresString, stoppingToken);
                redis = redisConn.GetDatabase();

                _logger.LogInformation("Worker started");

                // Main processing loop
                while (!stoppingToken.IsCancellationRequested)
                {
                    if (_logger.IsEnabled(LogLevel.Information))
                    {
                        _logger.LogInformation("Worker running at: {time}", DateTimeOffset.Now);
                    }

                    // delay to avoid busy loops
                    await Task.Delay(1000, stoppingToken);

                    try
                    {
                        // Message processing
                        lastPing = await ProcessMessageOrPingAsync(
                            redis!, 
                            postgresConn!, 
                            options, 
                            lastPing, 
                            stoppingToken);
                    }
                    catch (RedisConnectionException ex)
                    {
                        // Reconnects redis on connection lost
                        _logger.LogWarning(ex, "Redis connection lost; Reconnecting...");

                        if (redisConn is not null)
                        {
                            redisConn.Dispose();
                        }
                        
                        redisConn = await OpenRedisConnectionAsync(redisString, stoppingToken);
                        redis = redisConn.GetDatabase();
                    }
                    catch (DbException ex)
                    {
                        // reconnects postgres
                        _logger.LogWarning(ex, "Postgres error; reconnecting...");

                        if (postgresConn is not null)
                        {
                            await postgresConn.CloseAsync();
                        }

                        postgresConn = await OpenDbConnectionAsync(postgresString, stoppingToken);
                    }
                }
            } finally
            {
                // Clean shutdown on stopping
                if (postgresConn is not null)
                {
                    await postgresConn.DisposeAsync();
                }

                if (redisConn is not null)
                {
                    await redisConn.CloseAsync();
                }

                _logger.LogInformation("Worker Stopping...");
            }
        }
    }
}
