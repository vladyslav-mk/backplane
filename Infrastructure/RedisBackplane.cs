using Backplane.Abstractions;
using Backplane.Common;
using StackExchange.Redis;

namespace Backplane.Infrastructure;

public class RedisBackplane(
    IConfiguration configuration,
    ILogger<RedisBackplane> logger)
    : IClusterBackplane
{
    private readonly IConfiguration _configuration = configuration;
    private readonly ILogger<RedisBackplane> _logger = logger;

    private readonly SemaphoreSlim _connectionLock = new(initialCount: 1, maxCount: 1);
    private ConnectionMultiplexer? _connection = null;
    private ISubscriber? _subscriberConnection = null;

    private bool _isDisposed = false;

    public async Task Subscribe(
        string channelName,
        Action<ClusterBackplaneMessage> onIncomingMessageHandler,
        CancellationToken cancellationToken = default)
    {
        if (string.IsNullOrWhiteSpace(channelName))
            throw new ArgumentException($"Cannot proceed subscription due to invalid value of {nameof(channelName)} argument.");

        var channel = new RedisChannel(channelName, RedisChannel.PatternMode.Literal);

        var connection = await EstablishConnection(cancellationToken);
        await connection.SubscribeAsync(channel, (_, value) =>
        {
            var message = GetMessageFromRedisValue(value);
            if (message is null)
                return;

            try
            {
                onIncomingMessageHandler(message);
            }
            catch (Exception ex)
            {
                _logger.LogWarning(ex, "An error occurred in subscriber handler for channel \"{Channel}\".", channel);
            }
        });
    }

    public async Task Publish(
        string channelName,
        ClusterBackplaneMessage message,
        CancellationToken cancellationToken = default)
    {
        var value = GetRedisValueFromMessage(message);
        if (value.IsNull)
            return;

        var connection = await EstablishConnection(cancellationToken);
        var channel = new RedisChannel(channelName, RedisChannel.PatternMode.Literal);

        await connection.PublishAsync(channel, value);
    }

    private async Task<ISubscriber> EstablishConnection(CancellationToken cancellationToken = default)
    {
        await _connectionLock.WaitAsync(cancellationToken);

        try
        {
            if (_connection is not null && _subscriberConnection is not null)
                return _subscriberConnection;

            cancellationToken.ThrowIfCancellationRequested();

            if (_connection is null)
            {
                if (_subscriberConnection is not null)
                {
                    try
                    {
                        await _subscriberConnection.UnsubscribeAllAsync();
                    }
                    catch (Exception ex)
                    {
                        _logger.LogError(ex, "Failed to unsubscribe while establishing connection to Redis.");
                    }
                    finally
                    {
                        _subscriberConnection = null;
                    }
                }

                _connection = await ConnectionMultiplexer.ConnectAsync(GetConfigurationOptions());
            }

            _subscriberConnection = _connection.GetSubscriber();
            return _subscriberConnection;
        }
        finally
        {
            _connectionLock.Release();
        }
    }

    private async Task TerminateConnection(CancellationToken cancellationToken = default)
    {
        await _connectionLock.WaitAsync(cancellationToken);

        try
        {
            if (_connection is null && _subscriberConnection is null)
                return;

            cancellationToken.ThrowIfCancellationRequested();

            var subscriberConnection = _subscriberConnection;
            _subscriberConnection = null;
            var connection = _connection;
            _connection = null;

            if (subscriberConnection is not null)
            {
                try
                {
                    await subscriberConnection.UnsubscribeAllAsync();
                }
                catch (Exception ex)
                {
                    _logger.LogError(ex, "Failed to unsubscribe while terminating connection to Redis.");
                }
            }

            if (connection is not null)
            {
                try
                {
                    await connection.DisposeAsync();
                }
                catch (Exception ex)
                {
                    _logger.LogError(ex, "Failed to dispose connection to Redis.");
                }
            }
        }
        finally
        {
            _connectionLock.Release();
        }
    }

    public async ValueTask DisposeAsync()
    {
        if (Interlocked.Exchange(ref _isDisposed, true))
            return;

        GC.SuppressFinalize(this);

        await TerminateConnection();
    }

    private ConfigurationOptions GetConfigurationOptions()
    {
        var connectionString = _configuration.GetConnectionString("RedisConnectionString");

        if (string.IsNullOrWhiteSpace(connectionString))
            throw new InvalidOperationException("Connection string for Redis-based cluster backplane is missing or empty.");

        return ConfigurationOptions.Parse(connectionString);
    }

    private ClusterBackplaneMessage? GetMessageFromRedisValue(RedisValue value)
    {
        try
        {
            return ClusterBackplaneMessage.FromByteArray(value);
        }
        catch (Exception e)
        {
            _logger.LogWarning(e, $"An error occurred while converting {nameof(RedisValue)} into {nameof(ClusterBackplaneMessage)}");
        }

        return null;
    }

    private RedisValue GetRedisValueFromMessage(ClusterBackplaneMessage message)
    {
        try
        {
            return message.ToByteArray();
        }
        catch (Exception e)
        {
            _logger.LogWarning(e, $"An error occurred while converting {nameof(ClusterBackplaneMessage)} into {nameof(RedisValue)}");
        }

        return RedisValue.Null;
    }
}
