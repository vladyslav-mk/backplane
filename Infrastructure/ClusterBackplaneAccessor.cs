using Backplane.Abstractions;
using Backplane.Common;
using Backplane.Utils;
using Polly;
using Polly.Retry;
using Polly.Timeout;
using System.Threading.Channels;

namespace Backplane.Infrastructure;

public class ClusterBackplaneAccessor
{
    private const string BackplaneChannelName = "cluster-backplane";
    private readonly string _instanceId = ClusterWideUniqueIdGenerator.Next;

    private readonly IClusterBackplane _backplane;
    private readonly Channel<ClusterBackplaneMessage> _channel;
    private readonly ILogger<ClusterBackplaneAccessor> _logger;

    public ClusterBackplaneAccessor(
        IClusterBackplane backplane,
        Channel<ClusterBackplaneMessage> channel,
        ILogger<ClusterBackplaneAccessor> logger)
    {
        _backplane = backplane;
        _channel = channel;
        _logger = logger;
    }

    public async Task Subscribe(CancellationToken cancellationToken = default)
    {
        var pipeline = new ResiliencePipelineBuilder()
            .AddRetry(new RetryStrategyOptions
            {
                ShouldHandle = new PredicateBuilder().Handle<Exception>(),
                Delay = TimeSpan.FromSeconds(1),
                UseJitter = true,
                BackoffType = DelayBackoffType.Constant,
                MaxRetryAttempts = 3,
                OnRetry = OnSubscriptionRetry,
            })
            .AddTimeout(new TimeoutStrategyOptions
            {
                Timeout = TimeSpan.FromSeconds(3),
                OnTimeout = OnSubscriptionTimeout,
            })
            .Build();

        try
        {
            await pipeline.ExecuteAsync(async (ct) =>
            {
                await _backplane.Subscribe(BackplaneChannelName, HandleIncomingMessage, ct);
            },
            cancellationToken);
        }
        catch (Exception ex)
        {
            _logger.LogError(ex, "Failed to subscribe to backplane on channel {BackplaneChannel}.", BackplaneChannelName);
        }
    }

    public async Task PublishRefreshToursCache(CancellationToken cancellationToken = default)
    {
        var message = new ClusterBackplaneMessage
        {
            Action = ClusterBackplaneMessageAction.RefreshToursCache,
            SourceId = _instanceId,
        };

        await Publish(message, cancellationToken);
    }

    private ValueTask OnSubscriptionRetry(OnRetryArguments<object> arguments)
    {
        _logger.LogInformation("Retry was performed while subscribing to backplane (attempts: {Attempts}).", arguments.AttemptNumber + 1);
        return default;
    }

    private ValueTask OnSubscriptionTimeout(OnTimeoutArguments arguments)
    {
        _logger.LogInformation("Timeout ({Timeout}) occurred while subscribing to backplane.", arguments.Timeout);
        return default;
    }

    private void HandleIncomingMessage(ClusterBackplaneMessage message)
    {
        if (message.IsValid() == false)
        {
            _logger.LogWarning("An invalid backplane message has been received: {Message})", message);
            return;
        }

        _channel.Writer.TryWrite(message);
    }

    private async Task Publish(ClusterBackplaneMessage message, CancellationToken cancellationToken = default)
    {
        try
        {
            await _backplane.Publish(BackplaneChannelName, message, cancellationToken);
        }
        catch (Exception e)
        {
            _logger.LogWarning(e, "An error occurred while publishing backplane message.");
        }
    }
}
