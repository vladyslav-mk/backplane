using Backplane.Common;
using Backplane.Infrastructure;
using System.Threading.Channels;

namespace Backplane.HostedServices;

public class ClusterBackplaneBackgroundService(
    LocalCache cache,
    ClusterBackplaneAccessor backplaneAccessor,
    Channel<ClusterBackplaneMessage> channel)
    : BackgroundService
{
    private readonly LocalCache _cache = cache;
    private readonly ClusterBackplaneAccessor _backplaneAccessor = backplaneAccessor;
    private readonly Channel<ClusterBackplaneMessage> _channel = channel;

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        await _backplaneAccessor.Subscribe(stoppingToken);

        await foreach (var message in _channel.Reader.ReadAllAsync(stoppingToken))
        {
            switch (message.Action)
            {
                case ClusterBackplaneMessageAction.RefreshToursCache:
                    await _cache.Refresh(stoppingToken);
                    break;
                default:
                    break;
            }
        }
    }
}
