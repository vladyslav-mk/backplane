using Backplane.Common;

namespace Backplane.Abstractions
{
    public interface IClusterBackplane : IAsyncDisposable
    {
        Task Subscribe(
            string channelName,
            Action<ClusterBackplaneMessage> onIncomingMessageHandler,
            CancellationToken cancellationToken = default);

        Task Publish(
            string channelName,
            ClusterBackplaneMessage message,
            CancellationToken cancellationToken = default);
    }
}
