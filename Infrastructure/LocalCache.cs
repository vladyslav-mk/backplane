namespace Backplane.Infrastructure;

public class LocalCache(ILogger<LocalCache> logger)
{
    private readonly ILogger<LocalCache> _logger = logger;

    public async Task Refresh(CancellationToken cancellationToken = default)
    {
        _logger.LogInformation("Refreshing...");
        await Task.Delay(TimeSpan.FromSeconds(1), cancellationToken);
        _logger.LogInformation("Refreshed.");
    }
}
