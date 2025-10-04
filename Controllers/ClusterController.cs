using Backplane.Infrastructure;
using Microsoft.AspNetCore.Mvc;

namespace Backplane.Controllers;

[Route("api/[controller]")]
[ApiController]
public class ClusterController(ClusterBackplaneAccessor backplaneAccessor) : ControllerBase
{
    private readonly ClusterBackplaneAccessor _backplaneAccessor = backplaneAccessor;

    [HttpPost("cache/local/refresh")]
    public async Task<IActionResult> Refresh(CancellationToken cancellationToken)
    {
        await _backplaneAccessor.PublishRefreshToursCache(cancellationToken);
        return Ok();
    }
}
