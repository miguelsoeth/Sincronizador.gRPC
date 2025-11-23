using Grpc.Core;
using Microsoft.Extensions.Logging;
using Syncdrive;

public class SyncServiceImpl : SyncService.SyncServiceBase
{
    readonly NodeSyncManager _manager;
    readonly ILogger<SyncServiceImpl> _log;

    public SyncServiceImpl(NodeSyncManager manager, ILogger<SyncServiceImpl> log)
    {
        _manager = manager;
        _log = log;
    }

    public override async Task Sync(
        IAsyncStreamReader<FileEvent> requestStream,
        IServerStreamWriter<FileEvent> responseStream,
        ServerCallContext context)
    {
        await foreach (var evt in requestStream.ReadAllAsync(context.CancellationToken))
        {
            _log.LogInformation($"[IN] {evt.OriginId} {evt.Type} {evt.FilePath}");
            _manager.ProcessInboundEvent(evt);
        }
    }
}
