using System;
using System.IO;
using System.Threading;
using System.Threading.Tasks;
using System.Collections.Concurrent;
using Grpc.Net.Client;
using Syncdrive;
using Grpc.Core;
using System.Security.Cryptography;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using Sincronizador.Core;

public class NodeSyncManager
{
    readonly ILogger<NodeSyncManager> _log;
    readonly Dictionary<string, DateTime> _lastEvents = new();
    readonly BlockingCollection<FileEvent> _outboundQueue = new();
    readonly ConcurrentDictionary<string, byte> _blockWatcher = new();
    readonly ConcurrentDictionary<string, FileStream> _openFiles = new();

    private readonly string _nodeId;
    private readonly string _folder;
    private readonly string _peerAddress;

    public string NodeId => _nodeId;

    public NodeSyncManager(IOptions<SyncDriveConfig> config, ILogger<NodeSyncManager> log)
    {
        _log = log;
        _nodeId = config.Value.NodeId;
        _folder = config.Value.SyncFolder;
        _peerAddress = config.Value.PeerAddress;
        Directory.CreateDirectory(_folder);
    }

    public void Start()
    {
        InitialSync();

        StartWatcher();

        if (!string.IsNullOrEmpty(_peerAddress))
        {
            _ = Task.Run(() => StartOutboundClient(_peerAddress));
        }
    }

    #region gRPC connection
    private async Task StartOutboundClient(string peerAddress)
    {
        try
        {
            using var channel = GrpcChannel.ForAddress(peerAddress);
            var client = new SyncService.SyncServiceClient(channel);

            using var call = client.Sync();

            var readTask = Task.Run(async () =>
            {
                try
                {
                    await foreach (var evt in call.ResponseStream.ReadAllAsync())
                    {
                        _log.LogInformation($"[IN-PEER] {evt.OriginId} {evt.Type} {evt.FilePath}");
                        ProcessInboundEvent(evt);
                    }
                }
                catch (Exception ex)
                {
                    _log.LogError(ex, "Erro lendo do peer");
                }
            });

            var sendTask = Task.Run(async () =>
            {
                foreach (var evt in _outboundQueue.GetConsumingEnumerable())
                {
                    try
                    {
                        await call.RequestStream.WriteAsync(evt);
                        _log.LogInformation($"[OUT-PEER] {evt.Type} {evt.FilePath}");
                    }
                    catch (Exception ex)
                    {
                        _log.LogError(ex, "Erro enviando para peer");
                        break;
                    }
                }
            });

            await readTask;

            await call.RequestStream.CompleteAsync();
        }
        catch (Exception ex)
        {
            _log.LogError(ex, $"Erro conectando ao peer {peerAddress}");
        }
    }

    public void SendToPeers(FileEvent evt)
    {
        _outboundQueue.Add(evt);
    }

    public void ProcessInboundEvent(FileEvent evt)
    {
        var newLocal = Path.Combine(_folder, evt.FilePath).Replace("\\", "/");
        var oldLocal = string.IsNullOrEmpty(evt.OldPath)
                            ? null
                            : Path.Combine(_folder, evt.OldPath).Replace("\\", "/");
        
        if (evt.Type != EventType.Rename)
        {
            _blockWatcher[newLocal] = 1;
        }

        _log.LogInformation($"Processando evento recebido: {evt.Type} {evt.FilePath}");

        switch (evt.Type)
        {
            case EventType.Rename:
                ApplyRename(oldLocal, newLocal);
                break;

            case EventType.Delete:
                ApplyDelete(newLocal);
                break;

            case EventType.Create:
            case EventType.Modify:
                ApplyCreateOrModify(newLocal, evt);
                break;

            case EventType.RequestContent:
                SendFileChunks(newLocal, evt.FilePath);
                break;

            case EventType.Chunk:
                ApplyChunk(newLocal, evt);
                break;

            case EventType.EndChunk:
                FinishChunk(newLocal);
                break;
        }
    }

    private void InitialSync()
    {
        foreach (var file in Directory.GetFiles(_folder, "*", SearchOption.AllDirectories))
        {
            var evt = BuildFileEvent(file, WatcherChangeTypes.Created);
            SendToPeers(evt);
        }
    }

    #endregion

    #region File watcher
    void StartWatcher()
    {
        var fsw = new FileSystemWatcher(_folder)
        {
            IncludeSubdirectories = true,
            NotifyFilter = NotifyFilters.FileName | NotifyFilters.LastWrite | NotifyFilters.Size
        };

        fsw.Created += OnChanged;
        fsw.Changed += OnChanged;
        fsw.Deleted += OnChanged;
        fsw.Renamed += OnRenamed;

        fsw.EnableRaisingEvents = true;
        _log.LogInformation("Watcher started on " + _folder);
    }

    void OnChanged(object sender, FileSystemEventArgs e)
    {
        var full = e.FullPath.Replace("\\", "/");
        if (_blockWatcher.TryRemove(full, out _))
            return;

        var now = DateTime.Now;

        if (_lastEvents.TryGetValue(e.FullPath, out var last) &&
            (now - last).TotalMilliseconds < 500)
            return;

        _lastEvents[e.FullPath] = now;

        _log.LogInformation($"{e.ChangeType}: {e.FullPath}");

        var evt = BuildFileEvent(e.FullPath, e.ChangeType);
        SendToPeers(evt);
    }

    void OnRenamed(object sender, RenamedEventArgs e)
    {
        var newFull = e.FullPath.Replace("\\", "/");
        if (_blockWatcher.TryRemove(newFull, out _))
            return;

        _log.LogInformation($"Renamed: {e.OldFullPath} -> {e.FullPath}");

        var evt = new FileEvent
        {
            OriginId = _nodeId,
            Type = EventType.Rename,
            FilePath = GetRelativePath(e.FullPath),
            OldPath = GetRelativePath(e.OldFullPath),
            ModifiedTicks = DateTime.UtcNow.Ticks
        };


        SendToPeers(evt);
    }

    #endregion

    #region Apply events

    void ApplyDelete(string localPathRaw)
    {
        if (string.IsNullOrEmpty(localPathRaw))
            return;

        var localPath = localPathRaw.Replace("\\", "/");

        // marca no watcher para evitar eco
        _blockWatcher[localPath] = 1;

        // fecha stream aberto para esse arquivo, se existir
        if (_openFiles.TryRemove(localPath, out var openFs))
        {
            try { openFs.Close(); openFs.Dispose(); } catch { }
        }

        // tenta deletar com retries curtos
        const int shortAttempts = 8;
        const int shortDelayMs = 150;
        bool deleted = false;

        try
        {
            for (int i = 0; i < shortAttempts && !deleted; i++)
            {
                try
                {
                    if (!File.Exists(localPath))
                    {
                        deleted = true; // já não existe
                        break;
                    }

                    // garante que não está readonly
                    try { File.SetAttributes(localPath, FileAttributes.Normal); } catch { }

                    File.Delete(localPath);

                    // verifica
                    if (!File.Exists(localPath))
                    {
                        deleted = true;
                        break;
                    }
                }
                catch (IOException)
                {
                    Thread.Sleep(shortDelayMs);
                }
                catch (UnauthorizedAccessException)
                {
                    Thread.Sleep(shortDelayMs);
                }
                catch (Exception ex)
                {
                    _log.LogWarning(ex, $"Tentativa de delete falhou para {localPath} (tentativa {i})");
                    Thread.Sleep(shortDelayMs);
                }
            }

            // fallback: mover para .delete.tmp e apagar
            if (!deleted && File.Exists(localPath))
            {
                try
                {
                    var tempPath = localPath + ".delete." + Guid.NewGuid().ToString("N");
                    var destDir = Path.GetDirectoryName(tempPath);
                    if (!string.IsNullOrEmpty(destDir) && !Directory.Exists(destDir))
                        Directory.CreateDirectory(destDir);

                    // tentar mover (pode falhar se ainda houver handle)
                    File.Move(localPath, tempPath, overwrite: true);

                    // tentar apagar o temp imediatamente
                    try
                    {
                        File.SetAttributes(tempPath, FileAttributes.Normal);
                        File.Delete(tempPath);
                        deleted = !File.Exists(tempPath);
                    }
                    catch
                    {
                        // se não apagar, manteremos o tempPath para retries posteriores
                    }
                }
                catch (Exception ex)
                {
                    _log.LogWarning(ex, $"Fallback move/delete falhou para {localPath}");
                }
            }

            // se ainda não deletou, agenda retries em background (long polling)
            if (!deleted && File.Exists(localPath))
            {
                _log.LogWarning($"Não foi possível deletar {localPath} agora — agendando retries.");

                _ = Task.Run(async () =>
                {
                    const int longAttempts = 40; // ~40 * 5s = ~200s
                    const int longDelayMs = 5000;

                    for (int i = 0; i < longAttempts; i++)
                    {
                        try
                        {
                            if (!File.Exists(localPath))
                            {
                                _log.LogInformation($"Delete eventual success: {localPath}");
                                deleted = true;
                                break;
                            }

                            // fecha stream aberto se reapareceu (defensivo)
                            if (_openFiles.TryRemove(localPath, out var fs2))
                            {
                                try { fs2.Close(); fs2.Dispose(); } catch { }
                            }

                            try { File.SetAttributes(localPath, FileAttributes.Normal); } catch { }

                            File.Delete(localPath);

                            if (!File.Exists(localPath))
                            {
                                _log.LogInformation($"Delete eventual success: {localPath}");
                                deleted = true;
                                break;
                            }

                            // tenta mover para temp e apagar
                            var tempPath2 = localPath + ".delete." + Guid.NewGuid().ToString("N");
                            try
                            {
                                File.Move(localPath, tempPath2, overwrite: true);
                                File.SetAttributes(tempPath2, FileAttributes.Normal);
                                File.Delete(tempPath2);
                                if (!File.Exists(tempPath2))
                                {
                                    _log.LogInformation($"Move+delete eventual success: {localPath} -> {tempPath2}");
                                    deleted = true;
                                    break;
                                }
                            }
                            catch { /* ignora */ }
                        }
                        catch (Exception ex)
                        {
                            _log.LogDebug(ex, $"Retry delete falhou para {localPath} (retry {i})");
                        }

                        await Task.Delay(longDelayMs);
                    }

                    if (!deleted && File.Exists(localPath))
                        _log.LogError($"Não foi possível apagar {localPath} após tentativas.");
                    // remove bloqueio depois que tentar deletar
                    _blockWatcher.TryRemove(localPath, out _);
                });
            }
            else
            {
                // sucesso imediato, remove bloqueio
                _blockWatcher.TryRemove(localPath, out _);
            }
        }
        catch (Exception ex)
        {
            _log.LogError(ex, $"Erro em ApplyDelete para {localPath}");
            // garante remoção do bloqueio eventual
            _blockWatcher.TryRemove(localPath, out _);
        }
    }

    void ApplyCreateOrModify(string localPath, FileEvent evt)
    {
        // se arquivo não existe ou hash diverge → pedir conteúdo
        if (!File.Exists(localPath) ||
            ComputeSha256(localPath) != evt.Sha256)
        {
            SendToPeers(new FileEvent
            {
                OriginId = _nodeId,
                FilePath = evt.FilePath,
                Type = EventType.RequestContent
            });
        }
    }

    void ApplyChunk(string localPath, FileEvent evt)
    {
        if (!_openFiles.TryGetValue(localPath, out var fs))
        {
            Directory.CreateDirectory(Path.GetDirectoryName(localPath));
            fs = new FileStream(localPath, FileMode.Create, FileAccess.Write, FileShare.None);
            _openFiles[localPath] = fs;
        }

        fs.Write(evt.Chunk.ToByteArray());
    }

    void FinishChunk(string localPath)
    {
        if (_openFiles.TryRemove(localPath, out var fs))
        {
            fs.Close();
            fs.Dispose();
        }
    }

    void SendFileChunks(string fullPath, string relativePath)
    {
        if (!File.Exists(fullPath))
            return;

        var buffer = new byte[64 * 1024];
        int index = 0;

        using var fs = File.OpenRead(fullPath);

        while (true)
        {
            int read = fs.Read(buffer, 0, buffer.Length);
            if (read <= 0)
                break;

            SendToPeers(new FileEvent
            {
                OriginId = _nodeId,
                FilePath = relativePath,
                Type = EventType.Chunk,
                Chunk = Google.Protobuf.ByteString.CopyFrom(buffer, 0, read),
                ChunkIndex = index++
            });
        }

        SendToPeers(new FileEvent
        {
            OriginId = _nodeId,
            FilePath = relativePath,
            Type = EventType.EndChunk
        });
    }

    void ApplyRename(string? oldLocalRaw, string newLocalRaw)
    {
        try
        {
            if (string.IsNullOrEmpty(oldLocalRaw))
            {
                _log.LogWarning("ApplyRename chamado com oldLocal nulo para: " + newLocalRaw);
                return;
            }

            var oldLocal = oldLocalRaw.Replace("\\", "/");
            var newLocal = newLocalRaw.Replace("\\", "/");

            // marca ambos para evitar que o watcher reenvie eventos enquanto operamos
            _blockWatcher[newLocal] = 1;
            _blockWatcher[oldLocal] = 1;

            // fecha stream aberto para oldLocal, se existir
            if (_openFiles.TryRemove(oldLocal, out var ofs))
            {
                try { ofs.Close(); ofs.Dispose(); } catch { }
            }

            // garante diretório destino
            var destDir = Path.GetDirectoryName(newLocal);
            if (!string.IsNullOrEmpty(destDir) && !Directory.Exists(destDir))
                Directory.CreateDirectory(destDir);

            // se destino já existe, tenta apagar antes (pra garantir overwrite)
            if (File.Exists(newLocal))
            {
                try { File.Delete(newLocal); }
                catch (Exception ex)
                {
                    _log.LogWarning(ex, "Não foi possível deletar destino existente antes do rename: " + newLocal);
                }
            }

            const int maxAttempts = 8;
            const int delayMs = 150;
            var moved = false;

            for (int i = 0; i < maxAttempts && !moved; i++)
            {
                try
                {
                    // File.Move tem overload com overwrite em .NET Core
                    File.Move(oldLocal, newLocal, overwrite: true);
                    moved = true;
                }
                catch (IOException)
                {
                    Thread.Sleep(delayMs);
                }
                catch (UnauthorizedAccessException)
                {
                    Thread.Sleep(delayMs);
                }
                catch (Exception ex)
                {
                    // falha inesperada, tenta fallback copy
                    _log.LogWarning(ex, $"Erro movendo (tentativa {i}) {oldLocal} -> {newLocal}");
                    Thread.Sleep(delayMs);
                }
            }

            if (!moved)
            {
                // fallback: tenta copiar e deletar
                try
                {
                    File.Copy(oldLocal, newLocal, overwrite: true);
                    File.Delete(oldLocal);
                    moved = true;
                }
                catch (Exception ex)
                {
                    _log.LogError(ex, $"Fallback copy/delete falhou para {oldLocal} -> {newLocal}");
                }
            }

            if (moved)
            {
                _log.LogInformation($"Renomeado: {oldLocal} -> {newLocal}");
            }
            else
            {
                _log.LogError($"Não foi possível renomear {oldLocal} -> {newLocal}");
            }
        }
        catch (Exception ex)
        {
            _log.LogError(ex, $"Erro ao renomear {oldLocalRaw} -> {newLocalRaw}");
        }
        finally
        {
            // garantia: remover bloqueio após curto delay para deixar o watcher estabilizar
            Task.Run(async () =>
            {
                try
                {
                    await Task.Delay(250);
                    _blockWatcher.TryRemove(newLocalRaw.Replace("\\", "/"), out _);
                    if (!string.IsNullOrEmpty(oldLocalRaw))
                        _blockWatcher.TryRemove(oldLocalRaw.Replace("\\", "/"), out _);
                }
                catch { }
            });
        }
    }


    #endregion

    #region Helpers
    private string GetRelativePath(string fullPath)
    {
        return Path.GetRelativePath(_folder, fullPath)
                   .Replace("\\", "/");
    }

    private FileEvent BuildFileEvent(string fullPath, WatcherChangeTypes change)
    {
        var relative = GetRelativePath(fullPath);

        if (change == WatcherChangeTypes.Deleted)
        {
            return new FileEvent
            {
                OriginId = _nodeId,
                FilePath = relative,
                Type = EventType.Delete,
                ModifiedTicks = DateTime.UtcNow.Ticks
            };
        }

        var info = new FileInfo(fullPath);
        var sha = File.Exists(fullPath) ? ComputeSha256(fullPath) : "";

        return new FileEvent
        {
            OriginId = _nodeId,
            FilePath = relative,
            Sha256 = sha,
            Size = info.Exists ? info.Length : 0,
            ModifiedTicks = DateTime.UtcNow.Ticks,
            Type = change == WatcherChangeTypes.Created ? EventType.Create : EventType.Modify
        };
    }

    private string ComputeSha256(string path)
    {
        if (!File.Exists(path))
            return "";

        const int maxAttempts = 10;
        const int delayMs = 100;

        for (int i = 0; i < maxAttempts; i++)
        {
            try
            {
                using var sha = SHA256.Create();
                using var stream = new FileStream(
                    path,
                    FileMode.Open,
                    FileAccess.Read,
                    FileShare.ReadWrite // importante
                );
                var hash = sha.ComputeHash(stream);
                return BitConverter.ToString(hash).Replace("-", "").ToLower();
            }
            catch (IOException)
            {
                Thread.Sleep(delayMs);
            }
        }

        // desiste
        return "";
    }


    #endregion
}
