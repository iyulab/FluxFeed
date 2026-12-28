using System.Collections.Concurrent;
using FluxFeed.Domain.Entities;
using FluxFeed.Interfaces;
using FluxFeed.Options;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;

namespace FluxFeed.Services;

/// <summary>
/// File watcher service with debouncing and event-based architecture.
/// </summary>
public sealed partial class FileWatcherService : IFileWatcherService
{
    private readonly ILogger<FileWatcherService> _logger;
    private readonly FileVaultOptions _options;
    private readonly ConcurrentDictionary<Guid, WatcherContext> _watchers = new();
    private readonly ConcurrentDictionary<string, DebounceContext> _debounceContexts = new();
    private bool _disposed;

    public event EventHandler<FileChangeEventArgs>? FileCreated;
    public event EventHandler<FileChangeEventArgs>? FileModified;
    public event EventHandler<FileChangeEventArgs>? FileDeleted;
    public event EventHandler<FileChangeEventArgs>? FolderDeleted;
    public event EventHandler<FileRenamedEventArgs>? FileRenamed;
    public event EventHandler<WatcherErrorEventArgs>? ErrorOccurred;

    public FileWatcherService(
        ILogger<FileWatcherService> logger,
        IOptions<FileVaultOptions> options)
    {
        _logger = logger ?? throw new ArgumentNullException(nameof(logger));
        _options = options?.Value ?? new FileVaultOptions();
    }

    public Task StartWatchingAsync(WatchedFolder folder, CancellationToken ct = default)
    {
        ObjectDisposedException.ThrowIf(_disposed, nameof(FileWatcherService));

        if (!Directory.Exists(folder.Path))
        {
            LogFolderNotExists(_logger, folder.Path);
            return Task.CompletedTask;
        }

        if (_watchers.ContainsKey(folder.Id))
        {
            LogWatcherAlreadyExists(_logger, folder.Id);
            return Task.CompletedTask;
        }

        try
        {
            var watcher = new FileSystemWatcher(folder.Path)
            {
                IncludeSubdirectories = folder.IsRecursive,
                NotifyFilter = NotifyFilters.FileName | NotifyFilters.LastWrite | NotifyFilters.Size | NotifyFilters.CreationTime,
                InternalBufferSize = _options.WatcherBufferSize
            };

            // Folders have a watcher of their own: once a folder is gone, nothing else tells its event from a file's.
            var folderWatcher = folder.IsRecursive
                ? new FileSystemWatcher(folder.Path)
                {
                    IncludeSubdirectories = true,
                    NotifyFilter = NotifyFilters.DirectoryName,
                    InternalBufferSize = _options.WatcherBufferSize
                }
                : null;

            var context = new WatcherContext
            {
                Watcher = watcher,
                FolderWatcher = folderWatcher,
                Folder = folder,
                Info = new WatcherInfo
                {
                    FolderId = folder.Id,
                    Path = folder.Path,
                    IsActive = true,
                    StartedAt = DateTimeOffset.UtcNow
                }
            };

            // Subscribe to events
            watcher.Created += (s, e) => OnFileEvent(context, e.FullPath, FileEventType.Created);
            watcher.Changed += (s, e) => OnFileEvent(context, e.FullPath, FileEventType.Modified);
            watcher.Deleted += (s, e) => OnFileEvent(context, e.FullPath, FileEventType.Deleted);
            watcher.Renamed += (s, e) => OnRenamedEvent(context, e.OldFullPath, e.FullPath, isFolder: false);
            watcher.Error += (s, e) => OnWatcherError(context, e.GetException());
            if (folderWatcher is not null)
            {
                folderWatcher.Created += (s, e) => OnFolderCreated(context, e.FullPath);
                folderWatcher.Deleted += (s, e) => OnFolderDeleted(context, e.FullPath);
                folderWatcher.Renamed += (s, e) => OnRenamedEvent(context, e.OldFullPath, e.FullPath, isFolder: true);
                folderWatcher.Error += (s, e) => OnWatcherError(context, e.GetException());
            }

            if (_watchers.TryAdd(folder.Id, context))
            {
                context.SetRaising(true);
                LogStartedWatching(_logger, folder.Id, folder.Path, folder.IsRecursive);
            }
            else
            {
                context.Dispose();
            }
        }
        catch (Exception ex)
        {
            LogFailedToStartWatching(_logger, ex, folder.Path);
            OnError(new WatcherErrorEventArgs
            {
                FolderId = folder.Id,
                FolderPath = folder.Path,
                Exception = ex,
                ErrorMessage = ex.Message
            });
        }

        return Task.CompletedTask;
    }

    public Task StopWatchingAsync(Guid folderId, CancellationToken ct = default)
    {
        if (_watchers.TryRemove(folderId, out var context))
        {
            context.Dispose();
            LogStoppedWatching(_logger, folderId);
        }

        return Task.CompletedTask;
    }

    public async Task StopAllAsync(CancellationToken ct = default)
    {
        var folderIds = _watchers.Keys.ToList();
        foreach (var folderId in folderIds)
        {
            await StopWatchingAsync(folderId, ct);
        }
    }

    public WatcherInfo? GetWatcherInfo(Guid folderId)
    {
        return _watchers.TryGetValue(folderId, out var context) ? context.Info : null;
    }

    public IReadOnlyList<WatcherInfo> GetAllWatchers()
    {
        return _watchers.Values.Select(c => c.Info).ToList();
    }

    private void OnFileEvent(WatcherContext context, string filePath, FileEventType eventType)
    {
        // Skip directories
        if (Directory.Exists(filePath))
            return;

        // Check include/exclude patterns
        if (!context.Folder.ShouldIncludeFile(filePath))
            return;

        context.Info.EventsReceived++;
        context.Info.LastEventAt = DateTimeOffset.UtcNow;

        // Delete events are processed immediately (no debouncing)
        if (eventType == FileEventType.Deleted)
        {
            OnFileDeleted(new FileChangeEventArgs
            {
                FolderId = context.Folder.Id,
                FilePath = filePath
            });
            return;
        }

        // Debounce Created and Modified events
        var key = $"{context.Folder.Id}:{filePath}";
        var debounceContext = _debounceContexts.GetOrAdd(key, _ => new DebounceContext());

        lock (debounceContext)
        {
            // Cancel previous timer if exists
            debounceContext.Timer?.Dispose();

            // Record the event type (prefer Created over Modified if both occur)
            if (eventType == FileEventType.Created || debounceContext.EventType == null)
            {
                debounceContext.EventType = eventType;
            }

            // Start new debounce timer
            debounceContext.Timer = new Timer(
                _ => ProcessDebouncedEvent(context, filePath, key),
                null,
                _options.DebounceDelayMs,
                Timeout.Infinite);
        }
    }

    private void ProcessDebouncedEvent(WatcherContext context, string filePath, string key)
    {
        if (!_debounceContexts.TryRemove(key, out var debounceContext))
            return;

        lock (debounceContext)
        {
            debounceContext.Timer?.Dispose();

            var eventArgs = new FileChangeEventArgs
            {
                FolderId = context.Folder.Id,
                FilePath = filePath
            };

            if (debounceContext.EventType == FileEventType.Created)
            {
                OnFileCreated(eventArgs);
            }
            else
            {
                OnFileModified(eventArgs);
            }
        }
    }

    // A folder moved in from outside brings its files without an event for each of them.
    private void OnFolderCreated(WatcherContext context, string folderPath)
    {
        try
        {
            foreach (var file in Directory.EnumerateFiles(folderPath, "*", SearchOption.AllDirectories))
                OnFileEvent(context, file, FileEventType.Created);
        }
        catch (Exception ex) when (ex is IOException or UnauthorizedAccessException)
        {
            // Gone again, or not readable: whatever happens to it next has its own event.
            LogFolderNotRead(_logger, ex, folderPath);
        }
    }

    private void OnFolderDeleted(WatcherContext context, string folderPath)
    {
        context.Info.EventsReceived++;
        context.Info.LastEventAt = DateTimeOffset.UtcNow;

        FolderDeleted?.Invoke(this, new FileChangeEventArgs { FolderId = context.Folder.Id, FilePath = folderPath });
    }

    private void OnRenamedEvent(WatcherContext context, string oldPath, string newPath, bool isFolder)
    {
        context.Info.EventsReceived++;
        context.Info.LastEventAt = DateTimeOffset.UtcNow;

        FileRenamed?.Invoke(this, new FileRenamedEventArgs
        {
            FolderId = context.Folder.Id,
            OldPath = oldPath,
            NewPath = newPath,
            IsFolder = isFolder
        });
    }

    private void OnWatcherError(WatcherContext context, Exception exception)
    {
        LogWatcherError(_logger, exception, context.Folder.Id, context.Folder.Path);

        // Restart first: a subscriber that catches up on the error must not race a watcher that is still off.
        TryRestartWatcher(context);

        OnError(new WatcherErrorEventArgs
        {
            FolderId = context.Folder.Id,
            FolderPath = context.Folder.Path,
            Exception = exception,
            ErrorMessage = exception.Message
        });
    }

    private void TryRestartWatcher(WatcherContext context)
    {
        try
        {
            context.SetRaising(false);
            Thread.Sleep(1000); // Brief pause before restart
            context.SetRaising(true);
            LogRestartedWatcher(_logger, context.Folder.Id);
        }
        catch (Exception ex)
        {
            LogFailedToRestartWatcher(_logger, ex, context.Folder.Id);
            context.Folder.MarkAsError(ex.Message);
        }
    }

    private void OnFileCreated(FileChangeEventArgs e)
    {
        LogFileCreated(_logger, e.FilePath);
        FileCreated?.Invoke(this, e);
    }

    private void OnFileModified(FileChangeEventArgs e)
    {
        LogFileModified(_logger, e.FilePath);
        FileModified?.Invoke(this, e);
    }

    private void OnFileDeleted(FileChangeEventArgs e)
    {
        LogFileDeleted(_logger, e.FilePath);
        FileDeleted?.Invoke(this, e);
    }

    private void OnError(WatcherErrorEventArgs e)
    {
        ErrorOccurred?.Invoke(this, e);
    }

    public void Dispose()
    {
        if (_disposed)
            return;

        _disposed = true;

        foreach (var context in _watchers.Values)
        {
            context.Dispose();
        }
        _watchers.Clear();

        foreach (var debounce in _debounceContexts.Values)
        {
            debounce.Timer?.Dispose();
        }
        _debounceContexts.Clear();
    }

    #region LoggerMessage Definitions

    [LoggerMessage(Level = LogLevel.Warning, Message = "Cannot start watching: folder does not exist: {Path}")]
    private static partial void LogFolderNotExists(ILogger logger, string path);

    [LoggerMessage(Level = LogLevel.Debug, Message = "Watcher already exists for folder {FolderId}")]
    private static partial void LogWatcherAlreadyExists(ILogger logger, Guid folderId);

    [LoggerMessage(Level = LogLevel.Information, Message = "Started watching folder {FolderId}: {Path} (recursive={IsRecursive})")]
    private static partial void LogStartedWatching(ILogger logger, Guid folderId, string path, bool isRecursive);

    [LoggerMessage(Level = LogLevel.Error, Message = "Failed to start watching folder {Path}")]
    private static partial void LogFailedToStartWatching(ILogger logger, Exception exception, string path);

    [LoggerMessage(Level = LogLevel.Information, Message = "Stopped watching folder {FolderId}")]
    private static partial void LogStoppedWatching(ILogger logger, Guid folderId);

    [LoggerMessage(Level = LogLevel.Error, Message = "FileSystemWatcher error for folder {FolderId}: {Path}")]
    private static partial void LogWatcherError(ILogger logger, Exception exception, Guid folderId, string path);

    [LoggerMessage(Level = LogLevel.Information, Message = "Successfully restarted watcher for folder {FolderId}")]
    private static partial void LogRestartedWatcher(ILogger logger, Guid folderId);

    [LoggerMessage(Level = LogLevel.Error, Message = "Failed to restart watcher for folder {FolderId}")]
    private static partial void LogFailedToRestartWatcher(ILogger logger, Exception exception, Guid folderId);

    [LoggerMessage(Level = LogLevel.Debug, Message = "New folder {Path} could not be listed")]
    private static partial void LogFolderNotRead(ILogger logger, Exception exception, string path);

    [LoggerMessage(Level = LogLevel.Debug, Message = "File created: {FilePath}")]
    private static partial void LogFileCreated(ILogger logger, string filePath);

    [LoggerMessage(Level = LogLevel.Debug, Message = "File modified: {FilePath}")]
    private static partial void LogFileModified(ILogger logger, string filePath);

    [LoggerMessage(Level = LogLevel.Debug, Message = "File deleted: {FilePath}")]
    private static partial void LogFileDeleted(ILogger logger, string filePath);

    #endregion

    private enum FileEventType
    {
        Created,
        Modified,
        Deleted
    }

    private sealed class WatcherContext : IDisposable
    {
        public required FileSystemWatcher Watcher { get; init; }
        public FileSystemWatcher? FolderWatcher { get; init; }
        public required WatchedFolder Folder { get; init; }
        public required WatcherInfo Info { get; init; }

        public void SetRaising(bool on)
        {
            Watcher.EnableRaisingEvents = on;
            if (FolderWatcher is not null)
                FolderWatcher.EnableRaisingEvents = on;
        }

        public void Dispose()
        {
            Watcher.Dispose();
            FolderWatcher?.Dispose();
        }
    }

    private sealed class DebounceContext
    {
        public Timer? Timer { get; set; }
        public FileEventType? EventType { get; set; }
    }
}
