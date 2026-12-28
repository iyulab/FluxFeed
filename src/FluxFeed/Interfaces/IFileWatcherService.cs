using FluxFeed.Domain.Entities;

namespace FluxFeed.Interfaces;

/// <summary>
/// Watches folders and raises an event for each file created, modified, deleted or renamed in them.
/// Created and modified events are debounced (<see cref="Options.FileVaultOptions.DebounceDelayMs"/>); deletes and
/// renames are raised at once. Created, modified and deleted events are raised only for files that match the folder's
/// include/exclude patterns; <see cref="FileRenamed"/> is raised for every rename, of a file or of a folder. A folder that
/// is moved in as a whole is reported as the files in it.
/// </summary>
/// <remarks>
/// For a folder added with <c>autoMemorize: true</c> the vault subscribes and applies the changes itself
/// (<see cref="IVault.AddWatchedFolderAsync"/>); for any other folder the events are the whole contract, and a change
/// reaches the vault only when a subscriber calls <see cref="IVault.MemorizeAsync(string, CancellationToken)"/>,
/// <see cref="IVault.RemoveAsync(string, CancellationToken)"/> or <see cref="IVault.MoveAsync"/>. The service is a
/// singleton shared by every vault, including those from <see cref="IVaultFactory"/>; each event carries the
/// <c>FolderId</c> of the watched folder it came from. Events are raised on thread-pool threads.
/// </remarks>
public interface IFileWatcherService : IDisposable
{
    /// <summary>
    /// Raised when a new file is created.
    /// </summary>
    event EventHandler<FileChangeEventArgs>? FileCreated;

    /// <summary>
    /// Raised when a file is modified.
    /// </summary>
    event EventHandler<FileChangeEventArgs>? FileModified;

    /// <summary>
    /// Raised when a file is deleted.
    /// </summary>
    event EventHandler<FileChangeEventArgs>? FileDeleted;

    /// <summary>
    /// Raised when a folder below a recursively watched folder is deleted or moved away; <see cref="FileChangeEventArgs.FilePath"/>
    /// is the folder's path. A folder moved away as a whole is reported only here, not file by file.
    /// </summary>
    event EventHandler<FileChangeEventArgs>? FolderDeleted;

    /// <summary>
    /// Raised when a file or a folder is renamed (<see cref="FileRenamedEventArgs.IsFolder"/>).
    /// </summary>
    event EventHandler<FileRenamedEventArgs>? FileRenamed;

    /// <summary>
    /// Raised when an error occurs in the watcher, after it was started again. Changes made around the error may not have been
    /// reported: when many files change at once the system's buffer overflows and drops events.
    /// </summary>
    event EventHandler<WatcherErrorEventArgs>? ErrorOccurred;

    /// <summary>
    /// Starts watching the specified folder.
    /// </summary>
    Task StartWatchingAsync(WatchedFolder folder, CancellationToken ct = default);

    /// <summary>
    /// Stops watching the specified folder.
    /// </summary>
    Task StopWatchingAsync(Guid folderId, CancellationToken ct = default);

    /// <summary>
    /// Stops all active watchers.
    /// </summary>
    Task StopAllAsync(CancellationToken ct = default);

    /// <summary>
    /// Gets information about a specific watcher.
    /// </summary>
    WatcherInfo? GetWatcherInfo(Guid folderId);

    /// <summary>
    /// Gets information about all active watchers.
    /// </summary>
    IReadOnlyList<WatcherInfo> GetAllWatchers();
}

/// <summary>
/// Event args for file change events.
/// </summary>
public sealed class FileChangeEventArgs : EventArgs
{
    public Guid FolderId { get; init; }
    public string FilePath { get; init; } = string.Empty;
    public string FileName => Path.GetFileName(FilePath);
    public DateTimeOffset Timestamp { get; init; } = DateTimeOffset.UtcNow;
}

/// <summary>
/// Event args for file rename events.
/// </summary>
public sealed class FileRenamedEventArgs : EventArgs
{
    public Guid FolderId { get; init; }
    public string OldPath { get; init; } = string.Empty;
    public string NewPath { get; init; } = string.Empty;

    /// <summary>Whether a folder was renamed, with everything in it.</summary>
    public bool IsFolder { get; init; }
    public string OldFileName => Path.GetFileName(OldPath);
    public string NewFileName => Path.GetFileName(NewPath);
    public DateTimeOffset Timestamp { get; init; } = DateTimeOffset.UtcNow;
}

/// <summary>
/// Event args for watcher errors.
/// </summary>
public sealed class WatcherErrorEventArgs : EventArgs
{
    public Guid FolderId { get; init; }
    public string FolderPath { get; init; } = string.Empty;
    public Exception? Exception { get; init; }
    public string ErrorMessage { get; init; } = string.Empty;
    public DateTimeOffset Timestamp { get; init; } = DateTimeOffset.UtcNow;
}

/// <summary>
/// Information about an active watcher.
/// </summary>
public sealed class WatcherInfo
{
    public Guid FolderId { get; init; }
    public string Path { get; init; } = string.Empty;
    public bool IsActive { get; init; }
    public DateTimeOffset StartedAt { get; init; }
    public int EventsReceived { get; set; }
    public DateTimeOffset? LastEventAt { get; set; }
}
