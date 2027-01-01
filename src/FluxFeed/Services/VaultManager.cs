using FluxIndex.Core.Domain.ValueObjects;
using System.Collections.Concurrent;
using System.Diagnostics;
using FluxFeed.Domain;
using FluxFeed.Domain.Entities;
using FluxFeed.Domain.Enums;
using FluxFeed.Domain.Exceptions;
using FluxFeed.Domain.ValueObjects;
using FluxFeed.Interfaces;
using FluxFeed.Options;
using FluxIndex.Core.Application.Interfaces;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;

namespace FluxFeed.Services;

/// <summary>
/// Main vault implementation providing file-based tracking with queue-based processing.
/// </summary>
public sealed partial class VaultManager : IVault, IVaultEntryChangeListener
{
    private readonly IContentHasher _hasher;
    private readonly IGitService _git;
    private readonly IVaultPipeline _pipeline;
    private readonly IVaultQueueService _queue;
    private readonly IFileWatcherService _fileWatcher;
    private readonly IVaultStorageService _storage;
    private readonly PatternMatcher _patternMatcher;
    private readonly ILogger<VaultManager> _logger;
    private readonly FileVaultOptions _options;
    private readonly IReranker? _reranker;

    private readonly WatchedFolderSync _watchedFolders;
    private DateTimeOffset? _lastSyncTime;

    public string VaultBasePath { get; }

    public VaultManager(
        IContentHasher hasher,
        IGitService git,
        IVaultPipeline pipeline,
        IVaultQueueService queue,
        IFileWatcherService fileWatcher,
        IVaultStorageService storage,
        ILogger<VaultManager> logger,
        IOptions<FileVaultOptions> options,
        IReranker? reranker = null,
        WatchedFolderSync? watchedFolders = null)
    {
        _hasher = hasher ?? throw new ArgumentNullException(nameof(hasher));
        _git = git ?? throw new ArgumentNullException(nameof(git));
        _pipeline = pipeline ?? throw new ArgumentNullException(nameof(pipeline));
        _queue = queue ?? throw new ArgumentNullException(nameof(queue));
        _fileWatcher = fileWatcher ?? throw new ArgumentNullException(nameof(fileWatcher));
        _storage = storage ?? throw new ArgumentNullException(nameof(storage));
        _logger = logger ?? throw new ArgumentNullException(nameof(logger));
        _options = options?.Value ?? throw new ArgumentNullException(nameof(options));
        _reranker = reranker;
        _patternMatcher = new PatternMatcher();
        // From DI or IVaultFactory: the set shared by every instance of this vault, which applies changes of folders
        // added with autoMemorize. Constructed by hand: a set of this instance's own that applies nothing.
        _watchedFolders = watchedFolders ?? WatchedFolderSync.Detached(_fileWatcher);

        VaultBasePath = _options.VaultBasePath ?? _options.VaultDirectoryName;

        // An upgrade the background queue ran reaches this vault through the queue's completion. Weakly: the queue outlives
        // the vault (a container singleton, while a vault is scoped and one is made per watched-file change), and a strong
        // subscription kept every one of them alive — and re-reading entries — for the queue's lifetime.
        WeakJobCompletedRelay.Attach(_queue, this);

        // Every persisted entry change under this vault's directory, from whichever component wrote it.
        VaultEntryChangeHub.Subscribe(_storage.BasePath, this);
    }

    /// <inheritdoc/>
    public event EventHandler<VaultEntryStateChange>? EntryStateChanged;

    void IVaultEntryChangeListener.OnEntryStateChanged(VaultEntryStateChange change)
    {
        if (EntryStateChanged is not { } handlers)
            return;

        foreach (var handler in handlers.GetInvocationList().Cast<EventHandler<VaultEntryStateChange>>())
        {
            try
            {
                handler(this, change);
            }
            catch (Exception ex)
            {
                LogEntryStateChangedHandlerFailed(_logger, ex, change.SourcePath);
            }
        }
    }

    /// <inheritdoc/>
    public event EventHandler<VaultEntry>? EntryUpgraded;

    private sealed class WeakJobCompletedRelay
    {
        private readonly IVaultQueueService _queue;
        private readonly WeakReference<VaultManager> _vault;

        private WeakJobCompletedRelay(IVaultQueueService queue, VaultManager vault)
        {
            _queue = queue;
            _vault = new WeakReference<VaultManager>(vault);
        }

        public static void Attach(IVaultQueueService queue, VaultManager vault)
            => queue.JobCompleted += new WeakJobCompletedRelay(queue, vault).OnJobCompleted;

        private void OnJobCompleted(object? sender, VaultJob job)
        {
            if (_vault.TryGetTarget(out var vault))
                vault.OnJobCompleted(sender, job);
            else
                _queue.JobCompleted -= OnJobCompleted;
        }
    }

    private void OnJobCompleted(object? sender, VaultJob job)
    {
        if (job.JobType != VaultJobType.Upgrade)
            return;

        _ = RaiseEntryUpgradedAsync(job.FilepathHash);
    }

    private async Task RaiseEntryUpgradedAsync(string filepathHash)
    {
        try
        {
            if (await GetByHashAsync(filepathHash, CancellationToken.None) is { } entry)
                RaiseEntryUpgraded(entry);
        }
        catch (Exception ex)
        {
            LogEntryUpgradedFailed(_logger, ex, filepathHash);
        }
    }

    private void RaiseEntryUpgraded(VaultEntry entry)
    {
        if (EntryUpgraded is not { } handlers)
            return;

        foreach (var handler in handlers.GetInvocationList().Cast<EventHandler<VaultEntry>>())
        {
            try
            {
                handler(this, entry);
            }
            catch (Exception ex)
            {
                LogEntryUpgradedFailed(_logger, ex, entry.SourcePath);
            }
        }
    }

    #region Core Commands

    public Task<VaultEntry> MemorizeAsync(string filePath, CancellationToken ct = default)
        => MemorizeNoWaitAsync(filePath, VaultJobPriority.Normal, ct);

    public Task<VaultEntry> MemorizeAsync(
        string filePath,
        VaultJobPriority priority,
        bool waitForCompletion = false,
        CancellationToken ct = default)
        => MemorizeCoreAsync(filePath, priority, waitForCompletion, ct);

    private async Task<VaultEntry> MemorizeNoWaitAsync(
        string filePath,
        VaultJobPriority priority,
        CancellationToken ct)
    {
        var fullPath = Path.GetFullPath(filePath);

        if (!File.Exists(fullPath))
            throw new FileNotFoundException("Source file not found", fullPath);

        // Get or create entry
        var entry = await GetOrCreateEntryAsync(fullPath, ct);

        if (_options.EnableBackgroundProcessing)
        {
            // Queue memorize job (full pipeline: extract → chunk → embed → commit)
            await _queue.EnqueueMemorizeAsync(entry.FilepathHash, fullPath, priority, _options.EffectiveQueueGroupKey, ct);
            LogQueuedMemorize(_logger, fullPath);
        }
        else
        {
            // Execute pipeline directly (synchronous for tests/CLI). Inline mode is terminal even on
            // the no-wait overload - the operation is over by the time this returns - so a failure is
            // surfaced rather than logged and papered over with an entry that reads as done. Same
            // contract as the waitForCompletion path below; the queued branch above is unaffected.
            var result = await _pipeline.MemorizeAsync(entry, ct: ct);
            if (!result.Success)
            {
                LogMemorizeFailed(_logger, entry.SourcePath, result.ErrorMessage ?? "Unknown error");
                throw new InvalidOperationException(
                    $"Memorize failed for {fullPath}: {result.ErrorMessage ?? "unknown error"}",
                    result.FailureException);
            }
        }

        return entry;
    }

    public Task<VaultEntry> MemorizeAsync(string filePath, bool waitForCompletion, CancellationToken ct = default)
        => MemorizeCoreAsync(filePath, VaultJobPriority.Normal, waitForCompletion, ct);

    private async Task<VaultEntry> MemorizeCoreAsync(
        string filePath,
        VaultJobPriority priority,
        bool waitForCompletion,
        CancellationToken ct)
    {
        // Without terminal-await, behavior is identical to the single-arg overload (pure additive).
        if (!waitForCompletion)
            return await MemorizeNoWaitAsync(filePath, priority, ct);

        var fullPath = Path.GetFullPath(filePath);

        if (!File.Exists(fullPath))
            throw new FileNotFoundException("Source file not found", fullPath);

        var entry = await GetOrCreateEntryAsync(fullPath, ct);

        if (_options.EnableBackgroundProcessing)
        {
            // Enqueue, then await the queue's terminal transition (signal-driven, no polling).
            var job = await _queue.EnqueueMemorizeAsync(entry.FilepathHash, fullPath, priority, _options.EffectiveQueueGroupKey, ct);
            LogQueuedMemorize(_logger, fullPath);

            var terminal = await _queue.WaitForJobAsync(job.Id, ct);
            if (terminal.Status == VaultJobStatus.Failed)
                throw new InvalidOperationException(
                    $"Memorize job failed for {fullPath}: {terminal.ErrorMessage ?? "unknown error"}");
            if (terminal.Status == VaultJobStatus.Cancelled)
                throw new OperationCanceledException($"Memorize job was cancelled for {fullPath}.");
        }
        else
        {
            // Inline mode is already terminal; surface failures instead of returning a stale entry.
            var result = await _pipeline.MemorizeAsync(entry, ct: ct);
            if (!result.Success)
            {
                LogMemorizeFailed(_logger, entry.SourcePath, result.ErrorMessage ?? "Unknown error");
                throw new InvalidOperationException(
                    $"Memorize failed for {fullPath}: {result.ErrorMessage ?? "unknown error"}",
                    result.FailureException);
            }
        }

        // Re-read the entry so callers see its terminal (Memorized) stage, not the early enqueue stage.
        return await GetByHashAsync(entry.FilepathHash, ct) ?? entry;
    }

    public Task<VaultEntry> RefreshAsync(string filePath, bool waitForCompletion, CancellationToken ct = default)
        => RefreshCoreAsync(filePath, VaultJobPriority.Normal, waitForCompletion, ct);

    public Task<VaultEntry> RefreshAsync(
        string filePath,
        VaultJobPriority priority,
        bool waitForCompletion = false,
        CancellationToken ct = default)
        => RefreshCoreAsync(filePath, priority, waitForCompletion, ct);

    private async Task<VaultEntry> RefreshCoreAsync(
        string filePath,
        VaultJobPriority priority,
        bool waitForCompletion,
        CancellationToken ct)
    {
        // Without terminal-await, behavior is identical to the single-arg overload (pure additive).
        if (!waitForCompletion || !_options.EnableBackgroundProcessing)
            return await RefreshNoWaitAsync(filePath, priority, ct);

        var fullPath = Path.GetFullPath(filePath);

        var entry = await GetAsync(fullPath, ct);
        if (entry == null)
            throw new InvalidOperationException($"No vault entry exists for: {fullPath}. Use MemorizeAsync first.");

        if (!entry.RefinedExists)
            throw new InvalidOperationException(
                $"No refined content found at {entry.RefinedMdPath}. Run memorize first. Current stage: {entry.Stage}");

        // Enqueue, then await the queue's terminal transition (signal-driven, no polling) — the
        // same contract as MemorizeAsync(waitForCompletion: true).
        var job = await _queue.EnqueueRefreshAsync(entry.FilepathHash, fullPath, priority, _options.EffectiveQueueGroupKey, ct);
        LogQueuedRefresh(_logger, fullPath);

        var terminal = await _queue.WaitForJobAsync(job.Id, ct);
        if (terminal.Status == VaultJobStatus.Failed)
            throw new InvalidOperationException(
                $"Refresh job failed for {fullPath}: {terminal.ErrorMessage ?? "unknown error"}");
        if (terminal.Status == VaultJobStatus.Cancelled)
            throw new OperationCanceledException($"Refresh job was cancelled for {fullPath}.");

        // Re-read so callers see the re-indexed entry, not the pre-refresh snapshot.
        return await GetByHashAsync(entry.FilepathHash, ct) ?? entry;
    }

    public Task<VaultEntry> RefreshAsync(string filePath, CancellationToken ct = default)
        => RefreshNoWaitAsync(filePath, VaultJobPriority.Normal, ct);

    private async Task<VaultEntry> RefreshNoWaitAsync(
        string filePath,
        VaultJobPriority priority,
        CancellationToken ct)
    {
        var fullPath = Path.GetFullPath(filePath);

        var entry = await GetAsync(fullPath, ct);
        if (entry == null)
            throw new InvalidOperationException($"No vault entry exists for: {fullPath}. Use MemorizeAsync first.");

        // Refresh re-indexes refined content without re-extracting, so refined.md is the real
        // precondition — the same one VaultPipeline.RefreshAsync enforces. Guarding on Stage instead
        // let entries through that the pipeline then rejected: Stage does not imply refined.md
        // exists (a memorize that found no content skips refine, and Error says nothing about which
        // artifacts survive).
        if (!entry.RefinedExists)
            throw new InvalidOperationException(
                $"No refined content found at {entry.RefinedMdPath}. Run memorize first. Current stage: {entry.Stage}");

        if (_options.EnableBackgroundProcessing)
        {
            // Queue refresh job (chunk → embed → commit, skip extraction)
            await _queue.EnqueueRefreshAsync(entry.FilepathHash, fullPath, priority, _options.EffectiveQueueGroupKey, ct);
            LogQueuedRefresh(_logger, fullPath);
        }
        else
        {
            // Execute pipeline directly (synchronous for tests/CLI). Terminal here, so the failure is
            // surfaced rather than returned as a healthy-looking entry - see MemorizeCoreAsync.
            var result = await _pipeline.RefreshAsync(entry, ct: ct);
            if (!result.Success)
            {
                LogRefreshFailed(_logger, entry.SourcePath, result.ErrorMessage ?? "Unknown error");
                throw new InvalidOperationException(
                    $"Refresh failed for {fullPath}: {result.ErrorMessage ?? "unknown error"}",
                    result.FailureException);
            }
        }

        return entry;
    }

    public Task<SyncResult> SyncAsync(CancellationToken ct = default)
        => SyncAsync(VaultJobPriority.Normal, ct);

    public async Task<SyncResult> SyncAsync(VaultJobPriority priority, CancellationToken ct = default)
    {
        var startedAt = DateTimeOffset.UtcNow;
        var memorizeCount = 0;
        var refreshCount = 0;
        var removeCount = 0;
        var skippedCount = 0;
        var newFilesCount = 0;
        var changedFilesCount = 0;
        var orphansDetected = 0;
        var orphansQueued = 0;
        var errors = new List<SyncError>();
        // ScanFolderAsync now runs its own reverse pass per watched folder (below); track what it
        // already surfaced so the cross-location sweep after the loop does not re-detect and
        // re-queue the same orphan a second time.
        var orphansSeenInFolderScan = new HashSet<string>(StringComparer.OrdinalIgnoreCase);
        var unreadableFolders = new HashSet<WatchedFolder>();
        var removals = new List<ChangeDetectionResult>();

        // Scan all watched folders
        var folders = _watchedFolders.Folders.ToList();
        foreach (var folder in folders)
        {
            if (folder.Status != WatcherStatus.Active)
                continue;

            try
            {
                var scanResult = await ScanFolderAsync(folder.Path, ct);

                // Queue jobs based on detected changes
                foreach (var change in scanResult.DetectedChanges)
                {
                    try
                    {
                        switch (change.RecommendedAction)
                        {
                            case ChangeAction.Memorize:
                                if (change.EntryExists)
                                    changedFilesCount++;
                                else
                                    newFilesCount++;

                                await _queue.EnqueueMemorizeAsync(
                                    FilepathHasher.ComputeHash(change.FilePath),
                                    change.FilePath, priority, _options.EffectiveQueueGroupKey, ct);
                                memorizeCount++;
                                break;

                            case ChangeAction.Refresh:
                                changedFilesCount++;
                                await _queue.EnqueueRefreshAsync(
                                    FilepathHasher.ComputeHash(change.FilePath),
                                    change.FilePath, priority, _options.EffectiveQueueGroupKey, ct);
                                refreshCount++;
                                break;

                            case ChangeAction.Remove:
                                // Decided after every folder was scanned: a nested watched folder may prove unseen.
                                if (orphansSeenInFolderScan.Add(change.FilePath))
                                    removals.Add(change);
                                break;

                            case ChangeAction.None:
                                skippedCount++;
                                break;
                        }
                    }
                    catch (OperationCanceledException) when (ct.IsCancellationRequested)
                    {
                        throw;
                    }
                    catch (Exception ex)
                    {
                        errors.Add(new SyncError
                        {
                            FilePath = change.FilePath,
                            ErrorMessage = ex.Message,
                            Exception = ex
                        });
                    }
                }
            }
            catch (OperationCanceledException) when (ct.IsCancellationRequested)
            {
                throw;
            }
            catch (Exception ex)
            {
                LogFailedToScanFolder(_logger, ex, folder.Path);
                unreadableFolders.Add(folder);
                errors.Add(new SyncError
                {
                    FilePath = folder.Path,
                    ErrorMessage = $"Failed to scan folder: {ex.Message}",
                    Exception = ex
                });
            }
        }

        // Also check orphaned entries across all locations (covers entries outside any watched
        // folder, e.g. a folder that was unwatched after the entry was created). Entries already
        // surfaced by a folder's own reverse pass above are excluded to avoid double-queuing.
        var orphanedEntries = (await GetOrphanedEntriesAsync(ct))
            .Where(e => !orphansSeenInFolderScan.Contains(e.SourcePath))
            .ToList();

        // A file missing from a folder that cannot be seen is not known to be deleted: an unmounted share or volume looks
        // exactly like this, and removing its entries costs reading and embedding every file again. Looked at after the
        // missing files were found, over every watched folder - paused ones too, and one that dropped since its scan.
        var unseenFolders = removals.Count + orphanedEntries.Count == 0
            ? []
            : folders
                .Select(f => (Folder: f, Reason: unreadableFolders.Contains(f) ? FolderHoldReason.NotReadable : HoldReasonOf(f)))
                .Where(f => f.Reason is not null)
                .Select(f => (f.Folder, Reason: f.Reason!.Value))
                .ToList();
        var held = new Dictionary<WatchedFolder, int>();
        bool IsHeld(string sourcePath)
        {
            foreach (var (folder, _) in unseenFolders)
            {
                if (!IsWithinScannedFolder(sourcePath, folder.Path, folder.IsRecursive))
                    continue;
                held[folder] = held.GetValueOrDefault(folder) + 1;
                return true;
            }
            return false;
        }

        foreach (var change in removals)
        {
            if (IsHeld(change.FilePath) || File.Exists(change.FilePath))
                continue;

            orphansDetected++;
            if (!_options.AutoCleanupOrphans)
                continue;

            try
            {
                await _queue.EnqueueRemoveAsync(
                    FilepathHasher.ComputeHash(change.FilePath),
                    change.FilePath, priority, _options.EffectiveQueueGroupKey, ct);
                orphansQueued++;
                removeCount++;
            }
            catch (OperationCanceledException) when (ct.IsCancellationRequested)
            {
                throw;
            }
            catch (Exception ex)
            {
                errors.Add(new SyncError
                {
                    FilePath = change.FilePath,
                    ErrorMessage = ex.Message,
                    Exception = ex
                });
            }
        }

        orphanedEntries.RemoveAll(e => IsHeld(e.SourcePath) || File.Exists(e.SourcePath));
        foreach (var entry in orphanedEntries)
        {
            try
            {
                // No folder scan visits these, so nothing else records that their source is gone.
                if (entry.SyncStatus != SyncStatus.SourceDeleted && !IsRemovalResidue(entry))
                {
                    entry.MarkSourceDeleted();
                    entry.SaveMetadata();
                }

                if (!_options.AutoCleanupOrphans) continue;

                await _queue.EnqueueRemoveAsync(entry.FilepathHash, entry.SourcePath, ct: ct);
                removeCount++;
                orphansQueued++;
            }
            catch (OperationCanceledException) when (ct.IsCancellationRequested)
            {
                throw;
            }
            catch (Exception ex)
            {
                errors.Add(new SyncError
                {
                    FilePath = entry.SourcePath,
                    ErrorMessage = ex.Message,
                    Exception = ex
                });
            }
        }

        // The way back: an entry marked deleted whose file is there again, where no folder scan looks (the scans already
        // did it for theirs).
        foreach (var entry in (await ListByStatusAsync(SyncStatus.SourceDeleted, ct)).Where(e => File.Exists(e.SourcePath)))
        {
            try
            {
                await DetectChangesAsync(entry.SourcePath, ct);
            }
            catch (Exception ex) when (ex is not OperationCanceledException || !ct.IsCancellationRequested)
            {
                errors.Add(new SyncError { FilePath = entry.SourcePath, ErrorMessage = ex.Message, Exception = ex });
            }
        }

        var heldFolders = unseenFolders
            .Where(f => held.ContainsKey(f.Folder))
            .Select(f => new HeldFolder(f.Folder.Path, f.Reason, held[f.Folder]))
            .ToList();
        foreach (var folder in heldFolders)
            LogHeldRemovals(_logger, folder.EntryCount, folder.Path, folder.Reason);

        _lastSyncTime = DateTimeOffset.UtcNow;

        return new SyncResult
        {
            MemorizeQueuedCount = memorizeCount,
            RefreshQueuedCount = refreshCount,
            RemoveQueuedCount = removeCount,
            SkippedCount = skippedCount,
            ErrorCount = errors.Count,
            Errors = errors,
            FoldersScanned = folders.Count,
            NewFilesDiscovered = newFilesCount,
            ChangedFilesDetected = changedFilesCount,
            OrphansDetected = orphansDetected + orphanedEntries.Count,
            OrphansQueued = orphansQueued,
            HeldFolders = heldFolders,
            StartedAt = startedAt,
            CompletedAt = DateTimeOffset.UtcNow
        };
    }

    public Task<ChangeDetectionResult> DetectChangesAsync(string filePath, CancellationToken ct = default)
        => DetectChangesAsync(filePath, [], ct);

    /// <param name="filePath">The source file.</param>
    /// <param name="unseenFolders">
    /// The watched folders found unseen so far; a sweep passes one set through so a share that is down is asked once, not
    /// once per file.
    /// </param>
    /// <param name="ct">Cancels the detection.</param>
    private async Task<ChangeDetectionResult> DetectChangesAsync(
        string filePath, HashSet<WatchedFolder> unseenFolders, CancellationToken ct)
    {
        var fullPath = Path.GetFullPath(filePath);
        var sourceExists = File.Exists(fullPath);
        var filepathHash = FilepathHasher.ComputeHash(fullPath);

        // Try to load existing entry
        var entry = VaultEntry.LoadByHash(filepathHash, _storage.BasePath);
        var entryExists = entry != null;

        // Check source changes (content hash)
        var sourceChanged = false;
        if (entryExists && sourceExists && entry!.SourceContentHash != null)
        {
            var currentHash = await _hasher.ComputeHashAsync(fullPath, ct);
            sourceChanged = !entry.SourceContentHash.Equals(currentHash);
        }

        // Check vault changes (git status)
        var vaultChanged = false;
        var modifiedVaultFiles = new List<string>();
        // Any entry past Source may own tracked vault files — including a failed one, which is how
        // a modified vault directory can be observed on an Error entry. Ordered comparison against
        // Extracted used to answer this, but Error sorts above the progress stages, so it silently
        // read as "most advanced" rather than "progress unknown".
        if (entryExists && entry!.Stage != ProcessingStage.Source)
        {
            var gitStatus = await _git.StatusAsync(entry.VaultPath, ct);
            if (gitStatus.ModifiedFiles.Count > 0)
            {
                vaultChanged = true;
                modifiedVaultFiles.AddRange(gitStatus.ModifiedFiles);
            }
        }

        // An extraction an older extractor made (FileVaultOptions.Reextraction; never under the default policy).
        var extractionOutdated = entryExists && entry!.Stage != ProcessingStage.Source
            && ExtractionIdentity.IsOutdated(entry.ExtractedBy, _pipeline.CurrentExtractionIdentity, _options.Reextraction);

        // Chunks embedded under another embedding identity (the model changed): their vectors no longer match queries.
        var embeddingOutdated = entryExists && entry!.Stage == ProcessingStage.Memorized
            && VaultPipeline.IsEmbeddingOutdated(entry, _pipeline.CurrentEmbeddingIdentity);

        // Determine recommended action
        var action = DetermineAction(entryExists, sourceExists, sourceChanged, vaultChanged, extractionOutdated, embeddingOutdated,
            canRefresh: entry?.RefinedExists ?? false);

        // Update entry's SyncStatus based on detection results
        if (entry != null)
        {
            if (!sourceExists)
            {
                // A removal in progress keeps its state, and a file under a watched folder that cannot be seen is not known
                // to be deleted (SyncResult.HeldFolders): its entry keeps the status it had.
                if (!IsRemovalResidue(entry) && !IsUnderUnseenFolder(fullPath, unseenFolders))
                    entry.UpdateSyncStatus(SyncStatus.SourceDeleted);
            }
            else if (sourceChanged)
            {
                entry.UpdateSyncStatus(SyncStatus.SourceModified);
            }
            else if (vaultChanged)
            {
                entry.UpdateSyncStatus(SyncStatus.VaultModified);
            }
            else if (entry.SyncStatus != SyncStatus.RemovalPending &&
                     entry.SyncStatus != SyncStatus.RemovalPartial &&
                     entry.SyncStatus != SyncStatus.Error)
            {
                // Only set InSync if not in a removal or error state
                entry.UpdateSyncStatus(SyncStatus.InSync);
            }

            entry.SaveMetadata();
        }

        // Collect file metadata
        string fileName = Path.GetFileName(fullPath);
        string fileExtension = Path.GetExtension(fullPath);
        long? fileSize = null;
        DateTimeOffset? fileModifiedAt = null;

        if (sourceExists)
        {
            try
            {
                var fileInfo = new FileInfo(fullPath);
                fileSize = fileInfo.Length;
                fileModifiedAt = new DateTimeOffset(fileInfo.LastWriteTimeUtc, TimeSpan.Zero);
            }
            catch
            {
                // Ignore metadata collection errors
            }
        }

        return new ChangeDetectionResult
        {
            FilePath = fullPath,
            EntryExists = entryExists,
            SourceChanged = sourceChanged,
            VaultChanged = vaultChanged,
            ExtractionOutdated = extractionOutdated,
            EmbeddingOutdated = embeddingOutdated,
            SourceExists = sourceExists,
            RecommendedAction = action,
            ModifiedVaultFiles = modifiedVaultFiles,

            // File metadata
            FileName = fileName,
            FileExtension = fileExtension,
            FileSize = fileSize,
            FileModifiedAt = fileModifiedAt,

            // Vault status
            Stage = entry?.Stage,
            SyncStatus = entry?.SyncStatus,
            ChunkCount = entry?.ChunkCount,
            LastError = entry?.LastError,
            FirstError = entry?.FirstError
        };
    }

    // Only "unseen" is remembered: a folder seen a moment ago may have dropped since, and asking it again is cheap.
    private bool IsUnderUnseenFolder(string sourcePath, HashSet<WatchedFolder> unseenFolders)
    {
        foreach (var folder in _watchedFolders.Folders.Where(f => IsWithinScannedFolder(sourcePath, f.Path, f.IsRecursive)))
        {
            if (unseenFolders.Contains(folder))
                return true;
            if (HoldReasonOf(folder) is null)
                continue;
            unseenFolders.Add(folder);
            return true;
        }
        return false;
    }

    /// <param name="entryExists">Whether the vault already has an entry for the file.</param>
    /// <param name="sourceExists">Whether the source file is present on disk.</param>
    /// <param name="sourceChanged">Whether the source file's content differs from what the entry was built from.</param>
    /// <param name="vaultChanged">Whether the entry's vault-side content changed since it was last indexed.</param>
    /// <param name="extractionOutdated">
    /// Whether a newer extractor would make a different extraction (<c>FileVaultOptions.Reextraction</c>). Acted on only
    /// when nothing else changed: a vault edit is refreshed, not overwritten by a re-extraction.
    /// </param>
    /// <param name="embeddingOutdated">
    /// Whether the entry's chunks were embedded under another embedding identity. A refresh re-embeds the stored text;
    /// without refined content only a memorize can.
    /// </param>
    /// <param name="canRefresh">
    /// Whether a refresh could actually succeed for this entry (refined content present). Recommending
    /// a refresh that the pipeline is guaranteed to reject produces work that can never complete, and
    /// each failed attempt overwrites the entry's error with the rejection instead of its real cause.
    /// </param>
    private static ChangeAction DetermineAction(
        bool entryExists, bool sourceExists, bool sourceChanged, bool vaultChanged, bool extractionOutdated,
        bool embeddingOutdated, bool canRefresh)
    {
        if (!sourceExists)
            return entryExists ? ChangeAction.Remove : ChangeAction.None;

        if (!entryExists)
            return ChangeAction.Memorize;

        if (sourceChanged)
            return ChangeAction.Memorize;

        if (vaultChanged)
            // Memorize is what the rejection message itself prescribes ("Run memorize first"), and it
            // re-extracts, so an entry that failed or produced no content can recover on its own.
            return canRefresh ? ChangeAction.Refresh : ChangeAction.Memorize;

        if (extractionOutdated)
            return ChangeAction.Memorize;

        if (embeddingOutdated)
            return canRefresh ? ChangeAction.Refresh : ChangeAction.Memorize;

        return ChangeAction.None;
    }

    #endregion

    #region Entry Management

    public Task<VaultEntry?> GetAsync(string filePath, CancellationToken ct = default)
    {
        var fullPath = Path.GetFullPath(filePath);
        var hash = FilepathHasher.ComputeHash(fullPath);
        return GetByHashAsync(hash, ct);
    }

    public Task<VaultEntry?> GetByHashAsync(string filepathHash, CancellationToken ct = default)
    {
        var entry = VaultEntry.LoadByHash(filepathHash, _storage.BasePath);
        return Task.FromResult(entry);
    }

    public Task<IReadOnlyList<VaultEntry>> ListAsync(ProcessingStage? stageFilter = null, CancellationToken ct = default)
    {
        var entries = new List<VaultEntry>();

        if (!Directory.Exists(_storage.BasePath))
            return Task.FromResult<IReadOnlyList<VaultEntry>>(entries);

        foreach (var dir in Directory.GetDirectories(_storage.BasePath))
        {
            var metaPath = Path.Combine(dir, "meta.json");
            if (!File.Exists(metaPath))
                continue;

            try
            {
                var dirName = Path.GetFileName(dir);
                var entry = VaultEntry.LoadByHash(dirName, _storage.BasePath);
                if (entry != null && (stageFilter == null || entry.Stage == stageFilter))
                {
                    entries.Add(entry);
                }
            }
            catch (VaultRecordUnreadableException ex)
            {
                // Keyed on the same signal as ListUnreadableAsync so the two agree by construction:
                // an entry appears in exactly one of them. A broader catch here would swallow
                // genuine IO faults into a listing that silently got shorter — the very failure
                // this reporting exists to end.
                LogFailedToLoadEntry(_logger, ex, dir);
            }
        }

        return Task.FromResult<IReadOnlyList<VaultEntry>>(entries);
    }

    /// <inheritdoc />
    public Task<IReadOnlyList<string>> ListUnreadableAsync(CancellationToken ct = default)
    {
        var unreadable = new List<string>();

        if (!Directory.Exists(_storage.BasePath))
            return Task.FromResult<IReadOnlyList<string>>(unreadable);

        foreach (var dir in Directory.GetDirectories(_storage.BasePath))
        {
            ct.ThrowIfCancellationRequested();

            try
            {
                VaultEntry.LoadByHash(Path.GetFileName(dir), _storage.BasePath);
            }
            catch (VaultRecordUnreadableException)
            {
                unreadable.Add(dir);
            }
        }

        return Task.FromResult<IReadOnlyList<string>>(unreadable);
    }

    public async Task RemoveAsync(string filePath, CancellationToken ct = default)
    {
        var fullPath = Path.GetFullPath(filePath);
        var entry = await GetAsync(fullPath, ct);

        if (entry == null)
        {
            LogNoEntryFound(_logger, fullPath);
            return;
        }

        if (_options.EnableBackgroundProcessing)
        {
            // Mark entry as pending removal so list queries reflect the state immediately
            entry.MarkRemovalPending();
            entry.SaveMetadata();

            // Queue remove job
            await _queue.EnqueueRemoveAsync(entry.FilepathHash, fullPath, ct: ct);
            LogQueuedRemove(_logger, fullPath);
        }
        else
        {
            // Execute pipeline removal directly (synchronous for tests/CLI)
            await _pipeline.RemoveAsync(entry, ct);
            await _storage.DeleteEntryStorageAsync(entry, ct);
        }
    }

    /// <inheritdoc />
    public async Task<VaultMoveResult> MoveAsync(string sourcePath, string destinationPath, CancellationToken ct = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(sourcePath);
        ArgumentException.ThrowIfNullOrWhiteSpace(destinationPath);

        var from = Path.GetFullPath(sourcePath);
        var to = Path.GetFullPath(destinationPath);
        if (string.Equals(from, to, StringComparison.Ordinal))
            throw new ArgumentException($"The source and destination are both '{from}'.", nameof(destinationPath));

        var entry = await GetAsync(from, ct)
            ?? throw new KeyNotFoundException($"No vault entry tracks '{from}'.");
        if (entry.SyncStatus is SyncStatus.RemovalPending or SyncStatus.RemovalPartial)
            throw new InvalidOperationException($"The entry for '{from}' is being removed and cannot be moved.");

        var previousPath = entry.SourcePath;
        var previousHash = entry.FilepathHash;
        var newHash = FilepathHasher.ComputeHash(to);

        if (string.Equals(previousHash, newHash, StringComparison.Ordinal))
        {
            // Same entry under another spelling: only the recorded path changes.
            entry.Relocate(to);
            RecordMovedSource(entry);
            LogMovedRecordOnly(_logger, previousPath, entry.SourcePath);
            return new VaultMoveResult
            {
                SourcePath = previousPath,
                DestinationPath = entry.SourcePath,
                PreviousFilepathHash = previousHash,
                FilepathHash = newHash,
                IndexRekeyed = false
            };
        }

        if (Directory.Exists(Path.Combine(_storage.BasePath, newHash)))
            throw new InvalidOperationException(
                $"'{to}' is already tracked by the vault; remove that entry first. Nothing was changed.");

        await EnsureNoPendingJobAsync(from, [previousHash, newHash], ct);

        // The entry directory moves first — one rename, which carries the git history along and is undone by renaming
        // back. The index legs are re-keyed after it; the pipeline checks every chunk before writing any leg and moves
        // the legs it wrote back if a later one fails, so a failure here only has the directory and record to undo.
        await _storage.MoveEntryStorageAsync(entry, newHash, ct);
        entry.Relocate(to);

        VaultMoveIndexResult indexResult;
        try
        {
            RecordMovedSource(entry);
            indexResult = await _pipeline.ReassignAsync(entry, previousPath, ct);
        }
        catch (Exception ex)
        {
            LogMoveUndoing(_logger, previousPath, to, ex.GetType().Name);
            try
            {
                await _storage.MoveEntryStorageAsync(entry, previousHash, CancellationToken.None);
                entry.Relocate(previousPath);
                entry.SaveMetadata();
            }
            catch (Exception undo)
            {
                LogMoveUndoFailed(_logger, undo, previousPath, to);
            }

            throw;
        }

        LogMovedEntry(_logger, previousPath, entry.SourcePath, indexResult.VectorChunksMoved, indexResult.KeywordChunksMoved);
        return new VaultMoveResult
        {
            SourcePath = previousPath,
            DestinationPath = entry.SourcePath,
            PreviousFilepathHash = previousHash,
            FilepathHash = newHash,
            IndexRekeyed = true,
            VectorChunksMoved = indexResult.VectorChunksMoved,
            KeywordChunksMoved = indexResult.KeywordChunksMoved,
            Graph = indexResult.Graph
        };
    }

    /// <inheritdoc />
    public async Task<VaultFolderMoveResult> MoveFolderAsync(string sourceFolder, string destinationFolder, CancellationToken ct = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(sourceFolder);
        ArgumentException.ThrowIfNullOrWhiteSpace(destinationFolder);

        var from = Path.TrimEndingDirectorySeparator(Path.GetFullPath(sourceFolder));
        var to = Path.TrimEndingDirectorySeparator(Path.GetFullPath(destinationFolder));
        if (string.Equals(from, to, StringComparison.Ordinal))
            throw new ArgumentException($"The source and destination folders are both '{from}'.", nameof(destinationFolder));

        var prefix = FolderPrefix(from);
        var entries = (await ListAsync(ct: ct))
            .Where(e => IsUnderFolder(e.SourcePath, prefix))
            .OrderBy(e => e.SourcePath, StringComparer.Ordinal)
            .ToList();

        var moved = new List<VaultMoveResult>(entries.Count);
        var errors = new List<VaultMoveError>();
        foreach (var entry in entries)
        {
            ct.ThrowIfCancellationRequested();
            var destination = Path.Combine(to, entry.SourcePath[prefix.Length..]);
            try
            {
                moved.Add(await MoveAsync(entry.SourcePath, destination, ct));
            }
            catch (Exception ex) when (ex is not OperationCanceledException)
            {
                LogFolderEntryMoveFailed(_logger, ex, entry.SourcePath, destination);
                errors.Add(new VaultMoveError
                {
                    SourcePath = entry.SourcePath,
                    DestinationPath = destination,
                    ErrorMessage = ex.Message,
                    Exception = ex
                });
            }
        }

        return new VaultFolderMoveResult { Moved = moved, Errors = errors };
    }

    /// <summary>
    /// Saves the moved record. An entry the sync marked deleted because its file left the old path has a source again
    /// at the new one.
    /// </summary>
    private static void RecordMovedSource(VaultEntry entry)
    {
        if (entry.SyncStatus == SyncStatus.SourceDeleted && entry.SourceExists)
            entry.UpdateSyncStatus(SyncStatus.InSync);
        entry.SaveMetadata();
    }

    /// <summary>
    /// Refuses a move while the queue holds an unfinished job for either path: a memorize finishing after the move would
    /// write the old document id back.
    /// </summary>
    private async Task EnsureNoPendingJobAsync(string sourcePath, IReadOnlyCollection<string> filepathHashes, CancellationToken ct)
    {
        foreach (var status in new[] { VaultJobStatus.Queued, VaultJobStatus.Processing })
        {
            var jobs = await _queue.GetJobsAsync(status, ct: ct);
            if (jobs.Any(job => filepathHashes.Contains(job.FilepathHash)))
                throw new InvalidOperationException(
                    $"'{sourcePath}' has a {status.ToString().ToLowerInvariant()} job; move it after the job finishes. Nothing was changed.");
        }
    }

    public async Task RemoveAsync(IEnumerable<string> filePaths, CancellationToken ct = default)
    {
        foreach (var filePath in filePaths)
        {
            ct.ThrowIfCancellationRequested();
            await RemoveAsync(filePath, ct);
        }
    }

    /// <inheritdoc />
    public Task<int> PurgeAsync(CancellationToken ct = default)
    {
        if (string.IsNullOrEmpty(_options.VaultId))
            throw new InvalidOperationException(
                "PurgeAsync requires a tenant-scoped vault (FileVaultOptions.VaultId must be set). " +
                "For a single non-tenant vault, remove entries individually or clear the store directly.");

        return _pipeline.PurgeVectorsAsync(_options.VaultId, ct);
    }

    private async Task<VaultEntry> GetOrCreateEntryAsync(string fullPath, CancellationToken ct)
    {
        var filepathHash = FilepathHasher.ComputeHash(fullPath);
        var existing = LoadForRewrite(filepathHash);

        if (existing != null)
        {
            // Update content hash if source changed
            var currentHash = await _hasher.ComputeHashAsync(fullPath, ct);
            if (existing.SourceContentHash == null || !existing.SourceContentHash.Equals(currentHash))
            {
                existing.UpdateSourceContentHash(currentHash);
                existing.SaveMetadata();
            }
            return existing;
        }

        // Create new entry
        var entry = VaultEntry.Create(fullPath, _storage.BasePath);

        // Compute content hash
        var hash = await _hasher.ComputeHashAsync(fullPath, ct);
        entry.UpdateSourceContentHash(hash);

        // Initialize storage (creates directories, .gitignore, git init)
        await _storage.InitializeEntryAsync(entry, ct);

        // Save metadata
        entry.SaveMetadata();

        LogCreatedEntry(_logger, fullPath, entry.EntryPath);
        return entry;
    }

    /// <summary>
    /// Loads an entry on behalf of a caller that is about to rewrite its record.
    /// </summary>
    /// <remarks>
    /// An unreadable record is reported and then treated as absent here. Rewriting is precisely
    /// what repairs it, so failing instead would leave the entry permanently stuck — but it must
    /// not be discarded quietly, because the rebuilt record starts from an empty history.
    /// </remarks>
    private VaultEntry? LoadForRewrite(string filepathHash)
    {
        try
        {
            return VaultEntry.LoadByHash(filepathHash, _storage.BasePath);
        }
        catch (VaultRecordUnreadableException ex)
        {
            LogRebuildingUnreadableRecord(_logger, ex, ex.RecordPath);
            return null;
        }
    }

    #endregion

    #region Status & History

    public Task<KeywordIndexRepairResult> RepairKeywordIndexAsync(CancellationToken ct = default)
        => RepairKeywordIndexAsync(KeywordIndexRepairScope.Mismatched, ct);

    public async Task<KeywordIndexRepairResult> RepairKeywordIndexAsync(KeywordIndexRepairScope scope, CancellationToken ct = default)
    {
        // The same entries the status compares: an entry that is not searchable is not expected to hold rows.
        var searchable = (await ListAsync(ct: ct)).Where(e => e.IsSearchable).ToList();
        return await _pipeline.RepairKeywordIndexAsync(searchable, scope, ct);
    }

    public async Task<KeywordIndexRepairResult> RepairKeywordIndexAsync(IReadOnlyList<string> filePaths, KeywordIndexRepairScope scope, CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(filePaths);

        var entries = new List<VaultEntry>(filePaths.Count);
        var unknown = new List<string>();
        foreach (var path in filePaths)
        {
            if (await GetAsync(path, ct) is { } entry)
                entries.Add(entry);
            else
                unknown.Add(path);
        }

        if (unknown.Count > 0)
        {
            throw new KeyNotFoundException(
                $"{unknown.Count} path(s) are not tracked by this vault, so nothing was rewritten: {string.Join(", ", unknown.Take(5))}");
        }

        return await _pipeline.RepairKeywordIndexAsync(entries, scope, ct);
    }

    public async Task<VaultStatus> StatusAsync(CancellationToken ct = default)
    {
        var all = await ListAsync(ct: ct);
        // Removal residue is reported by its own two counts, never as documents of the vault.
        var entries = all.Where(e => !IsRemovalResidue(e)).ToList();

        var sourceCount = 0;
        var extractedCount = 0;
        var refinedCount = 0;
        var memorizedCount = 0;
        var staleCount = 0;
        var errorStageCount = 0;
        var orphanedCount = 0;
        var outdatedExtractionCount = 0;
        var outdatedEmbeddingCount = 0;
        var currentEmbedding = _pipeline.CurrentEmbeddingIdentity;
        var currentExtraction = _pipeline.CurrentExtractionIdentity;
        var countPolicy = _options.Reextraction == ReextractionPolicy.Never
            ? ReextractionPolicy.WhenExtractorChanges
            : _options.Reextraction;

        foreach (var entry in entries)
        {
            switch (entry.Stage)
            {
                case ProcessingStage.Source: sourceCount++; break;
                case ProcessingStage.Extracted: extractedCount++; break;
                case ProcessingStage.Refined: refinedCount++; break;
                case ProcessingStage.Memorized: memorizedCount++; break;
                case ProcessingStage.Stale: staleCount++; break;
                case ProcessingStage.Error: errorStageCount++; break;
            }

            if (!File.Exists(entry.SourcePath))
            {
                orphanedCount++;
            }

            if (entry.Stage != ProcessingStage.Source
                && ExtractionIdentity.IsOutdated(entry.ExtractedBy, currentExtraction, countPolicy))
            {
                outdatedExtractionCount++;
            }

            if (entry.Stage == ProcessingStage.Memorized && VaultPipeline.IsEmbeddingOutdated(entry, currentEmbedding))
            {
                outdatedEmbeddingCount++;
            }
        }

        var queueStatus = await GetQueueStatusAsync(ct);
        var folders = _watchedFolders.Folders.ToList();

        return new VaultStatus
        {
            TotalEntries = entries.Count,
            SourceCount = sourceCount,
            ExtractedCount = extractedCount,
            RefinedCount = refinedCount,
            MemorizedCount = memorizedCount,
            StaleCount = staleCount,
            ErrorStageCount = errorStageCount,
            CurrentExtraction = currentExtraction,
            OutdatedExtractionCount = outdatedExtractionCount,
            CurrentEmbedding = currentEmbedding,
            OutdatedEmbeddingCount = outdatedEmbeddingCount,
            InSyncCount = all.Count(e => e.SyncStatus == SyncStatus.InSync),
            SourceModifiedCount = all.Count(e => e.SyncStatus == SyncStatus.SourceModified),
            VaultModifiedCount = all.Count(e => e.SyncStatus == SyncStatus.VaultModified),
            SourceDeletedCount = all.Count(e => e.SyncStatus == SyncStatus.SourceDeleted),
            RemovalPendingCount = all.Count(e => e.SyncStatus == SyncStatus.RemovalPending),
            RemovalPartialCount = all.Count(e => e.SyncStatus == SyncStatus.RemovalPartial),
            ErrorCount = all.Count(e => e.SyncStatus == SyncStatus.Error),
            ActiveWatcherCount = folders.Count(f => f.Status == WatcherStatus.Active),
            PausedWatcherCount = folders.Count(f => f.Status == WatcherStatus.Paused),
            ErrorWatcherCount = folders.Count(f => f.Status == WatcherStatus.Error),
            QueuedCount = queueStatus.QueuedCount,
            ProcessingCount = queueStatus.ProcessingCount,
            FailedCount = queueStatus.FailedCount,
            OrphanedCount = orphanedCount,
            LastSyncTime = _lastSyncTime,
            IndexedChunkCount = entries.Where(e => e.IsSearchable).Sum(e => e.ChunkCount)
        };
    }

    public async Task<VaultChangeReport> DetectChangesAsync(CancellationToken ct = default)
    {
        var entries = (await ListAsync(ct: ct)).Where(e => !IsRemovalResidue(e)).ToList();
        var sourceChanged = new List<VaultEntry>();
        var vaultChanged = new List<VaultEntry>();
        var sourceDeleted = new List<VaultEntry>();
        var unseenFolders = new HashSet<WatchedFolder>();
        var checkedCount = 0;

        foreach (var entry in entries)
        {
            ct.ThrowIfCancellationRequested();

            // The listing skipped records it could not read, so this only fires if one became unreadable
            // mid-sweep — report it and keep sweeping rather than failing the whole detection over one entry.
            ChangeDetectionResult changes;
            try
            {
                changes = await DetectChangesAsync(entry.SourcePath, unseenFolders, ct);
            }
            catch (VaultRecordUnreadableException ex)
            {
                LogFailedToDetectChanges(_logger, ex, entry.SourcePath);
                continue;
            }

            checkedCount++;
            if (!changes.SourceChanged && !changes.VaultChanged && changes.SourceExists)
            {
                continue;
            }

            var persisted = VaultEntry.LoadByHash(entry.FilepathHash, _storage.BasePath) ?? entry;
            if (!changes.SourceExists)
                sourceDeleted.Add(persisted);
            else if (changes.SourceChanged)
                sourceChanged.Add(persisted);
            else
                vaultChanged.Add(persisted);
        }

        return new VaultChangeReport
        {
            EntriesChecked = checkedCount,
            SourceChanged = sourceChanged,
            VaultChanged = vaultChanged,
            SourceDeleted = sourceDeleted,
            DetectedAt = DateTimeOffset.UtcNow
        };
    }

    public async Task<VaultIndexAudit> AuditIndexAsync(CancellationToken ct = default)
    {
        var searchable = (await ListAsync(ct: ct)).Where(e => e.IsSearchable).ToList();
        var rows = await _pipeline.GetIndexRowCountsAsync(searchable, ct);

        return new VaultIndexAudit
        {
            EntriesAudited = searchable.Count,
            IndexedChunkCount = searchable.Sum(e => e.ChunkCount),
            VectorRowCount = rows.VectorRows,
            KeywordRowCount = rows.KeywordRows,
            MismatchedEntryCount = rows.MismatchedEntries
        };
    }

    public async Task<long> GetStorageSizeAsync(CancellationToken ct = default)
    {
        long total = 0;
        foreach (var entry in await ListAsync(ct: ct))
        {
            ct.ThrowIfCancellationRequested();
            total += await _storage.GetStorageSizeAsync(entry, ct);
        }

        return total;
    }

    private static bool IsRemovalResidue(VaultEntry entry)
        => entry.SyncStatus is SyncStatus.RemovalPending or SyncStatus.RemovalPartial;

    public async Task<string> DiffAsync(string filePath, CancellationToken ct = default)
    {
        var entry = await GetAsync(filePath, ct);
        if (entry == null || !Directory.Exists(entry.VaultPath))
            return "";

        return await _git.DiffAsync(entry.VaultPath, null, ct);
    }

    public async Task<string> DiffLastChangeAsync(string filePath, CancellationToken ct = default)
    {
        var entry = await GetAsync(filePath, ct);
        if (entry == null || !Directory.Exists(entry.VaultPath))
            return "";

        return await _git.DiffLastChangeAsync(entry.VaultPath, null, ct);
    }

    public async Task<IReadOnlyList<GitCommit>> LogAsync(string filePath, int maxCount = 10, CancellationToken ct = default)
    {
        var entry = await GetAsync(filePath, ct);
        if (entry == null || !Directory.Exists(entry.VaultPath))
            return [];

        return await _git.LogAsync(entry.VaultPath, maxCount, ct);
    }

    public async Task<string?> GetContentAtCommitAsync(string filePath, string commitHash, CancellationToken ct = default)
    {
        var entry = await GetAsync(filePath, ct);
        if (entry == null || !Directory.Exists(entry.VaultPath))
            return null;

        var refined = await _git.ShowFileAsync(entry.VaultPath, commitHash, "refined.md", ct);
        var appendText = await _git.ShowFileAsync(entry.VaultPath, commitHash, "append-text.md", ct);
        var qa = await _git.ShowFileAsync(entry.VaultPath, commitHash, "qa.md", ct);

        // The commit itself is unknown to this repo (or git unavailable) only when none of the three
        // tracked files resolve — an entry can legitimately have never had append-text.md/qa.md.
        if (refined == null && appendText == null && qa == null)
            return null;

        var content = new VaultTextContent
        {
            RefinedContent = refined,
            AppendText = appendText,
            QaContent = qa
        };

        return content.GetCombinedContent();
    }

    public async Task<IReadOnlyList<TableArtifact>> GetTablesAsync(string filePath, CancellationToken ct = default)
    {
        var entry = await GetAsync(filePath, ct);
        if (entry == null)
            return [];

        return await _storage.GetTablesAsync(entry, ct);
    }

    public async Task<IReadOnlyList<VaultImage>> GetImageManifestAsync(string filePath, CancellationToken ct = default)
    {
        var entry = await GetAsync(filePath, ct);
        if (entry == null)
            return [];

        return await _storage.GetImageManifestAsync(entry, ct);
    }


    #endregion

    #region Folder Watching

    public async Task<WatchedFolder> AddWatchedFolderAsync(
        string folderPath,
        string? name = null,
        bool isRecursive = true,
        bool autoMemorize = false,
        string[]? includePatterns = null,
        string[]? excludePatterns = null,
        CancellationToken ct = default)
    {
        var fullPath = Path.GetFullPath(folderPath);

        if (!Directory.Exists(fullPath))
            throw new DirectoryNotFoundException($"Folder not found: {fullPath}");

        // Check if already watching
        var existing = _watchedFolders.Folders.FirstOrDefault(f =>
            f.Path.Equals(fullPath, StringComparison.OrdinalIgnoreCase));
        if (existing != null)
        {
            LogFolderAlreadyWatched(_logger, fullPath);
            return existing;
        }

        var folder = WatchedFolder.Create(
            fullPath,
            name ?? Path.GetFileName(fullPath),
            isRecursive,
            autoMemorize);

        folder.SetPatterns(
            includePatterns ?? _options.DefaultIncludePatterns.ToArray(),
            excludePatterns ?? _options.DefaultExcludePatterns.ToArray());

        _watchedFolders.GetOrAdd(folder);

        // Start watching (EnableRealTimeWatch off: the folder is registered for scans and sync, not watched)
        if (_options.EnableRealTimeWatch)
            await _fileWatcher.StartWatchingAsync(folder, ct);

        LogAddedWatchedFolder(_logger, folder.Name, folder.Path);
        return folder;
    }

    public Task<WatchedFolder?> GetWatchedFolderAsync(Guid folderId, CancellationToken ct = default)
    {
        _watchedFolders.TryGet(folderId, out var folder);
        return Task.FromResult(folder);
    }

    public Task<IReadOnlyList<WatchedFolder>> GetAllWatchedFoldersAsync(CancellationToken ct = default)
    {
        return Task.FromResult<IReadOnlyList<WatchedFolder>>(_watchedFolders.Folders.ToList());
    }

    public async Task RemoveWatchedFolderAsync(Guid folderId, bool removeTrackedFiles = false, CancellationToken ct = default)
    {
        if (!_watchedFolders.TryRemove(folderId, out var folder))
            return;

        await _fileWatcher.StopWatchingAsync(folderId, ct);

        if (removeTrackedFiles)
        {
            var prefix = FolderPrefix(folder.Path);
            var entries = await ListAsync(ct: ct);
            foreach (var entry in entries.Where(e => IsUnderFolder(e.SourcePath, prefix)))
            {
                await RemoveAsync(entry.SourcePath, ct);
            }
        }

        LogRemovedWatchedFolder(_logger, folder.Name, folder.Path);
    }

    public async Task PauseWatchingAsync(Guid folderId, CancellationToken ct = default)
    {
        if (!_watchedFolders.TryGet(folderId, out var folder))
            throw new KeyNotFoundException($"Watched folder not found: {folderId}");

        folder.Pause();
        await _fileWatcher.StopWatchingAsync(folderId, ct);
        LogPausedWatching(_logger, folder.Name);
    }

    public async Task ResumeWatchingAsync(Guid folderId, CancellationToken ct = default)
    {
        if (!_watchedFolders.TryGet(folderId, out var folder))
            throw new KeyNotFoundException($"Watched folder not found: {folderId}");

        folder.Resume();
        if (_options.EnableRealTimeWatch)
            await _fileWatcher.StartWatchingAsync(folder, ct);
        LogResumedWatching(_logger, folder.Name);
    }

    public async Task<ScanResult> ScanFolderAsync(string folderPath, CancellationToken ct = default)
    {
        var sw = Stopwatch.StartNew();
        var fullPath = Path.GetFullPath(folderPath);

        if (!Directory.Exists(fullPath))
            throw new DirectoryNotFoundException($"Folder not found: {fullPath}");

        // Get watch options for this folder
        var folder = _watchedFolders.Folders.FirstOrDefault(f =>
            f.Path.Equals(fullPath, StringComparison.OrdinalIgnoreCase));

        IEnumerable<string> includePatterns = folder != null
            ? folder.IncludePatterns
            : _options.DefaultIncludePatterns;
        IEnumerable<string> excludePatterns = folder != null
            ? folder.ExcludePatterns
            : _options.DefaultExcludePatterns;
        var isRecursive = folder?.IsRecursive ?? true;

        var searchOption = isRecursive ? SearchOption.AllDirectories : SearchOption.TopDirectoryOnly;
        var detectedChanges = new List<ChangeDetectionResult>();
        var errors = new List<ScanError>();
        var existingCount = 0;
        var skippedCount = 0;
        var scannedCount = 0;
        var newCount = 0;
        var changedCount = 0;
        var orphanedCount = 0;

        var files = Directory.EnumerateFiles(fullPath, "*", searchOption);

        foreach (var file in files)
        {
            ct.ThrowIfCancellationRequested();
            scannedCount++;

            // Check patterns
            if (!PatternMatcher.ShouldInclude(file, includePatterns, excludePatterns))
            {
                skippedCount++;
                continue;
            }

            // Over FileVaultOptions.MaxFileSizeMB: skipped, like an excluded file, rather than queued to fail.
            if (_options.MaxFileSizeMB > 0 && new FileInfo(file).Length > _options.MaxFileSizeBytes)
            {
                skippedCount++;
                continue;
            }

            try
            {
                var change = await DetectChangesAsync(file, ct);
                detectedChanges.Add(change);

                switch (change.RecommendedAction)
                {
                    case ChangeAction.Memorize when !change.EntryExists:
                        newCount++;
                        break;
                    case ChangeAction.Memorize:
                    case ChangeAction.Refresh:
                        changedCount++;
                        existingCount++;
                        break;
                    case ChangeAction.Remove:
                        orphanedCount++;
                        break;
                    case ChangeAction.None:
                        existingCount++;
                        break;
                }
            }
            catch (OperationCanceledException) when (ct.IsCancellationRequested)
            {
                throw;
            }
            catch (Exception ex)
            {
                errors.Add(new ScanError { FilePath = file, ErrorMessage = ex.Message });
                LogFailedToDetectChanges(_logger, ex, file);
            }
        }

        // Reverse pass: Directory.EnumerateFiles above can only ever yield files that still exist,
        // so a tracked entry whose source was deleted is never visited by the forward loop and
        // DetermineAction's Remove branch can never fire from it. Surface those entries here by
        // walking tracked entries instead of disk files, scoped to this folder.
        var unseenFolders = new HashSet<WatchedFolder>();
        var trackedEntries = await ListAsync(ct: ct);
        foreach (var entry in trackedEntries)
        {
            ct.ThrowIfCancellationRequested();

            if (File.Exists(entry.SourcePath) || !IsWithinScannedFolder(entry.SourcePath, fullPath, isRecursive))
                continue;

            try
            {
                var change = await DetectChangesAsync(entry.SourcePath, unseenFolders, ct);
                if (change.RecommendedAction == ChangeAction.Remove)
                {
                    detectedChanges.Add(change);
                    orphanedCount++;
                }
            }
            catch (OperationCanceledException) when (ct.IsCancellationRequested)
            {
                throw;
            }
            catch (Exception ex)
            {
                errors.Add(new ScanError { FilePath = entry.SourcePath, ErrorMessage = ex.Message });
                LogFailedToDetectChanges(_logger, ex, entry.SourcePath);
            }
        }

        sw.Stop();
        LogScannedFolder(_logger, fullPath, newCount, changedCount, existingCount, sw.ElapsedMilliseconds);

        return new ScanResult
        {
            ScannedCount = scannedCount,
            NewFilesCount = newCount,
            ExistingFilesCount = existingCount,
            ChangedFilesCount = changedCount,
            SkippedFilesCount = skippedCount,
            OrphanedFilesCount = orphanedCount,
            DetectedChanges = detectedChanges,
            ErrorCount = errors.Count,
            Errors = errors,
            Duration = sw.Elapsed
        };
    }

    /// <summary>
    /// Why the files missing from <paramref name="folder"/> are not known to be deleted, or null when it can be read and
    /// holds a file.
    /// </summary>
    internal static FolderHoldReason? HoldReasonOf(WatchedFolder folder)
    {
        try
        {
            var files = Directory.EnumerateFiles(
                folder.Path, "*", folder.IsRecursive ? SearchOption.AllDirectories : SearchOption.TopDirectoryOnly);
            return files.Any() ? null : FolderHoldReason.Empty;
        }
        catch (Exception ex) when (ex is IOException or UnauthorizedAccessException)
        {
            return FolderHoldReason.NotReadable;
        }
    }

    /// <summary>
    /// Whether a (possibly now-deleted) source path falls within the folder being scanned.
    /// </summary>
    /// <remarks>
    /// Compares against the source's parent directory rather than doing a string prefix match on
    /// the full path, so a folder named "A" does not spuriously match a sibling "AB".
    /// </remarks>
    private static bool IsWithinScannedFolder(string sourcePath, string folderFullPath, bool recursive)
    {
        var sourceDirectory = Path.GetDirectoryName(sourcePath);
        if (string.IsNullOrEmpty(sourceDirectory))
            return false;

        var normalizedFolder = Path.TrimEndingDirectorySeparator(folderFullPath);
        if (!recursive)
            return string.Equals(sourceDirectory, normalizedFolder, StringComparison.OrdinalIgnoreCase);

        return sourceDirectory.Equals(normalizedFolder, StringComparison.OrdinalIgnoreCase) ||
               IsUnderFolder(sourceDirectory, FolderPrefix(folderFullPath));
    }

    /// <summary>
    /// The full path of <paramref name="folder"/> ending in exactly one directory separator — the prefix every path
    /// inside the folder starts with, and a sibling that merely shares its leading characters ("docs2" for "docs")
    /// does not.
    /// </summary>
    internal static string FolderPrefix(string folder)
    {
        var full = Path.TrimEndingDirectorySeparator(Path.GetFullPath(folder));
        // A root (a drive root, "/") keeps its separator when trimmed.
        return Path.EndsInDirectorySeparator(full) ? full : full + Path.DirectorySeparatorChar;
    }

    /// <summary>
    /// Whether <paramref name="path"/> lies inside the folder whose <see cref="FolderPrefix"/> is
    /// <paramref name="folderPrefix"/>, at any depth. Case-insensitive, like every other path comparison in the vault.
    /// </summary>
    internal static bool IsUnderFolder(string path, string folderPrefix) =>
        path.StartsWith(folderPrefix, StringComparison.OrdinalIgnoreCase);

    public async Task<ScanResult> ScanFolderAsync(Guid folderId, CancellationToken ct = default)
    {
        if (!_watchedFolders.TryGet(folderId, out var folder))
            throw new KeyNotFoundException($"Watched folder not found: {folderId}");

        return await ScanFolderAsync(folder.Path, ct);
    }

    #endregion

    #region Queue Management

    public Task PauseQueueAsync(CancellationToken ct = default)
    {
        _queue.Pause();
        LogPausedQueue(_logger);
        return Task.CompletedTask;
    }

    public Task ResumeQueueAsync(CancellationToken ct = default)
    {
        _queue.ResumeProcessing();
        LogResumedQueue(_logger);
        return Task.CompletedTask;
    }

    public async Task<QueueStatus> GetQueueStatusAsync(CancellationToken ct = default)
    {
        var stats = await _queue.GetStatisticsAsync(ct);
        return new QueueStatus
        {
            QueuedCount = stats.QueuedCount,
            ProcessingCount = stats.ProcessingCount,
            CompletedCount = stats.CompletedCount,
            FailedCount = stats.FailedCount,
            IsPaused = _queue.IsPaused,
            LastSucceededAt = stats.LastSucceededAt,
            LastAttemptedAt = stats.LastAttemptedAt,
            AverageProcessingTimeMs = stats.AverageProcessingTimeMs
        };
    }

    #endregion

    #region Orphan Management

    public async Task<int> CleanupOrphanedEntriesAsync(CancellationToken ct = default)
    {
        var orphans = await GetOrphanedEntriesAsync(ct);
        var cleanedCount = 0;

        foreach (var entry in orphans)
        {
            try
            {
                // Queue removal job
                await _queue.EnqueueRemoveAsync(entry.FilepathHash, entry.SourcePath, ct: ct);
                cleanedCount++;
            }
            catch (OperationCanceledException) when (ct.IsCancellationRequested)
            {
                throw;
            }
            catch (Exception ex)
            {
                LogFailedToQueueCleanup(_logger, ex, entry.SourcePath);
            }
        }

        if (cleanedCount > 0)
        {
            LogQueuedCleanup(_logger, cleanedCount);
        }

        return cleanedCount;
    }

    public async Task<IReadOnlyList<VaultEntry>> GetOrphanedEntriesAsync(CancellationToken ct = default)
    {
        var entries = await ListAsync(ct: ct);
        return entries.Where(e => !File.Exists(e.SourcePath)).ToList();
    }

    #endregion

    #region Status-based Queries

    public async Task<IReadOnlyList<VaultEntry>> ListByStatusAsync(SyncStatus status, CancellationToken ct = default)
    {
        var entries = await ListAsync(ct: ct);
        return entries.Where(e => e.SyncStatus == status).ToList();
    }

    public async Task<IReadOnlyList<VaultEntry>> GetPendingRemovalsAsync(CancellationToken ct = default)
    {
        var entries = await ListAsync(ct: ct);
        return entries.Where(e =>
            e.SyncStatus == SyncStatus.SourceDeleted ||
            e.SyncStatus == SyncStatus.RemovalPending ||
            e.SyncStatus == SyncStatus.RemovalPartial).ToList();
    }

    public async Task<IReadOnlyList<VaultEntry>> GetPendingEnrichmentAsync(CancellationToken ct = default)
    {
        var entries = await ListAsync(ct: ct);
        return entries.Where(e => e.PendingEnrichment != EnrichmentStages.None).ToList();
    }

    public async Task<VaultEntry> UpgradeAsync(
        string filePath,
        VaultJobPriority priority = VaultJobPriority.Low,
        bool waitForCompletion = false,
        CancellationToken ct = default)
    {
        var fullPath = Path.GetFullPath(filePath);

        var entry = await GetAsync(fullPath, ct)
            ?? throw new InvalidOperationException($"No vault entry exists for: {fullPath}. Use MemorizeAsync first.");

        // An upgrade works from memorize's output and never re-extracts, so refined.md is its precondition.
        if (!entry.RefinedExists)
            throw new InvalidOperationException(
                $"No refined content found at {entry.RefinedMdPath}. Run memorize first. Current stage: {entry.Stage}");

        if (!_options.EnableBackgroundProcessing)
        {
            try
            {
                await _pipeline.UpgradeAsync(entry, ct: ct);
            }
            catch (Exception ex) when (ex is not OperationCanceledException || !ct.IsCancellationRequested)
            {
                throw new InvalidOperationException($"Upgrade failed for {fullPath}: {ex.Message}", ex);
            }

            var upgraded = await GetByHashAsync(entry.FilepathHash, ct) ?? entry;
            RaiseEntryUpgraded(upgraded);
            return upgraded;
        }

        var job = await _queue.EnqueueUpgradeAsync(entry.FilepathHash, fullPath, priority, _options.EffectiveQueueGroupKey, ct);
        LogQueuedUpgrade(_logger, fullPath);
        if (!waitForCompletion)
            return entry;

        var terminal = await _queue.WaitForJobAsync(job.Id, ct);
        if (terminal.Status == VaultJobStatus.Failed)
            throw new InvalidOperationException(
                $"Upgrade job failed for {fullPath}: {terminal.ErrorMessage ?? "unknown error"}");
        if (terminal.Status == VaultJobStatus.Cancelled)
            throw new OperationCanceledException($"Upgrade job was cancelled for {fullPath}.");

        return await GetByHashAsync(entry.FilepathHash, ct) ?? entry;
    }

    public async Task<IReadOnlyList<VaultEntry>> GetErrorEntriesAsync(CancellationToken ct = default)
    {
        var entries = await ListAsync(ct: ct);
        return entries.Where(e =>
            e.SyncStatus == SyncStatus.Error ||
            e.Stage == ProcessingStage.Error).ToList();
    }

    public async Task<IReadOnlyList<VaultEntry>> GetEntriesNeedingSyncAsync(CancellationToken ct = default)
    {
        var entries = await ListAsync(ct: ct);
        return entries.Where(e =>
            e.SyncStatus == SyncStatus.SourceModified ||
            e.SyncStatus == SyncStatus.VaultModified).ToList();
    }

    #endregion

    #region Search

    public async Task<VaultSearchResult> SearchAsync(string query, VaultSearchOptions? options = null, CancellationToken ct = default)
    {
        var sw = Stopwatch.StartNew();
        options ??= VaultSearchOptions.All();

        // A request the vault cannot honour is a setup error, not an empty result.
        if (options.UseReranker && _reranker == null)
        {
            throw new InvalidOperationException(
                "VaultSearchOptions.UseReranker is set but no IReranker is registered. Register one " +
                "(AddLMSupplyReranker, AddOpenAICompatibleReranker, or your own IReranker) or leave UseReranker unset.");
        }

        // The reranker orders candidates, so retrieval fetches more than the caller gets back
        // (the same pool as FluxIndex SearchOptions.RerankCandidateCount).
        var fetchCount = options.UseReranker
            ? Math.Max(options.TopK, options.RerankCandidateCount ?? options.TopK * 3)
            : options.TopK;

        // Every entry whose rows are in the index - not only Stage == Memorized. An entry whose
        // re-index failed (or is still running) keeps its previous generation, and must keep
        // answering; scoping by stage hid exactly those documents. An entry whose source is gone keeps its rows too (the
        // file may come back), but is left out here, before the legs run, so it takes no place among the results.
        var allEntries = (await ListAsync(null, ct)).Where(e => e.IsSearchable && IsOffered(e, options.IncludeDeletedSources)).ToList();
        var entriesDict = allEntries.ToDictionary(e => e.FilepathHash, e => e);

        var (targetEntries, searchedPaths) = ResolvePathScope(allEntries, options.PathScope);

        if (targetEntries.Count == 0)
        {
            sw.Stop();
            return new VaultSearchResult
            {
                Query = query,
                Items = [],
                TotalCount = 0,
                SearchedPaths = searchedPaths,
                DocumentsSearched = 0,
                Duration = sw.Elapsed,
                RequestedStrategy = options.SearchStrategy,
                ExecutedStrategy = options.SearchStrategy
            };
        }

        // Get document IDs to filter search
        var documentIds = targetEntries.Select(e => e.FilepathHash).ToList();

        // Execute pipeline search with the requested strategy
        var pipelineResponse = await _pipeline.SearchAsync(
            query, documentIds, fetchCount, options.MinScore, options.SearchStrategy, options.Fusion, options.LegFailure, ct);

        var ranked = options.UseReranker
            ? await RerankAsync(query, pipelineResponse.Results, options.TopK, options.RerankMaxContentLength, ct)
            : pipelineResponse.Results.Select(r => (Result: r, Score: r.Score, RetrievalScore: (float?)null)).ToList();

        // Map to VaultSearchResultItem
        var items = ranked.Select(x =>
        {
            var r = x.Result;
            entriesDict.TryGetValue(r.DocumentId, out var entry);
            return new VaultSearchResultItem
            {
                Entry = entry!,
                SourcePath = entry?.SourcePath ?? r.DocumentId,
                FileName = entry?.FileName ?? Path.GetFileName(r.DocumentId),
                ChunkIndex = r.ChunkIndex,
                Content = options.IncludeContent ? r.Content : null,
                Score = x.Score,
                RetrievalScore = x.RetrievalScore,
                Metadata = options.IncludeMetadata ? r.Metadata : null
            };
        }).ToList();

        sw.Stop();

        LogSearchCompleted(_logger, query, targetEntries.Count, items.Count, sw.ElapsedMilliseconds);

        return new VaultSearchResult
        {
            Query = query,
            Items = items,
            TotalCount = items.Count,
            SearchedPaths = searchedPaths,
            DocumentsSearched = targetEntries.Count,
            Duration = sw.Elapsed,
            RequestedStrategy = options.SearchStrategy,
            ExecutedStrategy = pipelineResponse.ExecutedStrategy,
            Legs = pipelineResponse.Legs
        };
    }

    public async Task<IReadOnlyList<VaultSimilarEntry>> FindSimilarEntriesAsync(
        string filePath, VaultSimilarityOptions? options = null, CancellationToken ct = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(filePath);
        options ??= new VaultSimilarityOptions();

        var source = await GetAsync(filePath, ct);
        if (source is not { IsSearchable: true })
            throw new ArgumentException($"'{filePath}' is not a searchable entry of this vault.", nameof(filePath));

        var allEntries = (await ListAsync(null, ct)).Where(e => e.IsSearchable).ToList();
        var byHash = allEntries.ToDictionary(e => e.FilepathHash, e => e, StringComparer.OrdinalIgnoreCase);
        var offered = allEntries.Where(e => IsOffered(e, options.IncludeDeletedSources)).ToList();
        var candidates = options.PathScope.Count == 0 && offered.Count == allEntries.Count
            ? null
            : ResolvePathScope(offered, options.PathScope).Entries.Select(e => e.FilepathHash).ToList();

        var results = await _pipeline.FindSimilarDocumentsAsync(source.FilepathHash, candidates, options.TopK, options.MinScore, ct);

        return results
            .Where(r => byHash.ContainsKey(r.DocumentId))
            .Select(r => new VaultSimilarEntry(byHash[r.DocumentId], r.Score, r.ChunkIndex))
            .ToList();
    }

    private static bool IsOffered(VaultEntry entry, bool includeDeletedSources)
        => !IsRemovalResidue(entry) && (includeDeletedSources || entry.SyncStatus != SyncStatus.SourceDeleted);

    /// <summary>
    /// The entries a path scope selects, and the paths it was read as: each scope is a folder (every entry under it), a
    /// file (that entry), or — when the path does not exist — a source-path prefix. An empty scope selects every entry.
    /// </summary>
    private static (List<VaultEntry> Entries, List<string> SearchedPaths) ResolvePathScope(
        List<VaultEntry> allEntries, IReadOnlyList<string> pathScope)
    {
        var searchedPaths = new List<string>();
        if (pathScope.Count == 0)
        {
            searchedPaths.Add("*");
            return (allEntries, searchedPaths);
        }

        var filteredEntries = new List<VaultEntry>();
        foreach (var scope in pathScope)
        {
            var normalizedScope = Path.GetFullPath(scope.TrimEnd('/', '\\'));
            searchedPaths.Add(normalizedScope);

            if (Directory.Exists(normalizedScope))
            {
                var scopePrefix = FolderPrefix(normalizedScope);
                filteredEntries.AddRange(allEntries.Where(e =>
                    IsUnderFolder(e.SourcePath, scopePrefix) ||
                    e.SourcePath.Equals(normalizedScope, StringComparison.OrdinalIgnoreCase)));
            }
            else if (File.Exists(normalizedScope))
            {
                var matchingEntry = allEntries.FirstOrDefault(e =>
                    e.SourcePath.Equals(normalizedScope, StringComparison.OrdinalIgnoreCase));
                if (matchingEntry != null)
                    filteredEntries.Add(matchingEntry);
            }
            else
            {
                filteredEntries.AddRange(allEntries.Where(e =>
                    e.SourcePath.StartsWith(normalizedScope, StringComparison.OrdinalIgnoreCase)));
            }
        }

        return (filteredEntries.Distinct().ToList(), searchedPaths);
    }

    /// <summary>
    /// Orders the retrieved candidates with the registered reranker and keeps <paramref name="topK"/>.
    /// The score becomes the reranker's; the retrieval score is kept alongside.
    /// </summary>
    private async Task<List<(PipelineSearchResult Result, float Score, float? RetrievalScore)>> RerankAsync(
        string query,
        IReadOnlyList<PipelineSearchResult> results,
        int topK,
        int? maxContentLength,
        CancellationToken ct)
    {
        var ranked = new List<(PipelineSearchResult Result, float Score, float? RetrievalScore)>(Math.Min(topK, results.Count));
        if (results.Count == 0)
            return ranked;

        var byId = new Dictionary<string, PipelineSearchResult>(StringComparer.Ordinal);
        var candidates = new List<RetrievalCandidate>(results.Count);
        for (var i = 0; i < results.Count; i++)
        {
            var r = results[i];
            if (!byId.TryAdd(r.ChunkId, r))
                continue;
            candidates.Add(new RetrievalCandidate
            {
                Id = r.ChunkId,
                DocumentId = r.DocumentId,
                ChunkId = r.ChunkId,
                Content = r.Content,
                InitialScore = r.Score,
                InitialRank = i + 1,
                Metadata = r.Metadata,
            });
        }

        var reranked = await _reranker!.RerankAsync(query, candidates, new RerankOptions { TopN = topK, MaxContentLength = maxContentLength }, ct);
        foreach (var item in reranked.OrderBy(x => x.NewRank).ThenByDescending(x => x.RerankScore))
        {
            if (ranked.Count == topK || !byId.Remove(item.Id, out var result))
                continue;
            ranked.Add((result, item.RerankScore, result.Score));
        }

        return ranked;
    }

    #endregion

    #region LoggerMessage Definitions

    [LoggerMessage(Level = LogLevel.Information, Message = "Queued memorize job for {FilePath}")]
    private static partial void LogQueuedMemorize(ILogger logger, string filePath);

    [LoggerMessage(Level = LogLevel.Information, Message = "Queued refresh job for {FilePath}")]
    private static partial void LogQueuedRefresh(ILogger logger, string filePath);

    [LoggerMessage(Level = LogLevel.Information, Message = "Queued upgrade for {FilePath}")]
    private static partial void LogQueuedUpgrade(ILogger logger, string filePath);

    [LoggerMessage(Level = LogLevel.Warning, Message = "An EntryUpgraded handler failed for {Entry}; the upgrade itself is unaffected")]
    private static partial void LogEntryUpgradedFailed(ILogger logger, Exception exception, string entry);

    [LoggerMessage(Level = LogLevel.Warning, Message = "An EntryStateChanged handler failed for {Entry}; the change itself is unaffected")]
    private static partial void LogEntryStateChangedHandlerFailed(ILogger logger, Exception exception, string entry);

    [LoggerMessage(Level = LogLevel.Warning, Message = "Kept {Count} entries of {Path} whose files were not found: the folder is {Reason}, so they are not known to be deleted")]
    private static partial void LogHeldRemovals(ILogger logger, int count, string path, FolderHoldReason reason);

    [LoggerMessage(Level = LogLevel.Error, Message = "Failed to scan folder {Path}")]
    private static partial void LogFailedToScanFolder(ILogger logger, Exception exception, string path);

    [LoggerMessage(Level = LogLevel.Warning, Message = "Failed to load vault entry from {Path}")]
    private static partial void LogFailedToLoadEntry(ILogger logger, Exception exception, string path);

    [LoggerMessage(Level = LogLevel.Warning, Message = "Vault record unreadable, rebuilding it from scratch: {Path}")]
    private static partial void LogRebuildingUnreadableRecord(ILogger logger, Exception exception, string path);

    [LoggerMessage(Level = LogLevel.Warning, Message = "No entry found for {FilePath}")]
    private static partial void LogNoEntryFound(ILogger logger, string filePath);

    [LoggerMessage(Level = LogLevel.Information, Message = "Queued remove job for {FilePath}")]
    private static partial void LogQueuedRemove(ILogger logger, string filePath);

    [LoggerMessage(Level = LogLevel.Error, Message = "Memorize failed for {FilePath}: {Error}")]
    private static partial void LogMemorizeFailed(ILogger logger, string filePath, string error);

    [LoggerMessage(Level = LogLevel.Error, Message = "Refresh failed for {FilePath}: {Error}")]
    private static partial void LogRefreshFailed(ILogger logger, string filePath, string error);

    [LoggerMessage(Level = LogLevel.Information, Message = "Created vault entry for {FilePath} -> {EntryPath}")]
    private static partial void LogCreatedEntry(ILogger logger, string filePath, string entryPath);

    [LoggerMessage(Level = LogLevel.Warning, Message = "Folder already being watched: {Path}")]
    private static partial void LogFolderAlreadyWatched(ILogger logger, string path);

    [LoggerMessage(Level = LogLevel.Information, Message = "Added watched folder: {Name} ({Path})")]
    private static partial void LogAddedWatchedFolder(ILogger logger, string name, string path);

    [LoggerMessage(Level = LogLevel.Information, Message = "Removed watched folder: {Name} ({Path})")]
    private static partial void LogRemovedWatchedFolder(ILogger logger, string name, string path);

    [LoggerMessage(Level = LogLevel.Information, Message = "Paused watching folder: {Name}")]
    private static partial void LogPausedWatching(ILogger logger, string name);

    [LoggerMessage(Level = LogLevel.Information, Message = "Resumed watching folder: {Name}")]
    private static partial void LogResumedWatching(ILogger logger, string name);

    [LoggerMessage(Level = LogLevel.Warning, Message = "Failed to detect changes for file: {Path}")]
    private static partial void LogFailedToDetectChanges(ILogger logger, Exception exception, string path);

    [LoggerMessage(Level = LogLevel.Information, Message = "Scanned folder {Path}: {New} new, {Changed} changed, {Existing} existing in {Duration}ms")]
    private static partial void LogScannedFolder(ILogger logger, string path, int @new, int changed, int existing, long duration);

    [LoggerMessage(Level = LogLevel.Information, Message = "Paused queue processing")]
    private static partial void LogPausedQueue(ILogger logger);

    [LoggerMessage(Level = LogLevel.Information, Message = "Resumed queue processing")]
    private static partial void LogResumedQueue(ILogger logger);

    [LoggerMessage(Level = LogLevel.Warning, Message = "Failed to queue cleanup for orphaned entry: {Path}")]
    private static partial void LogFailedToQueueCleanup(ILogger logger, Exception exception, string path);

    [LoggerMessage(Level = LogLevel.Information, Message = "Queued cleanup for {Count} orphaned entries")]
    private static partial void LogQueuedCleanup(ILogger logger, int count);

    [LoggerMessage(Level = LogLevel.Information, Message = "Search '{Query}' in {Count} documents returned {Results} results in {Duration}ms")]
    private static partial void LogSearchCompleted(ILogger logger, string query, int count, int results, long duration);

    [LoggerMessage(Level = LogLevel.Information, Message = "Moved entry {PreviousPath} to {SourcePath}: {VectorChunks} vector and {KeywordChunks} keyword chunks re-keyed, none re-embedded")]
    private static partial void LogMovedEntry(ILogger logger, string previousPath, string sourcePath, int vectorChunks, int keywordChunks);

    [LoggerMessage(Level = LogLevel.Information, Message = "Moved entry {PreviousPath} to {SourcePath}: same entry, record updated only")]
    private static partial void LogMovedRecordOnly(ILogger logger, string previousPath, string sourcePath);

    [LoggerMessage(Level = LogLevel.Warning, Message = "Moving {PreviousPath} to {DestinationPath} failed ({ExceptionType}); moving the entry directory back")]
    private static partial void LogMoveUndoing(ILogger logger, string previousPath, string destinationPath, string exceptionType);

    [LoggerMessage(Level = LogLevel.Error, Message = "Moving the entry directory back from {DestinationPath} to {PreviousPath} failed; the entry record may name the wrong path")]
    private static partial void LogMoveUndoFailed(ILogger logger, Exception exception, string previousPath, string destinationPath);

    [LoggerMessage(Level = LogLevel.Warning, Message = "Folder move: {SourcePath} was not moved to {DestinationPath}")]
    private static partial void LogFolderEntryMoveFailed(ILogger logger, Exception exception, string sourcePath, string destinationPath);


    #endregion
}
