using FluxIndex.Core.Domain.ValueObjects;
using FluxFeed.Domain.Entities;
using FluxFeed.Domain.Enums;
using FluxFeed.Domain.ValueObjects;
using FluxFeed.Options;

using SyncStatus = FluxFeed.Domain.Enums.SyncStatus;

namespace FluxFeed.Interfaces;

/// <summary>
/// Main vault service interface.
/// Provides simplified commands for file tracking and processing.
/// </summary>
public interface IVault
{
    /// <summary>
    /// Base path for the vault (.vault directory).
    /// </summary>
    string VaultBasePath { get; }

    // === Core Commands ===

    /// <summary>
    /// Memorizes a file through the full pipeline.
    /// Flow: extract → chunk → embed → commit
    /// For new files or when source has changed.
    /// </summary>
    Task<VaultEntry> MemorizeAsync(string filePath, CancellationToken ct = default);

    /// <summary>
    /// Memorizes a file through the full pipeline, optionally awaiting terminal completion.
    /// When <paramref name="waitForCompletion"/> is <c>false</c> this is identical to
    /// <see cref="MemorizeAsync(string, CancellationToken)"/>. When <c>true</c> and background
    /// processing is enabled, it enqueues the job and awaits its terminal state (no polling),
    /// then returns the entry at its terminal (Memorized) stage — so callers need not poll or
    /// treat an early-stage entry as "done". A failed or cancelled job surfaces as an exception
    /// rather than a silently-incomplete entry.
    /// </summary>
    /// <param name="filePath">Source file to memorize.</param>
    /// <param name="waitForCompletion">Await terminal completion before returning.</param>
    /// <param name="ct">Cancellation token.</param>
    /// <returns>The vault entry; at its terminal stage when <paramref name="waitForCompletion"/> is true.</returns>
    /// <exception cref="InvalidOperationException">The memorize job failed.</exception>
    /// <exception cref="OperationCanceledException">The memorize job was cancelled.</exception>
    Task<VaultEntry> MemorizeAsync(string filePath, bool waitForCompletion, CancellationToken ct = default);

    /// <summary>
    /// Refreshes a file's vault content without re-extraction.
    /// Flow: chunk → embed → commit (skip extraction)
    /// Use when vault/ files (append-text.md, qa.md) were manually edited.
    /// </summary>
    Task<VaultEntry> RefreshAsync(string filePath, CancellationToken ct = default);

    /// <summary>
    /// Refreshes a file's vault content without re-extraction, optionally awaiting the terminal
    /// completion of the queued refresh job. With background processing enabled the single-argument
    /// overload only enqueues the job and returns the entry as it was before the refresh; pass
    /// <paramref name="waitForCompletion"/> = true to get the re-indexed entry (and its new commit)
    /// back — the counterpart of <see cref="MemorizeAsync(string, bool, CancellationToken)"/>.
    /// </summary>
    /// <param name="filePath">Source file whose vault content changed.</param>
    /// <param name="waitForCompletion">Await terminal completion before returning.</param>
    /// <param name="ct">Cancellation token.</param>
    /// <returns>The vault entry; re-read after the refresh when <paramref name="waitForCompletion"/> is true.</returns>
    /// <exception cref="InvalidOperationException">The refresh job failed, or no queue worker is running.</exception>
    /// <exception cref="OperationCanceledException">The refresh job was cancelled.</exception>
    Task<VaultEntry> RefreshAsync(string filePath, bool waitForCompletion, CancellationToken ct = default);

    /// <summary>
    /// Memorizes a file at a given queue priority.
    /// </summary>
    /// <remarks>
    /// The queue has always ordered by priority, but nothing on this interface could set it — every path
    /// enqueued at <see cref="VaultJobPriority.Normal"/>, so a bulk sync and a user waiting on one file
    /// competed on equal terms. Reported by a multi-tenant consumer that needed interactive work to overtake
    /// a background crawl.
    /// </remarks>
    Task<VaultEntry> MemorizeAsync(
        string filePath,
        VaultJobPriority priority,
        bool waitForCompletion = false,
        CancellationToken ct = default);

    /// <summary>
    /// Refreshes a file at a given queue priority. Counterpart of
    /// <see cref="MemorizeAsync(string, VaultJobPriority, bool, CancellationToken)"/>.
    /// </summary>
    Task<VaultEntry> RefreshAsync(
        string filePath,
        VaultJobPriority priority,
        bool waitForCompletion = false,
        CancellationToken ct = default);

    /// <summary>
    /// Syncs all watched folders and queues necessary memorize/refresh operations.
    /// Detects changes and queues appropriate jobs.
    /// </summary>
    /// <remarks>
    /// Entries whose file is gone are removed only with <see cref="Options.FileVaultOptions.AutoCleanupOrphans"/>, and never
    /// while their watched folder cannot be read or holds no file — see <see cref="SyncResult.HeldFolders"/>.
    /// </remarks>
    Task<SyncResult> SyncAsync(CancellationToken ct = default);

    /// <summary>
    /// Syncs all watched folders, enqueuing the work it finds at a given priority.
    /// </summary>
    /// <remarks>
    /// A sync can queue thousands of jobs at once. At the default priority those sit ahead of anything a user
    /// asks for afterwards purely by arriving first; running a crawl at <see cref="VaultJobPriority.Low"/> is
    /// what lets interactive work through without the consumer building a scheduler of its own.
    /// </remarks>
    Task<SyncResult> SyncAsync(VaultJobPriority priority, CancellationToken ct = default);

    /// <summary>
    /// Detects what kind of changes exist for a file.
    /// Combines content-hash check (source changes) and git status (vault changes).
    /// </summary>
    Task<ChangeDetectionResult> DetectChangesAsync(string filePath, CancellationToken ct = default);

    /// <summary>
    /// Runs change detection for every entry of the vault that is not being removed, persists each entry's
    /// refreshed <see cref="VaultEntry.SyncStatus"/>, and reports what changed.
    /// </summary>
    /// <remarks>
    /// This is the sweep <see cref="GetEntriesNeedingSyncAsync"/> reads the results of. It costs, per entry past
    /// <see cref="ProcessingStage.Source"/>, a hash of the source file and a <c>git status</c> process in the
    /// entry's vault directory — tens of milliseconds per entry — so call it when you need fresh sync state,
    /// not as a status read. <see cref="SyncAsync(CancellationToken)"/> and <see cref="ScanFolderAsync(string, CancellationToken)"/>
    /// run the same detection for the files they visit.
    /// </remarks>
    Task<VaultChangeReport> DetectChangesAsync(CancellationToken ct = default);

    // === Entry Management ===

    /// <summary>
    /// Gets a vault entry by source file path.
    /// Returns null if entry doesn't exist.
    /// </summary>
    Task<VaultEntry?> GetAsync(string filePath, CancellationToken ct = default);

    /// <summary>
    /// Gets a vault entry by filepath hash.
    /// </summary>
    Task<VaultEntry?> GetByHashAsync(string filepathHash, CancellationToken ct = default);

    /// <summary>
    /// Lists all vault entries, optionally filtered by stage.
    /// </summary>
    Task<IReadOnlyList<VaultEntry>> ListAsync(ProcessingStage? stageFilter = null, CancellationToken ct = default);

    /// <summary>
    /// Lists the entry directories whose metadata record exists but cannot be read.
    /// </summary>
    /// <remarks>
    /// These entries are absent from <see cref="ListAsync"/> because there is nothing readable to
    /// return for them. Without this, a damaged record is indistinguishable from an entry that was
    /// never added, and no caller can offer to repair or discard it.
    /// </remarks>
    Task<IReadOnlyList<string>> ListUnreadableAsync(CancellationToken ct = default);

    /// <summary>
    /// Removes a vault entry and its associated data.
    /// Also removes chunks from vector store.
    /// </summary>
    Task RemoveAsync(string filePath, CancellationToken ct = default);

    /// <summary>
    /// Removes multiple vault entries and their associated data.
    /// Processes each path sequentially; skips paths with no matching entry.
    /// </summary>
    Task RemoveAsync(IEnumerable<string> filePaths, CancellationToken ct = default);

    /// <summary>
    /// Records that a tracked file now lives at <paramref name="destinationPath"/>: the entry, its vault history and its
    /// index rows move to the new path without extracting, chunking or embedding anything again.
    /// </summary>
    /// <remarks>
    /// <para>
    /// A vault entry and its chunks are identified by a hash of the file path, so a moved file used to mean
    /// <see cref="RemoveAsync(string, CancellationToken)"/> plus <see cref="MemorizeAsync(string, CancellationToken)"/> —
    /// every chunk extracted and embedded again, and the document missing from search in between. This re-keys what is
    /// there instead: the entry directory (with its git history — <see cref="LogAsync"/> at the new path shows the
    /// commits made before the move), the entry record, and every index leg (vector store, keyword index, GraphRAG graph),
    /// whose chunks get the ids a memorize at the new path would give them and new provenance metadata
    /// (<c>source_path</c>, <c>file_name</c>, <c>filepath_hash</c>, <c>document_id</c>). Vectors are kept as stored.
    /// </para>
    /// <para>
    /// It does not move the file itself; call it after the file has moved (for example from
    /// <see cref="IFileWatcherService.FileRenamed"/>). It runs immediately rather than through the queue, and refuses
    /// while a queued or running job targets either path; a job enqueued while it runs is not held back.
    /// </para>
    /// <para>
    /// A rename that only changes letter case names the same entry (paths are compared case-insensitively), so only
    /// the record's <see cref="VaultEntry.SourcePath"/> changes; the index keeps the previous spelling in its metadata
    /// until the next memorize, and <see cref="VaultMoveResult.IndexRekeyed"/> is <c>false</c>.
    /// </para>
    /// <para>
    /// The default implementation throws <see cref="NotSupportedException"/>; <c>VaultManager</c> implements it.
    /// </para>
    /// </remarks>
    /// <param name="sourcePath">The path the entry is tracked under.</param>
    /// <param name="destinationPath">The file's new path.</param>
    /// <param name="ct">Cancellation token.</param>
    /// <returns>What moved.</returns>
    /// <exception cref="ArgumentException">Both paths are the same.</exception>
    /// <exception cref="KeyNotFoundException">No entry tracks <paramref name="sourcePath"/>.</exception>
    /// <exception cref="InvalidOperationException">
    /// The destination is already tracked, the entry is being removed or has a queued or running job, or a stored chunk
    /// cannot be re-keyed (see <see cref="IVaultPipeline.ReassignAsync"/>) — in every case with nothing changed.
    /// </exception>
    Task<VaultMoveResult> MoveAsync(string sourcePath, string destinationPath, CancellationToken ct = default)
        => throw new NotSupportedException($"{GetType().Name} does not support MoveAsync.");

    /// <summary>
    /// Moves every entry tracked under <paramref name="sourceFolder"/> to the same relative path under
    /// <paramref name="destinationFolder"/> — <see cref="MoveAsync"/> once per entry. An entry that cannot be moved is
    /// reported in <see cref="VaultFolderMoveResult.Errors"/> and left where it was; the others still move.
    /// </summary>
    /// <remarks>
    /// Entries match by path prefix up to a directory separator, so moving <c>docs</c> does not touch <c>docs2</c>.
    /// The default implementation throws <see cref="NotSupportedException"/>; <c>VaultManager</c> implements it.
    /// </remarks>
    /// <param name="sourceFolder">The folder the entries are tracked under.</param>
    /// <param name="destinationFolder">The folder's new path.</param>
    /// <param name="ct">Cancellation token.</param>
    Task<VaultFolderMoveResult> MoveFolderAsync(string sourceFolder, string destinationFolder, CancellationToken ct = default)
        => throw new NotSupportedException($"{GetType().Name} does not support MoveFolderAsync.");

    /// <summary>
    /// Bulk-removes everything belonging to this (tenant-scoped) vault from the shared search
    /// backends — vectors and, when a keyword index is wired, its rows too — in one filtered delete
    /// per backend rather than a per-entry loop. Requires the vault to be tenant-scoped
    /// (<see cref="FluxFeed.Options.FileVaultOptions.VaultId"/> set); throws otherwise.
    /// Returns the number of chunks removed (both backends hold the same chunks, so this is not a
    /// sum). Entry metadata/storage is not touched — callers that also drop the vault directory
    /// should do so separately.
    /// </summary>
    Task<int> PurgeAsync(CancellationToken ct = default);

    // === Status & History ===

    /// <summary>
    /// Gets the overall vault status from the entry records, the queue and the watchers — at the cost of listing
    /// the entries. It runs no change detection, queries no index leg and writes nothing.
    /// </summary>
    /// <remarks>
    /// Entries being removed (<see cref="SyncStatus.RemovalPending"/>, <see cref="SyncStatus.RemovalPartial"/>)
    /// are left out of <see cref="VaultStatus.TotalEntries"/>, the stage counts and
    /// <see cref="VaultStatus.OrphanedCount"/>; the two removal counts report them. For fresh sync state call
    /// <see cref="DetectChangesAsync(CancellationToken)"/>, for index rows <see cref="AuditIndexAsync"/>, for disk
    /// usage <see cref="GetStorageSizeAsync"/>.
    /// </remarks>
    Task<VaultStatus> StatusAsync(CancellationToken ct = default);

    /// <summary>
    /// Compares what the searchable entries claim to have indexed with what each index leg holds for them.
    /// </summary>
    /// <remarks>
    /// Counts are taken per entry through each leg's own id enumeration, so they are scoped to this vault even
    /// on a store shared with others — one enumeration per registered leg per entry, a round trip per entry on a
    /// remote store.
    /// </remarks>
    Task<VaultIndexAudit> AuditIndexAsync(CancellationToken ct = default);

    /// <summary>
    /// Total bytes on disk under the entry directories of the vault (records, artifacts, images and each entry's
    /// git history). Walks every entry directory.
    /// </summary>
    Task<long> GetStorageSizeAsync(CancellationToken ct = default);

    /// <summary>
    /// Rebuilds the keyword-index rows of every searchable entry whose keyword leg disagrees with its vector
    /// leg (<see cref="VaultIndexAudit.MismatchedEntryCount"/>), from the rows the vector store already holds.
    /// Nothing is re-embedded. Use it once after upgrading a vault whose documents are not all re-indexed;
    /// pause the queue while it runs. A call that returns leaves every entry it checked agreeing on both legs:
    /// an entry whose keyword leg still lacks rows after the rewrite is a failure whose
    /// <see cref="Domain.Exceptions.KeywordIndexRepairFailure.Error"/> is a
    /// <see cref="Domain.Exceptions.KeywordLegShortfallException"/> naming the missing chunk ids.
    /// </summary>
    /// <exception cref="InvalidOperationException">No keyword index or no vector store is registered.</exception>
    /// <exception cref="Domain.Exceptions.KeywordIndexRepairException">Some entries failed; the others were rewritten and the exception names the failed ones.</exception>
    Task<KeywordIndexRepairResult> RepairKeywordIndexAsync(CancellationToken ct = default);

    /// <summary>
    /// Rebuilds the keyword-index rows of the searchable entries <paramref name="scope"/> selects, from the
    /// rows the vector store already holds. Nothing is re-embedded.
    /// </summary>
    /// <remarks>
    /// <see cref="KeywordIndexRepairScope.All"/> is the way to re-index the keyword leg alone after switching
    /// the text analyzer or the keyword field set: those change what the rows contain, not which rows exist,
    /// so the mismatch-only overload finds nothing to do while a full re-memorize re-extracts and re-embeds
    /// everything. Pause the queue while it runs.
    /// </remarks>
    /// <exception cref="InvalidOperationException">No keyword index or no vector store is registered.</exception>
    /// <exception cref="Domain.Exceptions.KeywordIndexRepairException">Some entries failed; the others were rewritten and the exception names the failed ones.</exception>
    Task<KeywordIndexRepairResult> RepairKeywordIndexAsync(KeywordIndexRepairScope scope, CancellationToken ct = default);

    /// <summary>
    /// Rebuilds the keyword-index rows of the entries tracked under <paramref name="filePaths"/>, as
    /// <see cref="RepairKeywordIndexAsync(KeywordIndexRepairScope, CancellationToken)"/> does for the whole vault. For
    /// retrying the entries a <see cref="Domain.Exceptions.KeywordIndexRepairException"/> named in its
    /// <see cref="Domain.Exceptions.KeywordIndexRepairException.Failures"/>.
    /// </summary>
    /// <remarks>The default implementation throws <see cref="NotSupportedException"/>; <c>VaultManager</c> implements it.</remarks>
    /// <param name="filePaths">Source paths of tracked entries.</param>
    /// <param name="scope">Which of those entries to rewrite.</param>
    /// <param name="ct">Cancellation token.</param>
    /// <exception cref="KeyNotFoundException">A path is not tracked by this vault — nothing is rewritten.</exception>
    /// <exception cref="Domain.Exceptions.KeywordIndexRepairException">Some entries failed; the others were rewritten.</exception>
    /// <exception cref="InvalidOperationException">No keyword index or no vector store is registered.</exception>
    Task<KeywordIndexRepairResult> RepairKeywordIndexAsync(IReadOnlyList<string> filePaths, KeywordIndexRepairScope scope, CancellationToken ct = default)
        => throw new NotSupportedException($"{GetType().Name} does not support RepairKeywordIndexAsync for a list of paths.");

    /// <summary>
    /// Gets the diff between the working tree and HEAD for a vault entry's vault/ directory — i.e.
    /// uncommitted changes only. This vault normally auto-commits after every successful
    /// Memorize/RefreshAsync, so the working tree is typically clean by the time a caller gets around
    /// to checking, and this returns an empty string almost every time. Use
    /// <see cref="DiffLastChangeAsync"/> to see what the most recent commit actually changed.
    /// </summary>
    Task<string> DiffAsync(string filePath, CancellationToken ct = default);

    /// <summary>
    /// Gets the diff between HEAD and the commit before it for a vault entry's vault/ directory —
    /// "what did the last Memorize/RefreshAsync actually change", which <see cref="DiffAsync"/>
    /// structurally can't answer once the auto-commit that follows every update has already run. On
    /// the entry's very first commit (no prior commit to diff against), compares against the empty
    /// tree instead, so the first commit's content still shows up as an addition rather than an
    /// empty result. Empty string when the entry has no commits at all.
    /// </summary>
    Task<string> DiffLastChangeAsync(string filePath, CancellationToken ct = default);

    /// <summary>
    /// Gets the commit history for a vault entry.
    /// </summary>
    Task<IReadOnlyList<GitCommit>> LogAsync(string filePath, int maxCount = 10, CancellationToken ct = default);

    /// <summary>
    /// Gets the entry's combined text content (the same shape <see cref="ChangeDetectionResult"/>'s
    /// stage/status pair works against — refined.md + append-text.md + qa.md) as it existed at a
    /// specific commit from <see cref="LogAsync"/>, without checking anything out or mutating the
    /// vault. Read-only counterpart to reconstructing a past version: callers that want to actually
    /// roll back write the returned content through the entry's normal update path (e.g.
    /// <see cref="RefreshAsync(string, CancellationToken)"/>) themselves.
    /// </summary>
    /// <param name="filePath">Source file path identifying the entry.</param>
    /// <param name="commitHash">A commit hash from this entry's <see cref="LogAsync"/> history.</param>
    /// <param name="ct">Cancellation token.</param>
    /// <returns>
    /// The combined content at that commit, or null when the entry doesn't exist, the commit is
    /// unknown, or git is unavailable.
    /// </returns>
    Task<string?> GetContentAtCommitAsync(string filePath, string commitHash, CancellationToken ct = default);

    /// <summary>
    /// Lists the images recorded for an entry's document, including each one's description (or its
    /// most recent enrichment failure, if still pending) — the same manifest
    /// <see cref="FluxFeed.Services.VaultPipeline"/> reads to decide which images still need
    /// describing, exposed here as a read-only facade method so a caller does not have to reach for
    /// the storage layer to observe what an <see cref="IVaultImageEnricher"/> wrote. Returns an
    /// empty list when the entry doesn't exist or has no images.
    /// </summary>
    /// <param name="filePath">Source file path identifying the entry.</param>
    /// <param name="ct">Cancellation token.</param>
    Task<IReadOnlyList<VaultImage>> GetImageManifestAsync(string filePath, CancellationToken ct = default);

    /// <summary>
    /// Gets the tables of an entry's document as structured rows, in document order — header rows, page or sheet,
    /// caption, merged cells, and the reader's confidence. Rebuilt on re-extraction and removed with the entry; the
    /// chunks holding a table's rows carry its id (<c>table_id</c>). Returns an empty list when the entry doesn't exist
    /// or its document has no tables.
    /// </summary>
    /// <param name="filePath">Source file path identifying the entry.</param>
    /// <param name="ct">Cancellation token.</param>
    Task<IReadOnlyList<TableArtifact>> GetTablesAsync(string filePath, CancellationToken ct = default);

    // === Folder Watching ===

    /// <summary>
    /// Registers a folder with this vault and, when <see cref="Options.FileVaultOptions.EnableRealTimeWatch"/> is on,
    /// starts a file-system watcher on it.
    /// </summary>
    /// <remarks>
    /// <para>
    /// Registration makes the folder part of <see cref="SyncAsync(CancellationToken)"/>, <see cref="ScanFolderAsync(Guid, CancellationToken)"/>
    /// and <see cref="StatusAsync"/>, and starts the shared <see cref="IFileWatcherService"/> on it. With
    /// <paramref name="autoMemorize"/> the vault follows the folder by itself: a created or changed file is memorized,
    /// a deleted one removed, a renamed file or folder moved (<see cref="MoveAsync"/> / <see cref="MoveFolderAsync"/>,
    /// nothing embedded again). Without it the watcher only raises its events, for the caller to act on.
    /// </para>
    /// <para>
    /// The folder belongs to the vault, not to the scope it was added from: every scoped instance of the container's
    /// vault, and every call on a tenant vault from <see cref="IVaultFactory"/>, sees the same folders. Folders are not
    /// persisted across restarts. A <c>VaultManager</c> constructed by hand keeps its folders to itself and applies no
    /// changes.
    /// </para>
    /// </remarks>
    /// <param name="folderPath">The folder; it must exist.</param>
    /// <param name="name">Display name; defaults to the folder's name.</param>
    /// <param name="isRecursive">Whether subfolders are watched and scanned too.</param>
    /// <param name="autoMemorize">
    /// Whether the vault applies the folder's changes by itself (see remarks). Recorded on
    /// <see cref="WatchedFolder.AutoMemorize"/>.
    /// </param>
    /// <param name="includePatterns">Glob patterns a file must match; defaults to <see cref="Options.FileVaultOptions.DefaultIncludePatterns"/>.</param>
    /// <param name="excludePatterns">Glob patterns that exclude a file; defaults to <see cref="Options.FileVaultOptions.DefaultExcludePatterns"/>.</param>
    /// <param name="ct">Cancellation token.</param>
    /// <returns>The registered folder, or the existing registration when the folder is already registered.</returns>
    Task<WatchedFolder> AddWatchedFolderAsync(
        string folderPath,
        string? name = null,
        bool isRecursive = true,
        bool autoMemorize = false,
        string[]? includePatterns = null,
        string[]? excludePatterns = null,
        CancellationToken ct = default);

    /// <summary>
    /// Gets a watched folder by ID.
    /// </summary>
    Task<WatchedFolder?> GetWatchedFolderAsync(Guid folderId, CancellationToken ct = default);

    /// <summary>
    /// Gets all watched folders.
    /// </summary>
    Task<IReadOnlyList<WatchedFolder>> GetAllWatchedFoldersAsync(CancellationToken ct = default);

    /// <summary>
    /// Stops watching a folder and unregisters it.
    /// </summary>
    /// <param name="folderId">The folder returned by <see cref="AddWatchedFolderAsync"/>.</param>
    /// <param name="removeTrackedFiles">
    /// Also removes every entry whose source file lies inside the folder, at any depth. A sibling folder that
    /// shares the name's leading characters (<c>docs2</c> for <c>docs</c>) is not inside it.
    /// </param>
    /// <param name="ct">Cancellation token.</param>
    Task RemoveWatchedFolderAsync(Guid folderId, bool removeTrackedFiles = false, CancellationToken ct = default);

    /// <summary>
    /// Pauses watching a folder.
    /// </summary>
    Task PauseWatchingAsync(Guid folderId, CancellationToken ct = default);

    /// <summary>
    /// Resumes watching a folder.
    /// </summary>
    Task ResumeWatchingAsync(Guid folderId, CancellationToken ct = default);

    /// <summary>
    /// Scans a folder and detects changes.
    /// </summary>
    Task<ScanResult> ScanFolderAsync(string folderPath, CancellationToken ct = default);

    /// <summary>
    /// Scans a watched folder by ID.
    /// </summary>
    Task<ScanResult> ScanFolderAsync(Guid folderId, CancellationToken ct = default);

    // === Queue Management ===

    /// <summary>
    /// Pauses the background queue processing.
    /// </summary>
    Task PauseQueueAsync(CancellationToken ct = default);

    /// <summary>
    /// Resumes the background queue processing.
    /// </summary>
    Task ResumeQueueAsync(CancellationToken ct = default);

    /// <summary>
    /// Gets the current queue status.
    /// </summary>
    Task<QueueStatus> GetQueueStatusAsync(CancellationToken ct = default);

    // === Maintenance ===

    /// <summary>
    /// Cleans up orphaned entries (source files that no longer exist).
    /// </summary>
    Task<int> CleanupOrphanedEntriesAsync(CancellationToken ct = default);

    /// <summary>
    /// Gets orphaned entries.
    /// </summary>
    Task<IReadOnlyList<VaultEntry>> GetOrphanedEntriesAsync(CancellationToken ct = default);

    // === Status-based Queries ===

    /// <summary>
    /// Lists entries filtered by sync status.
    /// </summary>
    Task<IReadOnlyList<VaultEntry>> ListByStatusAsync(SyncStatus status, CancellationToken ct = default);

    /// <summary>
    /// Gets entries that are pending removal (SourceDeleted, RemovalPending, or RemovalPartial).
    /// </summary>
    Task<IReadOnlyList<VaultEntry>> GetPendingRemovalsAsync(CancellationToken ct = default);

    /// <summary>
    /// Gets entries that are in an error state.
    /// </summary>
    Task<IReadOnlyList<VaultEntry>> GetErrorEntriesAsync(CancellationToken ct = default);

    /// <summary>
    /// Gets entries still waiting for an enrichment stage (<see cref="VaultEntry.PendingEnrichment"/> is not
    /// <see cref="Domain.Enums.EnrichmentStages.None"/>) — what <see cref="Options.FileVaultOptions.DeferEnrichment"/> left for
    /// an upgrade. The host decides when to call <see cref="UpgradeAsync"/> for them.
    /// </summary>
    Task<IReadOnlyList<VaultEntry>> GetPendingEnrichmentAsync(CancellationToken ct = default);

    /// <summary>
    /// Runs the enrichment stages a file's entry is still waiting for — image descriptions, contextual enrichment — and
    /// re-indexes only the chunks whose text changed; unchanged chunks keep their vectors and the source is not
    /// re-extracted. With background processing it queues an upgrade job (same priority and grouping rules as a
    /// refresh); pass <paramref name="waitForCompletion"/> = true to get the upgraded entry back.
    /// </summary>
    /// <exception cref="InvalidOperationException">No entry exists, it has no refined content yet, or the upgrade failed.</exception>
    /// <exception cref="OperationCanceledException">The upgrade job was cancelled.</exception>
    Task<VaultEntry> UpgradeAsync(
        string filePath,
        VaultJobPriority priority = VaultJobPriority.Low,
        bool waitForCompletion = false,
        CancellationToken ct = default);

    /// <summary>
    /// Raised after an upgrade finished for an entry — run directly or by the background queue — with the entry as it
    /// now stands (<see cref="VaultEntry.PendingEnrichment"/> says what is still left, <see cref="VaultEntry.ChunkCount"/>
    /// what is indexed). Not raised for a failed upgrade. A handler that throws is logged and does not affect the upgrade
    /// or other handlers.
    /// </summary>
    event EventHandler<VaultEntry>? EntryUpgraded;

    /// <summary>
    /// Raised after every persisted change of an entry's <see cref="VaultEntryState"/> — stage, sync status, pending
    /// enrichment, chunk count or last error — whatever made it: memorize, refresh, upgrade, the background queue (including
    /// a job that failed), recovery, synchronization, a move (<see cref="VaultEntryStateChange.PreviousFilepathHash"/>), and
    /// removal (<see cref="VaultEntryStateChange.Current"/> is <c>null</c>). One change is raised per write that changed
    /// that state, so a status display can follow the vault without polling it.
    /// </summary>
    /// <remarks>
    /// Raised on the thread that wrote the change, after the write — keep a handler short and hand longer work off. It covers
    /// changes made by any vault instance over the same vault directory in this process. A handler that throws is logged and
    /// does not affect the write or other handlers.
    /// </remarks>
    event EventHandler<VaultEntryStateChange>? EntryStateChanged;

    /// <summary>
    /// Gets entries that need synchronization (SourceModified or VaultModified).
    /// </summary>
    Task<IReadOnlyList<VaultEntry>> GetEntriesNeedingSyncAsync(CancellationToken ct = default);

    // === Search ===

    /// <summary>
    /// Searches indexed content with path-based scope filtering.
    /// </summary>
    /// <param name="query">Search query text.</param>
    /// <param name="options">Search options including path scope.</param>
    /// <param name="ct">Cancellation token.</param>
    /// <returns>Search results. An empty result means nothing matched; a search that could not run throws.</returns>
    /// <exception cref="InvalidOperationException">The options ask for something the vault cannot honour (for example a reranker that is not registered).</exception>
    /// <remarks>Failures of the index or the embedding service propagate as the exception they raised.</remarks>
    Task<VaultSearchResult> SearchAsync(string query, VaultSearchOptions? options = null, CancellationToken ct = default);

    /// <summary>
    /// The memorized entries closest to the entry at <paramref name="filePath"/> — «documents like this one» — ranked by
    /// how close they are, the entry itself excluded. Closeness is the vault's: the centroid of the entry's stored chunk
    /// vectors is searched against the other entries' chunks, and each entry scores by its best chunk.
    /// </summary>
    /// <param name="filePath">The source path of a memorized entry.</param>
    /// <param name="options">Scope, number of results and minimum score.</param>
    /// <param name="ct">Cancellation token.</param>
    /// <returns>Similar entries, closest first. Empty when nothing else is in scope or above the minimum score.</returns>
    /// <exception cref="ArgumentException"><paramref name="filePath"/> is not a searchable entry of this vault.</exception>
    /// <exception cref="InvalidOperationException">The vault has no vector store, or the entry was stored without vectors.</exception>
    Task<IReadOnlyList<VaultSimilarEntry>> FindSimilarEntriesAsync(
        string filePath, VaultSimilarityOptions? options = null, CancellationToken ct = default);
}

/// <summary>
/// Options for <see cref="IVault.FindSimilarEntriesAsync"/>.
/// </summary>
public sealed class VaultSimilarityOptions
{
    /// <summary>
    /// Paths (folders, files or path prefixes) the similar entries must be under; empty = the whole vault. Read the same
    /// way as <see cref="VaultSearchOptions.PathScope"/>.
    /// </summary>
    public IReadOnlyList<string> PathScope { get; init; } = [];

    /// <summary>Maximum number of entries returned. Default 10.</summary>
    public int TopK { get; init; } = 10;

    /// <summary>Minimum similarity (the best chunk's score) an entry needs to be returned. Default 0.</summary>
    public float MinScore { get; init; }

    /// <summary>
    /// Whether entries whose source file is gone (<see cref="SyncStatus.SourceDeleted"/>, set by a sync, a folder scan or
    /// <see cref="IVault.DetectChangesAsync(CancellationToken)"/>) are compared too. Default <c>false</c>. Their index rows are kept until the
    /// entry is removed, so a file that comes back is found again after the next sync without being embedded again. Entries
    /// of a watched folder that cannot be read or is empty (<see cref="SyncResult.HeldFolders"/>) are not marked and stay in.
    /// </summary>
    public bool IncludeDeletedSources { get; init; }
}

/// <summary>
/// One entry similar to the requested one.
/// </summary>
/// <param name="Entry">The similar entry.</param>
/// <param name="Score">Its similarity: the score of its chunk closest to the requested entry's centroid.</param>
/// <param name="ChunkIndex">The index of that chunk.</param>
public sealed record VaultSimilarEntry(VaultEntry Entry, float Score, int ChunkIndex);

/// <summary>
/// Result of change detection for a file.
/// </summary>
public sealed class ChangeDetectionResult
{
    /// <summary>
    /// The file path that was checked.
    /// </summary>
    public string FilePath { get; init; } = string.Empty;

    /// <summary>
    /// Whether an entry exists for this file.
    /// </summary>
    public bool EntryExists { get; init; }

    /// <summary>
    /// Whether the source file content has changed (content-hash mismatch).
    /// </summary>
    public bool SourceChanged { get; init; }

    /// <summary>
    /// Whether vault files have been modified (git status shows changes).
    /// </summary>
    public bool VaultChanged { get; init; }

    /// <summary>
    /// Whether the entry's extraction was made by an extractor older than the current one, under
    /// <c>FileVaultOptions.Reextraction</c> (always false when that is <see cref="ReextractionPolicy.Never"/>). An
    /// outdated entry with an unchanged source and an unmodified vault is recommended for Memorize.
    /// </summary>
    public bool ExtractionOutdated { get; init; }

    /// <summary>
    /// Whether the entry's chunks were embedded under another embedding identity than the one the embedding service
    /// reports now (<see cref="VaultEntry.EmbeddedIdentity"/> — provider, model, dimension, revision). Its vectors are not
    /// comparable with new queries, so the entry is recommended for Refresh (re-embedding its stored text) — or Memorize
    /// when it has no refined content. Entries memorized before identities were recorded are not judged.
    /// </summary>
    public bool EmbeddingOutdated { get; init; }

    /// <summary>
    /// Whether the source file exists on disk.
    /// </summary>
    public bool SourceExists { get; init; }

    /// <summary>
    /// The recommended action based on detected changes.
    /// </summary>
    public ChangeAction RecommendedAction { get; init; }

    /// <summary>
    /// List of modified vault files (if any).
    /// </summary>
    public IReadOnlyList<string> ModifiedVaultFiles { get; init; } = [];

    /// <summary>
    /// Whether any changes were detected.
    /// </summary>
    public bool HasChanges => SourceChanged || VaultChanged;

    // === File Metadata ===

    /// <summary>
    /// File name without path.
    /// </summary>
    public string FileName { get; init; } = string.Empty;

    /// <summary>
    /// File extension including dot (e.g., ".pdf").
    /// </summary>
    public string FileExtension { get; init; } = string.Empty;

    /// <summary>
    /// File size in bytes. Null if file doesn't exist.
    /// </summary>
    public long? FileSize { get; init; }

    /// <summary>
    /// File last modified time. Null if file doesn't exist.
    /// </summary>
    public DateTimeOffset? FileModifiedAt { get; init; }

    // === Vault Status ===

    /// <summary>
    /// Processing stage if entry exists.
    /// </summary>
    public ProcessingStage? Stage { get; init; }

    /// <summary>
    /// Sync status if entry exists.
    /// </summary>
    public SyncStatus? SyncStatus { get; init; }

    /// <summary>
    /// Number of chunks if memorized.
    /// </summary>
    public int? ChunkCount { get; init; }

    /// <summary>
    /// Last error message if any.
    /// </summary>
    public string? LastError { get; init; }

    /// <summary>
    /// The error that started the current failure episode. Differs from <see cref="LastError"/> once
    /// a retry has failed for its own reason, and it is the one that carries the original diagnosis
    /// (see <see cref="Domain.Entities.VaultEntry.FirstError"/>).
    /// </summary>
    public string? FirstError { get; init; }
}

/// <summary>
/// Recommended action based on change detection.
/// </summary>
public enum ChangeAction
{
    /// <summary>
    /// No action needed - file is up to date.
    /// </summary>
    None = 0,

    /// <summary>
    /// Memorize - new file or source changed.
    /// </summary>
    Memorize = 1,

    /// <summary>
    /// Refresh - only vault files changed.
    /// </summary>
    Refresh = 2,

    /// <summary>
    /// Remove - source file no longer exists.
    /// </summary>
    Remove = 3
}

/// <summary>
/// Vault status summary.
/// </summary>
public sealed class VaultStatus
{
    // Entry counts by stage
    public int TotalEntries { get; init; }
    public int SourceCount { get; init; }
    public int ExtractedCount { get; init; }
    public int RefinedCount { get; init; }
    public int MemorizedCount { get; init; }
    public int StaleCount { get; init; }
    public int ErrorStageCount { get; init; }

    /// <summary>
    /// What an extraction made now would be recorded as — the registered extractor and FluxFeed's pipeline revision.
    /// Null when the extractor reports no identity.
    /// </summary>
    public ExtractionIdentity? CurrentExtraction { get; init; }

    /// <summary>
    /// Entries whose extraction is older than <see cref="CurrentExtraction"/> under <c>FileVaultOptions.Reextraction</c>
    /// — what turning it on, or a sync under it, would re-extract. With the policy at
    /// <see cref="ReextractionPolicy.Never"/> this counts at <see cref="ReextractionPolicy.WhenExtractorChanges"/>, so the
    /// number can be read before deciding. Entries extracted before identities were recorded are included.
    /// </summary>
    public int OutdatedExtractionCount { get; init; }

    /// <summary>
    /// The embedding identity the embedding service reports now; null without one (keyword-only) or while it cannot report
    /// one yet.
    /// </summary>
    public EmbeddingIdentity? CurrentEmbedding { get; init; }

    /// <summary>
    /// Memorized entries whose chunks were embedded under another identity than <see cref="CurrentEmbedding"/> — what a
    /// sync re-embeds after the embedding model changed. Entries memorized before identities were recorded are not counted.
    /// </summary>
    public int OutdatedEmbeddingCount { get; init; }

    // SyncStatus counts
    public int InSyncCount { get; init; }
    public int SourceModifiedCount { get; init; }
    public int VaultModifiedCount { get; init; }
    public int SourceDeletedCount { get; init; }
    public int RemovalPendingCount { get; init; }
    public int RemovalPartialCount { get; init; }
    public int ErrorCount { get; init; }

    // Watcher status
    public int ActiveWatcherCount { get; init; }
    public int PausedWatcherCount { get; init; }
    public int ErrorWatcherCount { get; init; }

    // Queue status
    public int QueuedCount { get; init; }
    public int ProcessingCount { get; init; }
    public int FailedCount { get; init; }
    public int OrphanedCount { get; init; }

    // Timing
    public DateTimeOffset? LastSyncTime { get; init; }
    public DateTimeOffset StatusAsOf { get; init; } = DateTimeOffset.UtcNow;

    /// <summary>Chunks the searchable entries claim to have indexed (sum of <see cref="VaultEntry.ChunkCount"/>), read from the records.</summary>
    public int IndexedChunkCount { get; init; }
}

/// <summary>
/// Outcome of <see cref="IVault.DetectChangesAsync(CancellationToken)"/>. The entries are as persisted after detection.
/// </summary>
public sealed class VaultChangeReport
{
    /// <summary>Entries whose change detection ran (every entry not being removed).</summary>
    public int EntriesChecked { get; init; }

    /// <summary>Entries whose source content no longer matches the hash recorded at extraction.</summary>
    public IReadOnlyList<VaultEntry> SourceChanged { get; init; } = [];

    /// <summary>Entries whose vault files have uncommitted modifications (and whose source did not change).</summary>
    public IReadOnlyList<VaultEntry> VaultChanged { get; init; } = [];

    /// <summary>Entries whose source file no longer exists.</summary>
    public IReadOnlyList<VaultEntry> SourceDeleted { get; init; } = [];

    /// <summary>When the sweep finished.</summary>
    public DateTimeOffset DetectedAt { get; init; } = DateTimeOffset.UtcNow;
}

/// <summary>
/// Outcome of <see cref="IVault.AuditIndexAsync"/> for the searchable entries. A leg that is not registered is
/// <c>null</c>, not zero: zero would read as an empty index.
/// </summary>
public sealed class VaultIndexAudit
{
    /// <summary>Searchable entries audited.</summary>
    public int EntriesAudited { get; init; }

    /// <summary>Chunks the audited entries claim to have indexed (sum of <see cref="VaultEntry.ChunkCount"/>).</summary>
    public int IndexedChunkCount { get; init; }

    /// <summary>Rows the vector store holds for the audited entries; <c>null</c> without a vector store.</summary>
    public int? VectorRowCount { get; init; }

    /// <summary>Rows the keyword index holds for the audited entries; <c>null</c> without a keyword index.</summary>
    public int? KeywordRowCount { get; init; }

    /// <summary>
    /// Entries whose vector and keyword legs hold different id sets — the drift a re-index of that entry, or
    /// <see cref="IVault.RepairKeywordIndexAsync(CancellationToken)"/>, removes. Zero when fewer than two legs are registered.
    /// </summary>
    public int MismatchedEntryCount { get; init; }
}

/// <summary>
/// Queue status summary.
/// </summary>
public sealed class QueueStatus
{
    public int QueuedCount { get; init; }
    public int ProcessingCount { get; init; }
    public int CompletedCount { get; init; }
    public int FailedCount { get; init; }
    public bool IsPaused { get; init; }

    /// <summary>When a job last finished successfully. See <c>QueueStatistics.LastSucceededAt</c>.</summary>
    public DateTimeOffset? LastSucceededAt { get; init; }

    /// <summary>When the queue last did anything at all. See <c>QueueStatistics.LastAttemptedAt</c>.</summary>
    public DateTimeOffset? LastAttemptedAt { get; init; }

    public double AverageProcessingTimeMs { get; init; }
}

/// <summary>
/// What <see cref="IVault.MoveAsync"/> moved.
/// </summary>
public sealed class VaultMoveResult
{
    /// <summary>The path the entry was tracked under.</summary>
    public string SourcePath { get; init; } = string.Empty;

    /// <summary>The path the entry is tracked under now.</summary>
    public string DestinationPath { get; init; } = string.Empty;

    /// <summary>The entry's filepath hash (document id) before the move.</summary>
    public string PreviousFilepathHash { get; init; } = string.Empty;

    /// <summary>The entry's filepath hash (document id) after the move.</summary>
    public string FilepathHash { get; init; } = string.Empty;

    /// <summary>
    /// Whether the index rows were re-keyed. <c>false</c> only when both paths name the same entry (a rename that
    /// changes letter case only), where the record alone changes.
    /// </summary>
    public bool IndexRekeyed { get; init; }

    /// <summary>Chunks the vector store moved.</summary>
    public int VectorChunksMoved { get; init; }

    /// <summary>Chunks the keyword index moved; 0 without a keyword index.</summary>
    public int KeywordChunksMoved { get; init; }

    /// <summary>What the GraphRAG graph rewrote, or <c>null</c> without a GraphRAG service.</summary>
    public FluxIndex.Core.Application.Interfaces.GraphReassignResult? Graph { get; init; }
}

/// <summary>
/// What <see cref="IVault.MoveFolderAsync"/> moved and what it could not.
/// </summary>
public sealed class VaultFolderMoveResult
{
    /// <summary>The entries that moved.</summary>
    public IReadOnlyList<VaultMoveResult> Moved { get; init; } = [];

    /// <summary>The entries that did not move, each with the reason. They are still tracked under their old path.</summary>
    public IReadOnlyList<VaultMoveError> Errors { get; init; } = [];

    /// <summary>Number of entries that did not move.</summary>
    public int ErrorCount => Errors.Count;

    /// <summary>Whether every entry under the folder moved.</summary>
    public bool IsSuccess => Errors.Count == 0;
}

/// <summary>
/// An entry <see cref="IVault.MoveFolderAsync"/> could not move.
/// </summary>
public sealed class VaultMoveError
{
    /// <summary>The path the entry is still tracked under.</summary>
    public string SourcePath { get; init; } = string.Empty;

    /// <summary>The path it was to move to.</summary>
    public string DestinationPath { get; init; } = string.Empty;

    /// <summary>Why it did not move.</summary>
    public string ErrorMessage { get; init; } = string.Empty;

    /// <summary>The exception the move threw.</summary>
    public Exception? Exception { get; init; }
}

/// <summary>
/// Sync operation result.
/// </summary>
public sealed class SyncResult
{
    // Queued job counts
    public int MemorizeQueuedCount { get; init; }
    public int RefreshQueuedCount { get; init; }
    public int RemoveQueuedCount { get; init; }

    // Skip counts
    public int SkippedCount { get; init; }

    // Error tracking
    public int ErrorCount { get; init; }
    public IReadOnlyList<SyncError> Errors { get; init; } = [];

    // Folder scanning
    public int FoldersScanned { get; init; }
    public int NewFilesDiscovered { get; init; }
    public int ChangedFilesDetected { get; init; }

    // Orphan management
    public int OrphansDetected { get; init; }
    public int OrphansQueued { get; init; }

    /// <summary>
    /// Watched folders whose missing files were not taken for deletions, because the folder itself could not be seen:
    /// it could not be read, or it held no file at all. Their entries are kept and are not in
    /// <see cref="OrphansDetected"/>. If the files are gone for good, remove them with
    /// <see cref="IVault.CleanupOrphanedEntriesAsync"/>.
    /// </summary>
    public IReadOnlyList<HeldFolder> HeldFolders { get; init; } = [];

    // Timing
    public DateTimeOffset StartedAt { get; init; }
    public DateTimeOffset CompletedAt { get; init; }
    public TimeSpan Duration => CompletedAt - StartedAt;

    public bool IsSuccess => ErrorCount == 0;
    public int TotalQueuedCount => MemorizeQueuedCount + RefreshQueuedCount + RemoveQueuedCount;
}

/// <summary>
/// A watched folder whose entries a sync kept although their files were not found.
/// </summary>
/// <param name="Path">The watched folder.</param>
/// <param name="Reason">Why its files could not be judged deleted.</param>
/// <param name="EntryCount">How many entries were kept.</param>
public sealed record HeldFolder(string Path, FolderHoldReason Reason, int EntryCount);

/// <summary>
/// Why a sync did not take the missing files of a folder for deletions.
/// </summary>
public enum FolderHoldReason
{
    /// <summary>The folder does not exist or could not be read, e.g. a share that is not connected.</summary>
    NotReadable = 0,

    /// <summary>The folder is there and holds no file, e.g. the mount point of a volume that is not mounted.</summary>
    Empty = 1,
}

/// <summary>
/// Sync error details.
/// </summary>
public sealed class SyncError
{
    public string FilePath { get; init; } = string.Empty;
    public string ErrorMessage { get; init; } = string.Empty;
    public string? ErrorCode { get; init; }
    public Exception? Exception { get; init; }
}

/// <summary>
/// Folder scan result.
/// </summary>
public sealed class ScanResult
{
    // File counts
    public int ScannedCount { get; init; }
    public int NewFilesCount { get; init; }
    public int ExistingFilesCount { get; init; }
    public int ChangedFilesCount { get; init; }
    public int SkippedFilesCount { get; init; }
    public int OrphanedFilesCount { get; init; }

    // Results
    public IReadOnlyList<ChangeDetectionResult> DetectedChanges { get; init; } = [];

    // Errors
    public int ErrorCount { get; init; }
    public IReadOnlyList<ScanError> Errors { get; init; } = [];

    // Timing
    public TimeSpan Duration { get; init; }
}

/// <summary>
/// Scan error details.
/// </summary>
public sealed class ScanError
{
    public string FilePath { get; init; } = string.Empty;
    public string ErrorMessage { get; init; } = string.Empty;
}

/// <summary>
/// Search strategy for vault content search. The facade owns this enum (rather than reusing one of
/// FluxIndex.Core's overlapping <c>SearchStrategy</c> types) so the public surface stays self-contained.
/// </summary>
public enum VaultSearchStrategy
{
    /// <summary>
    /// Dense vector (semantic) search only. Default — preserves pre-strategy behavior.
    /// </summary>
    Vector = 0,

    /// <summary>
    /// Hybrid vector + keyword fused search. When <c>IKeywordSearchService</c> is registered, the keyword leg is that
    /// same index (the one the <see cref="Keyword"/> strategy searches and ingestion writes), fused through the
    /// registered <c>IHybridSearchService</c> or the stock one; otherwise a vector store with native hybrid (e.g.
    /// sqlite-vec + FTS5) fuses over its own keyword rows. With neither, the request executes as
    /// <see cref="Vector"/> and the result reports that via <see cref="VaultSearchResult.ExecutedStrategy"/>
    /// (no silent mismatch). <c>IVaultPipeline.HybridKeywordLeg</c> says which leg is in use.
    /// </summary>
    Hybrid = 1,

    /// <summary>
    /// Pure keyword (BM25) search via <c>IKeywordSearchService</c> — no embedding call, no vector
    /// leg. Requires the consumer to register <c>IKeywordSearchService</c> in the same container
    /// (FileVault's own ingestion writes to it whenever it is present); when it is absent the request
    /// executes as <see cref="Vector"/> and the result reports that via
    /// <see cref="VaultSearchResult.ExecutedStrategy"/> (no silent mismatch). Deliberately routed
    /// through <c>IKeywordSearchService</c> directly rather than <c>IHybridSearchService</c> with
    /// <c>VectorWeight=0</c>: the latter still generates a query embedding and runs a vector search
    /// it then discards, which is not what a caller asking for keyword-only search wants.
    /// </summary>
    Keyword = 2,
}

/// <summary>
/// The fusion a <see cref="VaultSearchStrategy.Hybrid"/> vault search uses (<see cref="VaultSearchOptions.Fusion"/>).
/// </summary>
/// <param name="Method">How the two legs' results are combined.</param>
/// <param name="VectorWeight">
/// Weight of the vector leg, 0.0 to 1.0; the keyword leg gets <c>1 - VectorWeight</c>. Null (the default) pins only the
/// method and leaves both weights to FluxIndex's per-query choice — e.g. <c>new VaultSearchFusion(FusionMethod.RRF)</c>
/// is rank fusion with the weights the query heuristic picks.
/// </param>
public sealed record VaultSearchFusion(FluxIndex.Core.Domain.Models.FusionMethod Method, double? VectorWeight = null)
{
    /// <summary>Weight of the vector leg, 0.0 to 1.0; null leaves both weights to FluxIndex.</summary>
    public double? VectorWeight { get; } = VectorWeight is null or (>= 0.0 and <= 1.0)
        ? VectorWeight
        : throw new ArgumentOutOfRangeException(nameof(VectorWeight), VectorWeight, "VectorWeight must be between 0.0 and 1.0.");

    /// <summary>Weight of the keyword leg: <c>1 - VectorWeight</c>; null when <see cref="VectorWeight"/> is.</summary>
    public double? KeywordWeight => 1.0 - VectorWeight;
}

/// <summary>
/// Search options for vault content search.
/// </summary>
public sealed class VaultSearchOptions
{
    /// <summary>
    /// Path scope for search. Can be:
    /// - Empty/null: Search all indexed files
    /// - "folder/": Search all files in folder (recursive)
    /// - "folder/file.pdf": Search only in specific file
    /// - Multiple paths: Search in all specified paths
    /// </summary>
    public IReadOnlyList<string> PathScope { get; init; } = [];

    /// <summary>
    /// Maximum number of results to return.
    /// </summary>
    public int TopK { get; init; } = 10;

    /// <summary>
    /// Minimum score threshold for results.
    /// </summary>
    /// <remarks>
    /// The threshold is on the strategy's own relevance score: cosine similarity for
    /// <see cref="VaultSearchStrategy.Vector"/>, the BM25 score for <see cref="VaultSearchStrategy.Keyword"/>.
    /// For <see cref="VaultSearchStrategy.Hybrid"/> it is a similarity floor on the vector leg, applied
    /// before fusion — one similarity-sized value therefore means the same thing whether the request runs
    /// as vector or as hybrid. It is not compared with the fused score, which is rank-sized (about 0.01).
    /// A chunk the keyword leg matches is still fused in, whatever its similarity.
    /// </remarks>
    public float MinScore { get; init; }

    /// <summary>
    /// Whether to include chunk content in results.
    /// </summary>
    public bool IncludeContent { get; init; } = true;

    /// <summary>
    /// Whether to include metadata in results.
    /// </summary>
    public bool IncludeMetadata { get; init; } = true;

    /// <summary>
    /// Search strategy to use. Defaults to <see cref="VaultSearchStrategy.Vector"/>. A
    /// <see cref="VaultSearchStrategy.Hybrid"/> request is honored when the consumer registered
    /// <c>IKeywordSearchService</c> (fused through a registered <c>IHybridSearchService</c> or the stock one), when the
    /// vector store exposes a native hybrid path, or when an <c>IHybridSearchService</c> alone is registered
    /// (<c>IVaultPipeline.HybridKeywordLeg</c> says which); a
    /// <see cref="VaultSearchStrategy.Keyword"/> request is honored only when the consumer registered
    /// <c>IKeywordSearchService</c>. Either degrades to vector when its backend is absent, and the
    /// degradation is reported on <see cref="VaultSearchResult.ExecutedStrategy"/>.
    /// </summary>
    public VaultSearchStrategy SearchStrategy { get; init; } = VaultSearchStrategy.Vector;

    /// <summary>
    /// Reorder the retrieved chunks with the registered <c>IReranker</c> (FluxIndex) before returning
    /// <see cref="TopK"/> of them. Default <c>false</c>. Setting it with no reranker registered throws
    /// <see cref="InvalidOperationException"/>. When set, <see cref="VaultSearchResultItem.Score"/> is the
    /// reranker's score and <see cref="VaultSearchResultItem.RetrievalScore"/> keeps the retrieval score;
    /// <see cref="MinScore"/> still filters on the retrieval score, before reranking. Same meaning as FluxIndex
    /// <c>SearchOptions.UseReranker</c>.
    /// </summary>
    public bool UseReranker { get; init; }

    /// <summary>
    /// How many chunks retrieval hands the reranker when <see cref="UseReranker"/> is set:
    /// <c>Max(TopK, RerankCandidateCount ?? TopK * 3)</c>. Ignored otherwise. Same meaning as FluxIndex
    /// <c>SearchOptions.RerankCandidateCount</c>.
    /// </summary>
    public int? RerankCandidateCount { get; init; }

    /// <summary>
    /// How many characters of each chunk the reranker reads. Null (the default) hands it the whole chunk. Set it when the
    /// reranker's server rejects long input or bills by it. Ignored when <see cref="UseReranker"/> is not set. Same
    /// meaning as FluxIndex <c>SearchOptions.RerankMaxContentLength</c>.
    /// </summary>
    public int? RerankMaxContentLength { get; init; }

    /// <summary>
    /// How a <see cref="VaultSearchStrategy.Hybrid"/> search fuses its vector and keyword legs. Null (the default)
    /// leaves the choice to FluxIndex's hybrid search, so its default — and any change to it — applies. Set it to
    /// pin a retrieval policy, e.g. <c>new VaultSearchFusion(FusionMethod.RRF)</c> to keep rank fusion with FluxIndex's
    /// per-query weights, or <c>new VaultSearchFusion(FusionMethod.RRF, VectorWeight: 0.5)</c> to fix them too. Ignored by the <see cref="VaultSearchStrategy.Vector"/> and <see cref="VaultSearchStrategy.Keyword"/>
    /// strategies and when a hybrid request degrades to vector. A native hybrid store
    /// (<c>IVaultPipeline.HybridKeywordLeg</c> = <c>Native</c>) fuses by rank only: there a method other than
    /// <see cref="FluxIndex.Core.Domain.Models.FusionMethod.RRF"/> throws <see cref="NotSupportedException"/> instead of being ignored.
    /// </summary>
    public VaultSearchFusion? Fusion { get; init; }

    /// <summary>
    /// What a <see cref="VaultSearchStrategy.Hybrid"/> search does when one of its legs fails. The default,
    /// <see cref="FluxIndex.Core.Domain.Models.LegFailureMode.Degrade"/>, answers from the other leg and says so in
    /// <see cref="VaultSearchResult.IsDegraded"/>; <see cref="FluxIndex.Core.Domain.Models.LegFailureMode.Throw"/> fails
    /// the search with <see cref="FluxIndex.Core.Domain.Models.HybridSearchLegException"/> (on the store-native leg, with
    /// the store's own exception). A search no leg could answer throws in both modes. Ignored by the other strategies,
    /// which have one leg and throw when it fails.
    /// </summary>
    public FluxIndex.Core.Domain.Models.LegFailureMode LegFailure { get; init; }

    /// <summary>
    /// Whether entries whose source file is gone (<see cref="SyncStatus.SourceDeleted"/>, set by a sync, a folder scan or
    /// <see cref="IVault.DetectChangesAsync(CancellationToken)"/>) are searched too. Default <c>false</c>. Their index rows are kept until the
    /// entry is removed, so a file that comes back is found again after the next sync without being embedded again. Entries
    /// of a watched folder that cannot be read or is empty (<see cref="SyncResult.HeldFolders"/>) are not marked and stay in.
    /// </summary>
    public bool IncludeDeletedSources { get; init; }

    /// <summary>
    /// Creates options for searching all files.
    /// </summary>
    public static VaultSearchOptions All(int topK = 10) => new() { TopK = topK };

    /// <summary>
    /// Creates options for searching within specific paths.
    /// </summary>
    public static VaultSearchOptions ForPaths(params string[] paths) => new() { PathScope = paths };

    /// <summary>
    /// Creates options for searching within a single folder.
    /// </summary>
    public static VaultSearchOptions ForFolder(string folderPath) => new() { PathScope = [folderPath.TrimEnd('/', '\\')] };

    /// <summary>
    /// Creates options for searching a single file.
    /// </summary>
    public static VaultSearchOptions ForFile(string filePath) => new() { PathScope = [filePath] };
}

/// <summary>
/// Single search result item.
/// </summary>
public sealed class VaultSearchResultItem
{
    /// <summary>
    /// The vault entry this result belongs to.
    /// </summary>
    public VaultEntry Entry { get; init; } = null!;

    /// <summary>
    /// Source file path.
    /// </summary>
    public string SourcePath { get; init; } = string.Empty;

    /// <summary>
    /// File name.
    /// </summary>
    public string FileName { get; init; } = string.Empty;

    /// <summary>
    /// Chunk index within the document.
    /// </summary>
    public int ChunkIndex { get; init; }

    /// <summary>
    /// Chunk content (if included).
    /// </summary>
    public string? Content { get; init; }

    /// <summary>
    /// Relevance score: the retrieval strategy's own score (see <see cref="VaultSearchOptions.MinScore"/>), or the
    /// reranker's when <see cref="VaultSearchOptions.UseReranker"/> is set - on the reranker's scale, which is not
    /// necessarily 0 to 1.
    /// </summary>
    public float Score { get; init; }

    /// <summary>
    /// The retrieval score this chunk had before reranking; <c>null</c> when the search was not reranked.
    /// </summary>
    public float? RetrievalScore { get; init; }

    /// <summary>
    /// Chunk metadata (if included).
    /// </summary>
    public Dictionary<string, object>? Metadata { get; init; }
}

/// <summary>
/// Search result from vault search.
/// </summary>
public sealed class VaultSearchResult
{
    /// <summary>
    /// The search query.
    /// </summary>
    public string Query { get; init; } = string.Empty;

    /// <summary>
    /// Search results ordered by relevance.
    /// </summary>
    public IReadOnlyList<VaultSearchResultItem> Items { get; init; } = [];

    /// <summary>
    /// Total number of results found (before TopK limit).
    /// </summary>
    public int TotalCount { get; init; }

    /// <summary>
    /// Paths that were searched.
    /// </summary>
    public IReadOnlyList<string> SearchedPaths { get; init; } = [];

    /// <summary>
    /// Number of documents that were searched.
    /// </summary>
    public int DocumentsSearched { get; init; }

    /// <summary>
    /// Search duration.
    /// </summary>
    public TimeSpan Duration { get; init; }

    /// <summary>
    /// The strategy the caller requested (echo of <see cref="VaultSearchOptions.SearchStrategy"/>).
    /// </summary>
    public VaultSearchStrategy RequestedStrategy { get; init; } = VaultSearchStrategy.Vector;

    /// <summary>
    /// The strategy actually executed. May differ from <see cref="RequestedStrategy"/> when a
    /// <see cref="VaultSearchStrategy.Hybrid"/> request degrades to vector because no keyword leg is
    /// available (no <c>IKeywordSearchService</c>, no hybrid service, no native hybrid store). Consumers should report this value (not the request)
    /// as the effective strategy.
    /// </summary>
    public VaultSearchStrategy ExecutedStrategy { get; init; } = VaultSearchStrategy.Vector;

    /// <summary>
    /// What each leg of a hybrid search did - completed with how many candidates, failed with which exception, or not
    /// available. Empty for the other strategies and for a store-native hybrid search that succeeded, which does not
    /// report its legs.
    /// </summary>
    public IReadOnlyList<FluxIndex.Core.Domain.Models.HybridLegReport> Legs { get; init; } = [];

    /// <summary>
    /// Whether a leg of the hybrid search failed and the items come from the others: an empty or short result may then
    /// mean an outage, not that nothing matches.
    /// </summary>
    public bool IsDegraded => Legs.Any(leg => leg.Status == FluxIndex.Core.Domain.Models.HybridLegStatus.Failed);

    /// <summary>
    /// Creates an empty result.
    /// </summary>
    public static VaultSearchResult Empty(string query) => new()
    {
        Query = query,
        Items = [],
        TotalCount = 0
    };
}
