using System.Text.Json;
using System.Text.Json.Serialization;
using FluxIndex.Core.Domain.ValueObjects;
using FluxFeed.Domain.Enums;
using FluxFeed.Domain.Exceptions;
using FluxFeed.Domain.ValueObjects;
using FluxFeed.Services;

namespace FluxFeed.Domain.Entities;

/// <summary>
/// Represents a file entry in the vault with its processing state.
/// Directory structure:
/// .vault/{filepath-hash}/
/// ├── meta.json          (git 추적 X)
/// ├── images/            (git 추적 X)
/// │   └── manifest.json
/// └── vault/             (git 추적 O)
///     ├── .git/
///     ├── refined.md     (추출 + 보정 결과)
///     ├── append-text.md (사용자 추가 텍스트)
///     └── qa.md          (사용자 Q and A)
/// </summary>
public sealed class VaultEntry
{
    private static readonly JsonSerializerOptions s_readJsonOptions = new()
    {
        Converters = { new JsonStringEnumConverter() }
    };

    private static readonly JsonSerializerOptions s_writeJsonOptions = new()
    {
        WriteIndented = true,
        Converters = { new JsonStringEnumConverter() }
    };

    // What this instance last read from or wrote to disk, and under which key — the «before» of the next persisted change.
    private VaultEntryState? _persisted;
    private string? _persistedHash;

    /// <summary>
    /// Unique identifier for this vault entry.
    /// </summary>
    public Guid Id { get; private set; }

    /// <summary>
    /// Hash of the normalized file path (used as directory name).
    /// </summary>
    public string FilepathHash { get; private set; } = string.Empty;

    /// <summary>
    /// Original file path.
    /// </summary>
    public string SourcePath { get; private set; } = string.Empty;

    /// <summary>
    /// Content hash of the source file (for change detection).
    /// </summary>
    public ContentHash? SourceContentHash { get; private set; }

    /// <summary>
    /// File name without path.
    /// </summary>
    public string FileName => Path.GetFileName(SourcePath);

    /// <summary>
    /// Current processing stage.
    /// </summary>
    public ProcessingStage Stage { get; private set; }

    /// <summary>
    /// Base path for the vault (.vault directory).
    /// </summary>
    public string VaultBasePath { get; private set; } = string.Empty;

    /// <summary>
    /// Timestamp when source was registered.
    /// </summary>
    public DateTimeOffset CreatedAt { get; private set; }

    /// <summary>
    /// Timestamp of last processing.
    /// </summary>
    public DateTimeOffset? LastProcessedAt { get; private set; }

    /// <summary>
    /// Last error message if processing failed.
    /// </summary>
    public string? LastError { get; private set; }

    /// <summary>
    /// The error that started the current failure episode, preserved even as <see cref="LastError"/>
    /// is overwritten by subsequent failures.
    /// <para>
    /// A retry that fails for a different reason than the original would otherwise erase the only
    /// record of why processing first broke — and the original reason is the one that carries the
    /// extractor's diagnosis (e.g. a parse-failure classification). Cleared whenever the entry
    /// reaches a successful stage or is reset, so it always describes the current episode.
    /// </para>
    /// </summary>
    public string? FirstError { get; private set; }

    /// <summary>
    /// Number of retry attempts for the current operation.
    /// Reset to 0 on successful processing.
    /// </summary>
    public int RetryCount { get; private set; }

    /// <summary>
    /// Number of chunks the last successful memorize indexed. A later failure leaves it as it was:
    /// re-indexing swaps generations only once the new one is durably written, so the rows it counts
    /// are still in the index (see <see cref="IsSearchable"/>).
    /// </summary>
    public int ChunkCount { get; private set; }

    /// <summary>
    /// True when the index currently holds rows for this entry, whatever the outcome of the last
    /// attempt: a memorized entry, or one whose re-index is in progress or failed while its previous
    /// generation stays in place. <see cref="ProcessingStage.Stale"/> is excluded by definition (the
    /// vectors are gone), and so is anything never successfully indexed.
    /// </summary>
    /// <remarks>
    /// Search scopes by this rather than by <c>Stage == Memorized</c>. Scoping by stage made a failed
    /// re-index hide the document from search even though the rollback had left its previous
    /// generation intact — the index still answered, the entry just was not asked.
    /// </remarks>
    public bool IsSearchable =>
        Stage == ProcessingStage.Memorized
        || (ChunkCount > 0 && Stage is ProcessingStage.Error or ProcessingStage.Extracted or ProcessingStage.Refined);

    /// <summary>
    /// Embedding dimension used when this entry was memorized.
    /// </summary>
    public int? EmbeddedDimension { get; private set; }

    /// <summary>
    /// Embedding identity used when this entry was memorized.
    /// Contains provider, model, dimension, and fingerprint information.
    /// Null for legacy entries that were memorized before identity tracking was introduced.
    /// </summary>
    public EmbeddingIdentity? EmbeddedIdentity { get; private set; }

    /// <summary>
    /// Structured diagnostics reported by the extractor for the last extraction, passed through
    /// opaquely (the vault does not interpret keys or values). With the FileFlux extractor these are
    /// <c>RawContent.Hints</c> with scalar values — notably
    /// <c>extraction_failure_reason</c> = <c>no_text_layer</c> (image-only/scanned document) or
    /// <c>blank_page</c>, which explain a legitimate 0-chunk outcome that would otherwise look like
    /// a silent success. Null when the extractor reported none; replaced on every re-extraction.
    /// </summary>
    public IReadOnlyDictionary<string, string>? ExtractionHints { get; private set; }

    /// <summary>
    /// Human-readable extraction warnings reported by the extractor for the last extraction
    /// (e.g. "image-only/scanned document ... requires OCR"). Distinct from <see cref="LastError"/>,
    /// which is reserved for the exception path. Null when none; replaced on every re-extraction.
    /// </summary>
    public IReadOnlyList<string>? ExtractionWarnings { get; private set; }

    /// <summary>
    /// What the document says about itself — the YAML front matter of a Markdown file — each key with its values. Every chunk of
    /// the document carries them (<c>VaultPipeline.DocumentPropertyMetadataPrefix</c>). Null when it says nothing; replaced on
    /// every re-extraction.
    /// </summary>
    public IReadOnlyDictionary<string, IReadOnlyList<string>>? DocumentProperties { get; private set; }

    /// <summary>
    /// Which extractor made this entry's extraction artifacts (<c>extracted.md</c>, the content spans, the image
    /// manifest), and FluxFeed's pipeline revision at the time. Null for an entry extracted before identities were
    /// recorded, or by an extractor that reports none. Replaced on every extraction; a refresh that does not
    /// re-extract keeps it. Compare with the vault's current extractor through
    /// <see cref="ExtractionIdentity.IsOutdatedBy"/> (or read <c>VaultStatus.OutdatedExtractionCount</c>).
    /// </summary>
    public ExtractionIdentity? ExtractedBy { get; private set; }

    /// <summary>
    /// Enrichment stages this entry is still waiting for — set when <c>FileVaultOptions.DeferEnrichment</c> indexed it
    /// without them, cleared by the upgrade (<c>IVault.UpgradeAsync</c>), memorize or refresh that ran them. The entry is
    /// searchable meanwhile, on its native chunks. <see cref="EnrichmentStages.None"/> for entries written before the field.
    /// </summary>
    public EnrichmentStages PendingEnrichment { get; private set; }

    /// <summary>Records which enrichment stages are still pending (see <see cref="PendingEnrichment"/>).</summary>
    internal void SetPendingEnrichment(EnrichmentStages stages) => PendingEnrichment = stages;

    /// <summary>
    /// Current synchronization status with source file and vector store.
    /// </summary>
    public SyncStatus SyncStatus { get; private set; }

    /// <summary>
    /// Timestamp of the last sync status check.
    /// </summary>
    public DateTimeOffset? LastSyncCheckAt { get; private set; }

    /// <summary>
    /// Current removal phase when SyncStatus is RemovalPartial.
    /// "Vector" = vector store chunks deleted, "Storage" = pending.
    /// null when not in removal.
    /// </summary>
    public string? RemovalPhase { get; private set; }

    private VaultEntry() { }

    /// <summary>
    /// Creates a new vault entry for a source file.
    /// </summary>
    public static VaultEntry Create(string sourcePath, string vaultBasePath)
    {
        ArgumentNullException.ThrowIfNull(sourcePath);
        ArgumentNullException.ThrowIfNull(vaultBasePath);

        var fullPath = Path.GetFullPath(sourcePath);
        var filepathHash = FilepathHasher.ComputeHash(fullPath);

        return new VaultEntry
        {
            Id = Guid.NewGuid(),
            SourcePath = fullPath,
            FilepathHash = filepathHash,
            VaultBasePath = vaultBasePath,
            Stage = ProcessingStage.Source,
            CreatedAt = DateTimeOffset.UtcNow
        };
    }

    /// <summary>
    /// Loads an existing vault entry from disk.
    /// </summary>
    /// <returns>The entry, or null when no record exists for it.</returns>
    /// <exception cref="VaultRecordUnreadableException">
    /// The record exists but cannot be read back. This is reported rather than folded into a null
    /// result: an entry that silently disappears from every listing gives a caller nothing to act
    /// on, while a reported fault can be repaired or discarded.
    /// </exception>
    public static VaultEntry? Load(string entryPath, string vaultBasePath)
    {
        var metaPath = Path.Combine(entryPath, "meta.json");
        if (!File.Exists(metaPath))
            return null;

        try
        {
            string json;
            // FileShare.Delete is required so a concurrent ListAsync enumeration read of meta.json
            // does not block the background remove job's Directory.Delete (Windows raises
            // ERROR_SHARING_VIOLATION otherwise). See VaultStorageService.DeleteEntryStorageAsync.
            using (var fs = new FileStream(metaPath, FileMode.Open, FileAccess.Read, FileShare.ReadWrite | FileShare.Delete))
            using (var reader = new StreamReader(fs))
            {
                json = reader.ReadToEnd();
            }
            var meta = JsonSerializer.Deserialize<EntryMetadata>(json, s_readJsonOptions);
            if (meta == null)
                throw new VaultRecordUnreadableException(metaPath);

            var entry = new VaultEntry
            {
                Id = meta.Id,
                SourcePath = meta.SourcePath,
                FilepathHash = meta.FilepathHash,
                SourceContentHash = !string.IsNullOrEmpty(meta.SourceContentHash)
                    ? ContentHash.FromHex(meta.SourceContentHash)
                    : null,
                VaultBasePath = vaultBasePath,
                Stage = meta.Stage,
                CreatedAt = meta.CreatedAt,
                LastProcessedAt = meta.LastProcessedAt,
                LastError = meta.LastError,
                // Entries written before this field existed fall back to the last error, which is
                // the first one for any entry that has only failed once.
                FirstError = meta.FirstError ?? meta.LastError,
                RetryCount = meta.RetryCount,
                ChunkCount = meta.ChunkCount,
                EmbeddedDimension = meta.EmbeddedDimension,
                EmbeddedIdentity = meta.EmbeddedIdentity,
                ExtractionHints = meta.ExtractionHints is { Count: > 0 } ? meta.ExtractionHints : null,
                ExtractionWarnings = meta.ExtractionWarnings is { Count: > 0 } ? meta.ExtractionWarnings : null,
                DocumentProperties = meta.DocumentProperties is { Count: > 0 } ? meta.DocumentProperties : null,
                ExtractedBy = meta.ExtractedBy,
                PendingEnrichment = meta.PendingEnrichment,
                SyncStatus = meta.SyncStatus,
                LastSyncCheckAt = meta.LastSyncCheckAt,
                RemovalPhase = meta.RemovalPhase
            };
            entry._persisted = VaultEntryState.Of(entry);
            entry._persistedHash = entry.FilepathHash;

            return entry;
        }
        catch (Exception ex) when (ex is FileNotFoundException or DirectoryNotFoundException)
        {
            // The record was removed between the existence check and the read. That is an absent
            // entry, not a damaged one.
            return null;
        }
        catch (Exception ex) when (ex is UnauthorizedAccessException or IOException && IsGoneAfterRace(metaPath, entryPath))
        {
            // Windows reports a file in the pending-delete window as ERROR_ACCESS_DENIED rather than
            // not-found, so a read racing the entry's removal surfaced here as "unreadable" — an
            // error log in ListAsync, an entry in ListUnreadableAsync, a "rebuilding" warning in
            // GetByHash. A record that is disappearing is absent, not damaged.
            return null;
        }
        catch (Exception ex) when (ex is not VaultRecordUnreadableException)
        {
            throw new VaultRecordUnreadableException(metaPath, ex);
        }
    }

    /// <summary>
    /// After an access/IO failure, decides whether the record was in fact being deleted: the metadata
    /// file (or the entry directory) is gone now, or goes away within a short bounded wait — the
    /// pending-delete window closes as soon as the deleting side releases its last handle.
    /// </summary>
    private static bool IsGoneAfterRace(string metaPath, string entryPath)
    {
        for (var attempt = 0; attempt < 3; attempt++)
        {
            if (!File.Exists(metaPath) || !Directory.Exists(entryPath))
                return true;
            Thread.Sleep(15);
        }

        return !File.Exists(metaPath) || !Directory.Exists(entryPath);
    }

    /// <summary>
    /// Loads a vault entry by filepath hash.
    /// </summary>
    public static VaultEntry? LoadByHash(string filepathHash, string vaultBasePath)
    {
        if (!FilepathHasher.IsValidHash(filepathHash))
            return null;

        var entryPath = Path.Combine(vaultBasePath, filepathHash);
        return Load(entryPath, vaultBasePath);
    }

    /// <summary>
    /// Marks the entry as extracted with the given content hash, recording any structured
    /// diagnostics the extractor reported.
    /// </summary>
    /// <param name="contentHash">Content hash of the source file at extraction time.</param>
    /// <param name="extractionHints">
    /// Extractor diagnostics, stored opaquely (see <see cref="ExtractionHints"/>).
    /// Passing null clears diagnostics from a previous extraction — they always describe the
    /// <em>latest</em> extraction, never a stale one.
    /// </param>
    /// <param name="extractionWarnings">Extractor warnings (see <see cref="ExtractionWarnings"/>).</param>
    /// <param name="extractedBy">Which extractor made this extraction (see <see cref="ExtractedBy"/>); null when unknown.</param>
    /// <param name="documentProperties">What the document says about itself (see <see cref="DocumentProperties"/>).</param>
    public void MarkExtracted(
        ContentHash contentHash,
        IReadOnlyDictionary<string, string>? extractionHints = null,
        IReadOnlyList<string>? extractionWarnings = null,
        ExtractionIdentity? extractedBy = null,
        IReadOnlyDictionary<string, IReadOnlyList<string>>? documentProperties = null)
    {
        ExtractedBy = extractedBy;
        Stage = ProcessingStage.Extracted;
        SourceContentHash = contentHash;
        LastProcessedAt = DateTimeOffset.UtcNow;
        LastError = null;
        FirstError = null;
        ExtractionHints = extractionHints is { Count: > 0 } ? extractionHints : null;
        ExtractionWarnings = extractionWarnings is { Count: > 0 } ? extractionWarnings : null;
        DocumentProperties = documentProperties is { Count: > 0 } ? documentProperties : null;
    }

    /// <summary>
    /// Marks the entry as refined (LLM processing complete).
    /// </summary>
    public void MarkRefined()
    {
        Stage = ProcessingStage.Refined;
        LastProcessedAt = DateTimeOffset.UtcNow;
        LastError = null;
        FirstError = null;
    }

    /// <summary>
    /// Marks the entry as memorized (indexed to DB).
    /// </summary>
    public void MarkMemorized(int chunkCount, int? embeddedDimension = null)
    {
        Stage = ProcessingStage.Memorized;
        ChunkCount = chunkCount;
        EmbeddedDimension = embeddedDimension;
        LastProcessedAt = DateTimeOffset.UtcNow;
        LastError = null;
        FirstError = null;
        RetryCount = 0;
    }

    /// <summary>
    /// Marks the entry as memorized with full embedding identity tracking.
    /// </summary>
    public void MarkMemorized(int chunkCount, EmbeddingIdentity identity)
    {
        Stage = ProcessingStage.Memorized;
        ChunkCount = chunkCount;
        EmbeddedDimension = identity.Dimension;
        EmbeddedIdentity = identity;
        LastProcessedAt = DateTimeOffset.UtcNow;
        LastError = null;
        FirstError = null;
        RetryCount = 0;
    }

    /// <summary>
    /// Marks the entry as stale (vectors missing or invalid).
    /// Called by integrity check when VaultEntry exists but vectors are unavailable.
    /// </summary>
    public void MarkStale()
    {
        Stage = ProcessingStage.Stale;
        LastProcessedAt = DateTimeOffset.UtcNow;
    }

    /// <summary>
    /// Marks the entry with an error and increments retry count.
    /// </summary>
    public void MarkError(string errorMessage)
    {
        Stage = ProcessingStage.Error;
        LastError = errorMessage;
        // Keep the reason this episode started: a later failure often reports a downstream
        // consequence, and overwriting would leave no record of the original cause.
        FirstError ??= errorMessage;
        RetryCount++;
        LastProcessedAt = DateTimeOffset.UtcNow;
    }

    /// <summary>
    /// Increments the retry count without changing other state.
    /// </summary>
    public void IncrementRetryCount()
    {
        RetryCount++;
    }

    /// <summary>
    /// Resets the retry count to zero (typically after successful processing).
    /// </summary>
    public void ResetRetryCount()
    {
        RetryCount = 0;
    }

    /// <summary>
    /// Resets to Source stage for reprocessing.
    /// </summary>
    public void ResetToSource()
    {
        Stage = ProcessingStage.Source;
        ChunkCount = 0;
        LastError = null;
        FirstError = null;
        RetryCount = 0;
        SyncStatus = SyncStatus.InSync;
        RemovalPhase = null;
        // Diagnostics describe a completed extraction; nothing has been extracted at Source stage.
        ExtractionHints = null;
        ExtractionWarnings = null;
        DocumentProperties = null;
        ExtractedBy = null;
    }

    /// <summary>
    /// Updates the source content hash for change detection.
    /// </summary>
    public void UpdateSourceContentHash(ContentHash contentHash)
    {
        SourceContentHash = contentHash;
    }

    /// <summary>
    /// Updates the sync status and records the check time.
    /// </summary>
    public void UpdateSyncStatus(SyncStatus status)
    {
        SyncStatus = status;
        LastSyncCheckAt = DateTimeOffset.UtcNow;

        // Clear removal phase if not in removal state
        if (status != SyncStatus.RemovalPending && status != SyncStatus.RemovalPartial)
        {
            RemovalPhase = null;
        }
    }

    /// <summary>
    /// Marks the entry as having a deleted source file.
    /// </summary>
    public void MarkSourceDeleted()
    {
        SyncStatus = SyncStatus.SourceDeleted;
        LastSyncCheckAt = DateTimeOffset.UtcNow;
    }

    /// <summary>
    /// Marks the entry as pending removal (queued for processing).
    /// </summary>
    public void MarkRemovalPending()
    {
        SyncStatus = SyncStatus.RemovalPending;
        RemovalPhase = null;
        LastSyncCheckAt = DateTimeOffset.UtcNow;
    }

    /// <summary>
    /// Marks the entry as partially removed (specified phase completed).
    /// </summary>
    /// <param name="phase">The phase that was completed ("Vector" or "Storage").</param>
    public void MarkRemovalPartial(string phase)
    {
        SyncStatus = SyncStatus.RemovalPartial;
        RemovalPhase = phase;
        LastSyncCheckAt = DateTimeOffset.UtcNow;
    }

    /// <summary>
    /// Marks the entry as in sync after successful memorize/refresh.
    /// </summary>
    public void MarkInSync()
    {
        SyncStatus = SyncStatus.InSync;
        RemovalPhase = null;
        LastSyncCheckAt = DateTimeOffset.UtcNow;
        LastError = null;
        RetryCount = 0;
    }

    /// <summary>
    /// Marks the entry with an error sync status.
    /// </summary>
    public void MarkSyncError(string errorMessage)
    {
        SyncStatus = SyncStatus.Error;
        LastError = errorMessage;
        FirstError ??= errorMessage;
        LastSyncCheckAt = DateTimeOffset.UtcNow;
    }

    /// <summary>
    /// Points the entry at a new source path: <see cref="SourcePath"/> and the <see cref="FilepathHash"/> derived from it,
    /// and with them <see cref="EntryPath"/>. Everything else — id, stage, content hash, chunk count, history — stays.
    /// </summary>
    /// <remarks>
    /// This only changes the record in memory. The caller moves the entry directory to the new
    /// <see cref="EntryPath"/> and saves the record there; <c>IVault.MoveAsync</c> does all of it.
    /// </remarks>
    /// <param name="newSourcePath">The file's new path.</param>
    public void Relocate(string newSourcePath)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(newSourcePath);

        var fullPath = Path.GetFullPath(newSourcePath);
        SourcePath = fullPath;
        FilepathHash = FilepathHasher.ComputeHash(fullPath);
    }

    /// <summary>
    /// Saves entry metadata to disk.
    /// </summary>
    public void SaveMetadata()
    {
        Directory.CreateDirectory(EntryPath);

        var meta = new EntryMetadata
        {
            Id = Id,
            SourcePath = SourcePath,
            FilepathHash = FilepathHash,
            SourceContentHash = SourceContentHash?.Value,
            Stage = Stage,
            CreatedAt = CreatedAt,
            LastProcessedAt = LastProcessedAt,
            LastError = LastError,
            FirstError = FirstError,
            RetryCount = RetryCount,
            ChunkCount = ChunkCount,
            EmbeddedDimension = EmbeddedDimension,
            EmbeddedIdentity = EmbeddedIdentity,
            ExtractionHints = ExtractionHints?.ToDictionary(kvp => kvp.Key, kvp => kvp.Value),
            ExtractionWarnings = ExtractionWarnings?.ToList(),
            DocumentProperties = DocumentProperties?.ToDictionary(kvp => kvp.Key, kvp => kvp.Value),
            ExtractedBy = ExtractedBy,
            PendingEnrichment = PendingEnrichment,
            SyncStatus = SyncStatus,
            LastSyncCheckAt = LastSyncCheckAt,
            RemovalPhase = RemovalPhase
        };

        var json = JsonSerializer.Serialize(meta, s_writeJsonOptions);

        // The record is rewritten on a schedule as well as on demand, so writers overlap; see AtomicFile
        // for why an in-place rewrite would leave an unreadable record behind.
        AtomicFile.WriteAllText(MetaPath, json, EntryPath);

        // Every persisted state transition passes through here, whichever component made it — so this is where the vault's
        // EntryStateChanged signal starts. A rewrite that changes nothing a status display follows raises nothing.
        var current = VaultEntryState.Of(this);
        var moved = _persistedHash is not null && !string.Equals(_persistedHash, FilepathHash, StringComparison.Ordinal);
        if (_persisted == current && !moved)
            return;

        var change = new VaultEntryStateChange(FilepathHash, SourcePath, _persisted, current, moved ? _persistedHash : null);
        _persisted = current;
        _persistedHash = FilepathHash;
        VaultEntryChangeHub.Publish(VaultBasePath, change);
    }

    /// <summary>
    /// Reports that this entry's directory was deleted: the last persisted change, with no current state.
    /// </summary>
    internal void PublishRemoved()
    {
        var change = new VaultEntryStateChange(FilepathHash, SourcePath, _persisted ?? VaultEntryState.Of(this), null);
        _persisted = null;
        VaultEntryChangeHub.Publish(VaultBasePath, change);
    }

    // === Path Properties ===

    /// <summary>
    /// Path to the entry directory (.vault/{filepath-hash}/).
    /// </summary>
    public string EntryPath => Path.Combine(VaultBasePath, FilepathHash);

    /// <summary>
    /// Path to meta.json.
    /// </summary>
    public string MetaPath => Path.Combine(EntryPath, "meta.json");

    /// <summary>
    /// Path to images directory.
    /// </summary>
    public string ImagesPath => Path.Combine(EntryPath, "images");

    /// <summary>
    /// Path to images manifest.
    /// </summary>
    public string ImagesManifestPath => Path.Combine(ImagesPath, "manifest.json");

    /// <summary>
    /// Path to the vault subdirectory (git-tracked).
    /// </summary>
    public string VaultPath => Path.Combine(EntryPath, "vault");

    /// <summary>
    /// Path to extracted.md (raw extracted content, not git-tracked).
    /// </summary>
    public string ExtractedMdPath => Path.Combine(EntryPath, "extracted.md");

    /// <summary>
    /// Path to extracted.spans.json (where stretches of extracted.md came from in the source, not git-tracked).
    /// </summary>
    public string ExtractedSpansPath => Path.Combine(EntryPath, "extracted.spans.json");

    /// <summary>
    /// Path to extracted.tables.json (the document's tables as structured rows, not git-tracked).
    /// </summary>
    public string ExtractedTablesPath => Path.Combine(EntryPath, "extracted.tables.json");

    /// <summary>
    /// Path to refined.md (LLM-refined content with image descriptions).
    /// </summary>
    public string RefinedMdPath => Path.Combine(VaultPath, "refined.md");

    /// <summary>
    /// Path to append-text.md (user-added text).
    /// </summary>
    public string AppendTextPath => Path.Combine(VaultPath, "append-text.md");

    /// <summary>
    /// Path to qa.md (user Q and A).
    /// </summary>
    public string QaPath => Path.Combine(VaultPath, "qa.md");

    /// <summary>
    /// Checks if the source file still exists.
    /// </summary>
    public bool SourceExists => File.Exists(SourcePath);

    /// <summary>
    /// Checks if the vault directory exists.
    /// </summary>
    public bool VaultExists => Directory.Exists(VaultPath);

    /// <summary>
    /// Checks if extracted.md exists.
    /// </summary>
    public bool ExtractedExists => File.Exists(ExtractedMdPath);

    /// <summary>
    /// Checks if refined.md exists.
    /// </summary>
    public bool RefinedExists => File.Exists(RefinedMdPath);

    /// <summary>
    /// Metadata for JSON serialization.
    /// </summary>
    private sealed class EntryMetadata
    {
        public Guid Id { get; set; }
        public string SourcePath { get; set; } = string.Empty;
        public string FilepathHash { get; set; } = string.Empty;
        public string? SourceContentHash { get; set; }
        public ProcessingStage Stage { get; set; }
        public DateTimeOffset CreatedAt { get; set; }
        public DateTimeOffset? LastProcessedAt { get; set; }
        public string? LastError { get; set; }
        public string? FirstError { get; set; }
        public int RetryCount { get; set; }
        public int ChunkCount { get; set; }
        public int? EmbeddedDimension { get; set; }
        public EmbeddingIdentity? EmbeddedIdentity { get; set; }

        // Extraction diagnostics (opaque pass-through from the extractor).
        public Dictionary<string, string>? ExtractionHints { get; set; }
        public List<string>? ExtractionWarnings { get; set; }
        public Dictionary<string, IReadOnlyList<string>>? DocumentProperties { get; set; }
        public ExtractionIdentity? ExtractedBy { get; set; }
        public EnrichmentStages PendingEnrichment { get; set; }

        // SyncStatus fields
        public SyncStatus SyncStatus { get; set; }
        public DateTimeOffset? LastSyncCheckAt { get; set; }
        public string? RemovalPhase { get; set; }
    }
}
