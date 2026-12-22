using FluxIndex.Core.Domain.ValueObjects;
using FluxIndex.Core.Application.Interfaces;
using FluxFeed.Domain.Entities;
using FluxFeed.Domain.ValueObjects;

namespace FluxFeed.Interfaces;

/// <summary>
/// Pipeline service for processing vault entries.
/// Stages: Source → Extracted → Refined → Memorized
/// </summary>
public interface IVaultPipeline
{
    /// <summary>
    /// Whether a keyword search service is wired into this pipeline. When true, every chunk this
    /// pipeline writes to the vector store is also written to the keyword index, keeping the two
    /// backends in sync for hybrid retrieval.
    /// </summary>
    bool SupportsKeywordIndex { get; }

    /// <summary>
    /// What an extraction made now would be recorded as (<see cref="VaultEntry.ExtractedBy"/>): the registered
    /// extractor's identity — or the built-in plain-text read's — with FluxFeed's pipeline revision. Null when the
    /// registered extractor reports no identity.
    /// </summary>
    ExtractionIdentity? CurrentExtractionIdentity { get; }

    /// <summary>
    /// What a memorize now would record as <see cref="VaultEntry.EmbeddedIdentity"/>: the embedding service's identity.
    /// Null without an embedding service (keyword-only), or while the service cannot report one yet (a model chosen at run
    /// time and not set).
    /// </summary>
    EmbeddingIdentity? CurrentEmbeddingIdentity => null;

    /// <summary>
    /// Which keyword index the <see cref="VaultSearchStrategy.Hybrid"/> strategy fuses with the vector leg. When a
    /// keyword search service is wired in, hybrid fuses over that same index, so a registered text analyzer and
    /// keyword fields apply to keyword and hybrid alike. Only without one does it use the vector store's own
    /// native hybrid.
    /// </summary>
    HybridKeywordLeg HybridKeywordLeg { get; }

    /// <summary>
    /// Whether a GraphRAG service is wired into this pipeline. When false, a memorize call with
    /// <see cref="MemorizeOptions.EnableGraphRAG"/> == true will throw.
    /// </summary>
    bool SupportsGraphRAG { get; }

    /// <summary>
    /// Rows each index leg currently holds for <paramref name="entries"/>, and how many of those
    /// entries the legs disagree on. Counted per entry through each leg's own id enumeration, so the
    /// numbers are scoped to this vault even when the store is shared with others, and a mismatch
    /// is visible per document rather than hidden in totals that happen to coincide.
    /// </summary>
    /// <remarks>
    /// The entry store counts chunks; it says nothing about rows. Two legs written under different
    /// ids drifted for months with every count in <see cref="VaultStatus"/> looking right — this is
    /// the surface that shows it. One enumeration per registered leg per entry.
    /// </remarks>
    Task<IndexRowCounts> GetIndexRowCountsAsync(IReadOnlyList<VaultEntry> entries, CancellationToken ct = default);

    /// <summary>
    /// Rebuilds the keyword-index rows of every entry whose two legs hold different id sets, from the rows
    /// the vector store holds for it. Entries whose legs agree are left alone. Nothing is re-embedded.
    /// </summary>
    /// <remarks>
    /// <para>
    /// A re-index heals an entry's keyword leg, but an entry that is never re-indexed keeps whatever drift
    /// it has — keyword rows written before the stores honoured caller ids, for one. Re-memorizing to
    /// clear it pays for every embedding again, although the vector store already holds exactly the rows
    /// the keyword leg should: this copies them across.
    /// </para>
    /// <para>
    /// Per drifted entry the vector rows are written to the keyword index first and the keyword rows the
    /// vector store does not hold are removed after, so the entry never has an empty keyword leg. Do not run
    /// it while the same entries are being re-indexed — pause the queue first.
    /// </para>
    /// </remarks>
    /// <exception cref="InvalidOperationException">No keyword index or no vector store is registered.</exception>
    /// <exception cref="Domain.Exceptions.KeywordIndexRepairException">
    /// One or more entries failed. The repair does not stop at a failure: every other entry was rewritten, and the
    /// exception carries the counts and the failed entries (each keeps its previous keyword rows).
    /// </exception>
    Task<KeywordIndexRepairResult> RepairKeywordIndexAsync(IReadOnlyList<VaultEntry> entries, CancellationToken ct = default);

    /// <summary>
    /// Rebuilds the keyword-index rows of the given entries from the rows the vector store holds, for
    /// the entries <paramref name="scope"/> selects. Nothing is re-embedded.
    /// </summary>
    /// <remarks>
    /// <see cref="KeywordIndexRepairScope.Mismatched"/> is the overload above. <see cref="KeywordIndexRepairScope.All"/>
    /// rewrites entries whose legs agree as well - the case a change of text analyzer or keyword field set
    /// leaves behind: every keyword row is present under the right id, and every one was written with the
    /// previous analyzer or field set. Re-memorizing to refresh them re-extracts and re-embeds a corpus that
    /// only needs its keyword rows rewritten; this copies the vector rows across again, metadata included, so
    /// the fields the current configuration reads are populated. The per-entry order is the same as a
    /// repair - new rows first, stale rows after - so the entry keeps answering keyword searches throughout.
    /// Pause the queue first.
    /// </remarks>
    /// <exception cref="InvalidOperationException">No keyword index or no vector store is registered.</exception>
    /// <exception cref="Domain.Exceptions.KeywordIndexRepairException">
    /// One or more entries failed. The repair does not stop at a failure: every other entry was rewritten, and the
    /// exception carries the counts and the failed entries (each keeps its previous keyword rows).
    /// </exception>
    Task<KeywordIndexRepairResult> RepairKeywordIndexAsync(IReadOnlyList<VaultEntry> entries, KeywordIndexRepairScope scope, CancellationToken ct = default);

    /// <summary>
    /// Full memorize pipeline: extract → refine → chunk → embed → commit.
    /// Used for new files or when source content has changed.
    /// </summary>
    Task<MemorizeResult> MemorizeAsync(VaultEntry entry, MemorizeOptions? options = null, CancellationToken ct = default);

    /// <summary>
    /// Refresh pipeline: chunk → embed → commit (skips extraction and refinement).
    /// Used when only vault/ files have been edited (append-text.md, qa.md).
    /// </summary>
    Task<MemorizeResult> RefreshAsync(VaultEntry entry, MemorizeOptions? options = null, CancellationToken ct = default);

    /// <summary>
    /// Upgrade pipeline: describe the entry's pending images, generate contexts for its text chunks, and re-index only the
    /// chunks whose text changed (no re-extraction). Clears <see cref="VaultEntry.PendingEnrichment"/> for the stages it
    /// completed. The counterpart of <see cref="Options.FileVaultOptions.DeferEnrichment"/>. Throws when the upgrade fails
    /// (the entry is marked with the error first); the previous rows stay searchable.
    /// </summary>
    Task<UpgradeSummary> UpgradeAsync(VaultEntry entry, MemorizeOptions? options = null, CancellationToken ct = default);

    /// <summary>
    /// Extract content from source file to extracted.md (not git-tracked).
    /// </summary>
    Task ExtractAsync(VaultEntry entry, CancellationToken ct = default);

    /// <summary>
    /// Refine extracted content to vault/refined.md (git-tracked).
    /// Applies LLM processing, image descriptions, etc.
    /// </summary>
    Task RefineAsync(VaultEntry entry, CancellationToken ct = default);

    /// <summary>
    /// Removes chunks from vector store for the given entry.
    /// </summary>
    Task RemoveAsync(VaultEntry entry, CancellationToken ct = default);

    /// <summary>
    /// Re-keys an entry's index rows after its source path changed: every leg (vector store, keyword index, GraphRAG
    /// graph) moves the rows of the previous document id to the entry's current one, under the chunk ids a memorize
    /// at the new path would write, with the provenance metadata (<c>document_id</c>, <c>source_path</c>,
    /// <c>filepath_hash</c>, <c>file_name</c>) rewritten. Content and vectors are kept — nothing is embedded.
    /// </summary>
    /// <remarks>
    /// <para>
    /// The chunk-id map is derived from the stored chunks and checked against their stored ids before any leg is
    /// written. A chunk whose id cannot be reproduced — its text was rewritten by the RAG security pipeline, it was
    /// indexed before chunk ids derived from content, or it exists on the keyword leg only — makes the whole call throw
    /// with nothing changed; <see cref="RepairKeywordIndexAsync(IReadOnlyList{VaultEntry}, CancellationToken)"/> heals
    /// keyword-only rows, and removing and memorizing the entry again handles the rest.
    /// </para>
    /// <para>
    /// If a leg fails after an earlier one was written, the earlier legs are moved back before the failure is
    /// rethrown.
    /// </para>
    /// </remarks>
    /// <param name="entry">The entry, already pointing at its new source path (<see cref="VaultEntry.Relocate"/>).</param>
    /// <param name="previousSourcePath">The source path the rows were indexed under.</param>
    /// <param name="ct">Cancellation token.</param>
    /// <exception cref="InvalidOperationException">A stored chunk's id cannot be reproduced, or a leg rejected the move.</exception>
    Task<VaultMoveIndexResult> ReassignAsync(VaultEntry entry, string previousSourcePath, CancellationToken ct = default);

    /// <summary>
    /// Bulk-deletes everything tagged with the given vault id — vectors and, when a keyword index is
    /// wired, its rows too — in one filtered delete per backend. Used by tenant/vault purge.
    /// </summary>
    /// <returns>
    /// The number of chunks removed. Both backends hold the same chunks, so this is the vector-store
    /// count rather than a sum of the two.
    /// </returns>
    Task<int> PurgeVectorsAsync(string vaultId, CancellationToken ct = default);

    /// <summary>
    /// Searches indexed content using the requested strategy.
    /// </summary>
    /// <param name="query">Search query text.</param>
    /// <param name="documentIds">Optional filter by document IDs (filepath hashes).</param>
    /// <param name="topK">Maximum results to return.</param>
    /// <param name="minScore">Minimum score threshold.</param>
    /// <param name="strategy">Requested search strategy. A <see cref="VaultSearchStrategy.Hybrid"/>
    /// request degrades to vector when no keyword leg is available (see <see cref="HybridKeywordLeg"/>), and a
    /// <see cref="VaultSearchStrategy.Keyword"/> request degrades to vector when no
    /// <c>IKeywordSearchService</c> is available; the response reports the strategy actually
    /// executed.</param>
    /// <param name="fusion">How a hybrid search fuses its legs (<see cref="VaultSearchOptions.Fusion"/>); null leaves it
    /// to FluxIndex. Ignored by the other strategies.</param>
    /// <param name="legFailure">What a hybrid search does when one of its legs fails
    /// (<see cref="VaultSearchOptions.LegFailure"/>). Ignored by the other strategies.</param>
    /// <param name="ct">Cancellation token.</param>
    /// <returns>Search results, the strategy that was actually executed and, for a hybrid search, what each leg
    /// did.</returns>
    Task<VaultPipelineSearchResponse> SearchAsync(
        string query,
        IEnumerable<string>? documentIds = null,
        int topK = 10,
        float minScore = 0.0f,
        VaultSearchStrategy strategy = VaultSearchStrategy.Vector,
        VaultSearchFusion? fusion = null,
        FluxIndex.Core.Domain.Models.LegFailureMode legFailure = FluxIndex.Core.Domain.Models.LegFailureMode.Degrade,
        CancellationToken ct = default);

    /// <summary>
    /// The documents closest to <paramref name="documentId"/>: the centroid of its stored chunk vectors searched against
    /// the other documents' chunks, one result per document (its best chunk), closest first, the document itself
    /// excluded.
    /// </summary>
    /// <param name="documentId">The document to compare against (an entry's filepath hash).</param>
    /// <param name="documentIds">Candidate documents; null = every document.</param>
    /// <param name="topK">Maximum documents returned.</param>
    /// <param name="minScore">Minimum score of a document's best chunk.</param>
    /// <param name="ct">Cancellation token.</param>
    /// <exception cref="InvalidOperationException">No vector store is wired in, or the document has no stored vectors.</exception>
    Task<IReadOnlyList<PipelineSearchResult>> FindSimilarDocumentsAsync(
        string documentId,
        IEnumerable<string>? documentIds = null,
        int topK = 10,
        float minScore = 0.0f,
        CancellationToken ct = default);
}

/// <summary>
/// Result of a pipeline search: the matched chunks plus the strategy that was actually executed
/// (which may differ from the requested strategy when hybrid degrades to vector).
/// </summary>
/// <param name="Results">Matched chunks ordered by score.</param>
/// <param name="ExecutedStrategy">The strategy the pipeline actually ran.</param>
public sealed record VaultPipelineSearchResponse(
    IReadOnlyList<PipelineSearchResult> Results,
    VaultSearchStrategy ExecutedStrategy)
{
    /// <summary>
    /// What each leg of a hybrid search did; empty for the other strategies and for a store-native hybrid search that
    /// succeeded, which does not report its legs.
    /// </summary>
    public IReadOnlyList<FluxIndex.Core.Domain.Models.HybridLegReport> Legs { get; init; } = [];

    /// <summary>Whether a leg of the hybrid search failed and the results come from the others.</summary>
    public bool IsDegraded => Legs.Any(leg => leg.Status == FluxIndex.Core.Domain.Models.HybridLegStatus.Failed);
}

/// <summary>
/// Options for memorize/refresh operations.
/// </summary>
public sealed class MemorizeOptions
{
    /// <summary>
    /// Maximum chunk size in tokens.
    /// </summary>
    public int MaxChunkSize { get; set; } = 1024;

    /// <summary>
    /// Overlap size between chunks in tokens.
    /// </summary>
    public int OverlapSize { get; set; } = 128;

    /// <summary>
    /// Chunking strategy (e.g., "Auto", "Semantic", "Paragraph").
    /// </summary>
    public string Strategy { get; set; } = "Auto";

    /// <summary>
    /// Language code for language-aware chunking.
    /// </summary>
    public string? Language { get; set; }

    /// <summary>
    /// Commit message for git.
    /// </summary>
    public string? CommitMessage { get; set; }

    /// <summary>
    /// Skip git commit after operation.
    /// </summary>
    public bool SkipCommit { get; set; }

    /// <summary>
    /// Preserve existing qa.md content during re-memorize.
    /// When true, existing QA content is backed up and restored after extraction/refinement.
    /// </summary>
    public bool PreserveQaContent { get; set; } = true;

    /// <summary>
    /// Preserve existing append-text.md content during re-memorize.
    /// When true, existing user-added text is backed up and restored after extraction/refinement.
    /// </summary>
    public bool PreserveAppendText { get; set; } = true;

    /// <summary>
    /// When >= 0, the pipeline does not embed again the chunks at index 0..StartFromChunkIndex that the
    /// vector store holds (committed by a previous run that was interrupted); one it does not hold is written.
    /// The run still leaves the keyword index, the graph and the superseded rows as an uninterrupted run would.
    /// Combined with CheckpointCallback, this enables resumable indexing after host restarts.
    /// Default: -1 (process all chunks, no skip).
    /// </summary>
    public int StartFromChunkIndex { get; set; } = -1;

    /// <summary>
    /// Optional callback invoked after each chunk is fully embedded AND stored.
    /// Receives the 0-based chunk index. When set, the pipeline switches to per-chunk
    /// processing (1 embedding call + 1 store transaction per chunk) instead of batch,
    /// trading ~5-10% normal-path throughput for crash-resilient checkpointing.
    /// Default: null (use batch path, no checkpoint).
    /// </summary>
    public Func<int, CancellationToken, Task>? CheckpointCallback { get; set; }

    /// <summary>
    /// GraphRAG indexing toggle for this memorize/refresh call. Mirrors
    /// <c>IndexingOptions.EnableGraphRAG</c> on the SDK direct-index path so that the FileVault
    /// memorize entry point has indexing semantics equivalent to <c>Indexer.IndexAsync</c>.
    /// <list type="bullet">
    /// <item><description><c>null</c> (default): auto-enable when an <see cref="IGraphRAGService"/> is registered.</description></item>
    /// <item><description><c>true</c>: force enable (throws if no <see cref="IGraphRAGService"/> is wired).</description></item>
    /// <item><description><c>false</c>: force disable even when the service is registered.</description></item>
    /// </list>
    /// </summary>
    public bool? EnableGraphRAG { get; set; }

    /// <summary>
    /// GraphRAG build options applied when GraphRAG is enabled for this call.
    /// Ignored when GraphRAG is disabled. Passed through to
    /// <see cref="IGraphRAGService.BuildIndexAsync"/>.
    /// </summary>
    public GraphRAGBuildOptions? GraphRAGOptions { get; set; }
}

/// <summary>
/// What <see cref="IVaultPipeline.ReassignAsync"/> moved on each index leg. A leg that is not registered reports 0.
/// </summary>
/// <param name="VectorChunksMoved">Chunks the vector store moved to the new document id.</param>
/// <param name="KeywordChunksMoved">Chunks the keyword index moved to the new document id.</param>
/// <param name="Graph">What the GraphRAG graph rewrote, or <c>null</c> when no GraphRAG service is registered.</param>
public readonly record struct VaultMoveIndexResult(int VectorChunksMoved, int KeywordChunksMoved, GraphReassignResult? Graph);

/// <summary>
/// Row counts per index leg for a set of entries — see <see cref="IVaultPipeline.GetIndexRowCountsAsync"/>.
/// A leg that is not registered reports <c>null</c>, not zero: zero would read as an empty index.
/// </summary>
/// <param name="VectorRows">Rows the vector store holds for the entries, or <c>null</c> without a vector store.</param>
/// <param name="KeywordRows">Rows the keyword index holds for the entries, or <c>null</c> without a keyword index.</param>
/// <param name="MismatchedEntries">Entries whose two legs hold different id sets. Zero when fewer than two legs are registered.</param>
public readonly record struct IndexRowCounts(int? VectorRows, int? KeywordRows, int MismatchedEntries);

/// <summary>
/// Which entries <see cref="IVaultPipeline.RepairKeywordIndexAsync(IReadOnlyList{VaultEntry}, KeywordIndexRepairScope, CancellationToken)"/>
/// rewrites.
/// </summary>
public enum KeywordIndexRepairScope
{
    /// <summary>
    /// Only entries whose keyword leg holds a different id set than their vector leg. Entries whose legs
    /// agree are left alone.
    /// </summary>
    Mismatched = 0,

    /// <summary>
    /// Every entry, whether or not its legs agree. For rewriting a keyword leg whose rows are all present
    /// but were written with a previous text analyzer or keyword field set.
    /// </summary>
    All = 1
}

/// <summary>
/// Outcome of <see cref="IVaultPipeline.RepairKeywordIndexAsync(IReadOnlyList{VaultEntry}, CancellationToken)"/>.
/// </summary>
/// <param name="EntriesChecked">Entries whose two legs were compared.</param>
/// <param name="EntriesRepaired">Entries whose keyword leg was rebuilt - those whose legs disagreed, or every entry under <see cref="KeywordIndexRepairScope.All"/>.</param>
/// <param name="KeywordRowsWritten">Keyword rows written from the vector leg across the repaired entries.</param>
/// <param name="KeywordRowsRemoved">Keyword rows removed because the vector leg does not hold them.</param>
public readonly record struct KeywordIndexRepairResult(
    int EntriesChecked,
    int EntriesRepaired,
    int KeywordRowsWritten,
    int KeywordRowsRemoved);

/// <summary>
/// Result of a memorize/refresh operation.
/// </summary>
public sealed class MemorizeResult
{
    /// <summary>
    /// Number of chunks created and indexed.
    /// </summary>
    public int ChunkCount { get; init; }

    /// <summary>
    /// Total content length in characters.
    /// </summary>
    public int ContentLength { get; init; }

    /// <summary>
    /// Processing duration.
    /// </summary>
    public TimeSpan Duration { get; init; }

    /// <summary>
    /// Git commit hash (if committed).
    /// </summary>
    public string? CommitHash { get; init; }

    /// <summary>
    /// Whether the operation was successful.
    /// </summary>
    public bool Success { get; init; }

    /// <summary>
    /// Error message if failed.
    /// </summary>
    public string? ErrorMessage { get; init; }

    /// <summary>
    /// Name of the exception type that caused the failure, e.g. <c>TimeoutException</c>. Null when
    /// the operation succeeded.
    /// </summary>
    /// <remarks>
    /// Present on the result itself, not only inside <see cref="Failure"/>, because a failure that
    /// happens before any indexing stage is identified has no <see cref="IndexingFailure"/> and would
    /// otherwise arrive unclassifiable.
    /// </remarks>
    public string? FailureExceptionType { get; init; }

    /// <summary>
    /// Whether this failure is worth attempting again. <see cref="MemorizeFailureKind.Unknown"/>
    /// for a success, and for a failure whose cause is not recognised.
    /// </summary>
    /// <remarks>
    /// Derived rather than stored so it cannot disagree with the exception type it is derived from.
    /// See <see cref="MemorizeFailureClassifier"/> for why the library owns this judgment.
    /// </remarks>
    public MemorizeFailureKind FailureKind =>
        MemorizeFailureClassifier.Classify(FailureExceptionType ?? Failure?.ExceptionType);

    public static MemorizeResult Succeeded(int chunkCount, int contentLength, TimeSpan duration, string? commitHash = null) => new()
    {
        Success = true,
        ChunkCount = chunkCount,
        ContentLength = contentLength,
        Duration = duration,
        CommitHash = commitHash
    };

    /// <summary>
    /// Structured detail about a failed memorize. Null when the operation succeeded, and null on a
    /// failure that happened before any indexing stage was identified.
    /// </summary>
    /// <remarks>
    /// <c>ErrorMessage</c> alone made a caller parse prose to answer operational questions —
    /// "was the document extracted at all, or did it fail while embedding?", "how much was it
    /// trying to index?" — and prose changes between releases without notice. These fields do not.
    /// </remarks>
    public IndexingFailure? Failure { get; init; }

    public static MemorizeResult Failed(string errorMessage, TimeSpan duration) => new()
    {
        Success = false,
        ErrorMessage = errorMessage,
        Duration = duration
    };

    /// <summary>
    /// A failure that carries the exception type behind it, so the caller can tell a deterministic
    /// failure from a transient one without parsing the message.
    /// </summary>
    public static MemorizeResult Failed(string errorMessage, TimeSpan duration, string? exceptionType) => new()
    {
        Success = false,
        ErrorMessage = errorMessage,
        Duration = duration,
        FailureExceptionType = exceptionType
    };

    /// <summary>
    /// A failure with the stage and scale attached, so the caller does not have to read the message.
    /// </summary>
    public static MemorizeResult Failed(string errorMessage, TimeSpan duration, IndexingFailure failure) => new()
    {
        Success = false,
        ErrorMessage = errorMessage,
        Duration = duration,
        Failure = failure,
        FailureExceptionType = failure?.ExceptionType
    };

    /// <summary>
    /// The exception behind a failure, as the object that was thrown (a store's typed exception stays that type).
    /// Null when the failure has no exception (a plain message) and for a failure read back from the job queue, which
    /// persists text only. <see cref="IVault"/> keeps it as the <see cref="Exception.InnerException"/> of the
    /// exception it throws for an inline memorize or refresh.
    /// </summary>
    public Exception? FailureException { get; init; }

    /// <summary>
    /// A failure that carries the exception behind it, so a caller that handles a typed cause can reach it.
    /// </summary>
    public static MemorizeResult Failed(string errorMessage, TimeSpan duration, string? exceptionType, Exception exception) => new()
    {
        Success = false,
        ErrorMessage = errorMessage,
        Duration = duration,
        FailureExceptionType = exceptionType,
        FailureException = exception
    };

    /// <summary>
    /// A failure with the stage and scale attached and the exception behind it.
    /// </summary>
    public static MemorizeResult Failed(string errorMessage, TimeSpan duration, IndexingFailure failure, Exception exception) => new()
    {
        Success = false,
        ErrorMessage = errorMessage,
        Duration = duration,
        Failure = failure,
        FailureExceptionType = failure?.ExceptionType,
        FailureException = exception
    };
}

/// <summary>
/// Where a memorize failed and how much it was handling, as fields rather than as prose.
/// </summary>
/// <remarks>
/// <para>
/// This deliberately does NOT name a single failing chunk. Embedding is requested for the whole
/// batch in one call, so the provider's rejection is not attributable to one chunk without
/// re-requesting them individually — which would turn a systemic failure (a bad key, a dimension
/// mismatch) into one extra request per chunk, every time. The batch is the unit that actually
/// failed, so it is the unit reported.
/// </para>
/// <para>
/// If per-chunk attribution is ever needed, the honest way to get it is a partial-result contract
/// on the embedding service, not a retry loop here.
/// </para>
/// </remarks>
public sealed class IndexingFailure
{
    /// <summary>The stage that threw.</summary>
    public required IndexingStage Stage { get; init; }

    /// <summary>
    /// How many chunks the failing operation covered. 0 when the failure happened before chunking.
    /// </summary>
    public int ChunkCount { get; init; }

    /// <summary>
    /// Combined character length of those chunks. Distinguishes "one oversized chunk" from
    /// "many ordinary ones", which is the first thing an operator wants to know about a provider
    /// rejection. 0 when the failure happened before chunking.
    /// </summary>
    public int ContentLength { get; init; }

    /// <summary>
    /// Exception type name of the underlying failure, e.g. <c>HttpRequestException</c>. The type is
    /// stable across releases in a way the message is not.
    /// </summary>
    public string? ExceptionType { get; init; }

    /// <summary>
    /// Chunk ids this run wrote and could not remove again when it rolled back. Empty when the
    /// rollback completed, which is the ordinary case.
    /// </summary>
    /// <remarks>
    /// A non-empty list means the store still holds rows from the generation that failed, alongside
    /// the previous one — the document can be returned twice by search until it is re-indexed. That
    /// used to be visible only as a log line, so a caller had no way to tell a clean failure from
    /// one that left the index inconsistent. These ids are what a caller would delete, or re-index
    /// over, to make it clean.
    /// </remarks>
    public IReadOnlyList<string> OrphanedChunkIds { get; init; } = [];
}

/// <summary>Stages a memorize can fail in.</summary>
public enum IndexingStage
{
    /// <summary>Reading or extracting the source document.</summary>
    Extraction = 0,

    /// <summary>Refining extracted content.</summary>
    Refinement = 1,

    /// <summary>Splitting refined content into chunks.</summary>
    Chunking = 2,

    /// <summary>Generating embeddings and writing them to the stores.</summary>
    Indexing = 3
}

/// <summary>
/// Search result from pipeline search.
/// </summary>
public sealed class PipelineSearchResult
{
    /// <summary>
    /// Document ID (filepath hash).
    /// </summary>
    public string DocumentId { get; init; } = string.Empty;

    /// <summary>
    /// Chunk ID.
    /// </summary>
    public string ChunkId { get; init; } = string.Empty;

    /// <summary>
    /// Chunk index within the document.
    /// </summary>
    public int ChunkIndex { get; init; }

    /// <summary>
    /// Chunk content.
    /// </summary>
    public string Content { get; init; } = string.Empty;

    /// <summary>
    /// Similarity score.
    /// </summary>
    public float Score { get; init; }

    /// <summary>
    /// Chunk metadata.
    /// </summary>
    public Dictionary<string, object>? Metadata { get; init; }
}

/// <summary>
/// Carries <see cref="IndexingFailure"/> from the point the scope is known up to the point the
/// result is built. The original failure is always the inner exception.
/// </summary>
/// <remarks>
/// This is transport, not a new failure mode. Callers should read
/// <see cref="MemorizeResult.Failure"/> rather than catch this type.
/// </remarks>
public sealed class IndexingFailedException : Exception
{
    public IndexingFailedException(IndexingFailure failure, Exception innerException)
        : base(innerException?.Message ?? "Indexing failed.", innerException)
    {
        Failure = failure;
    }

    /// <summary>Stage and scale of the failure.</summary>
    public IndexingFailure Failure { get; }
}

/// <summary>
/// The keyword index a hybrid search fuses with the vector leg (<see cref="IVaultPipeline.HybridKeywordLeg"/>).
/// </summary>
public enum HybridKeywordLeg
{
    /// <summary>No keyword leg: a hybrid request runs as vector search and reports that.</summary>
    None = 0,

    /// <summary>
    /// The registered keyword search service, the same index the keyword strategy searches and this pipeline writes
    /// at ingestion. Fusion goes through the registered hybrid search service, or the stock one when none is registered.
    /// </summary>
    KeywordIndex = 1,

    /// <summary>The vector store's own native hybrid (for example sqlite-vec with its FTS5 table).</summary>
    Native = 2,
}
