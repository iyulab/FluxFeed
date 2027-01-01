using FluxIndex.Core.Application.Services;
using FluxIndex.Core.Application.Interfaces;
using FluxIndex.Core.Domain.Entities;
using FluxFeed.Domain.Entities;
using FluxFeed.Interfaces;
using FluxFeed.Services;
using Microsoft.Extensions.Logging;

namespace FluxFeed.Adapters;

/// <summary>
/// FluxIndex adapter for standalone chunk memorization.
/// Note: VaultPipeline now handles indexing internally. This adapter is for custom scenarios.
/// </summary>
public sealed partial class FluxIndexMemorizer
{
    private readonly IVectorStore _vectorStore;
    private readonly IEmbeddingService _embeddingService;
    private readonly IVaultStorageService _storage;
    private readonly ILogger<FluxIndexMemorizer> _logger;

    public FluxIndexMemorizer(
        IVectorStore vectorStore,
        IEmbeddingService embeddingService,
        IVaultStorageService storage,
        ILogger<FluxIndexMemorizer> logger)
    {
        _vectorStore = vectorStore ?? throw new ArgumentNullException(nameof(vectorStore));
        _embeddingService = embeddingService ?? throw new ArgumentNullException(nameof(embeddingService));
        if (NoEmbeddingService.IsKeywordOnly(embeddingService))
        {
            throw new InvalidOperationException(
                "FluxIndexMemorizer stores embedded chunks and needs an embedding service, but the registered one is " +
                "keyword-only (NoEmbeddingService). Register an embedding service, or memorize through IVault.");
        }
        _storage = storage ?? throw new ArgumentNullException(nameof(storage));
        _logger = logger ?? throw new ArgumentNullException(nameof(logger));
        VectorStoreIdentityBinding.EnsureBound(_vectorStore, _embeddingService);
    }

    /// <summary>
    /// Memorizes all vault content (refined.md + append-text.md + qa.md) for an entry.
    /// </summary>
    public async Task<int> MemorizeFromVaultAsync(VaultEntry entry, IReadOnlyList<string> chunks, CancellationToken ct = default)
    {
        LogMemorizing(_logger, chunks.Count, entry.SourcePath);

        // Use filepath hash as document ID
        var documentId = entry.FilepathHash;
        var documentChunks = new List<DocumentChunk>();

        // Create DocumentChunk entities, keyed the same way VaultPipeline keys its chunks so that a
        // re-memorize through either path lands on the same rows.
        var chunkIds = ChunkIdentity.ForTexts(documentId, chunks);
        for (var i = 0; i < chunks.Count; i++)
        {
            var chunk = DocumentChunk.Create(
                documentId: documentId,
                content: chunks[i],
                chunkIndex: i,
                totalChunks: chunks.Count);
            chunk.Id = chunkIds[i];

            // Add metadata from vault entry
            chunk.Metadata ??= new Dictionary<string, object>();
            chunk.Metadata["source_path"] = entry.SourcePath;
            chunk.Metadata["filepath_hash"] = entry.FilepathHash;
            chunk.Metadata["file_name"] = entry.FileName;
            VaultPipeline.ApplyDocumentProperties(chunk.Metadata, entry.DocumentProperties);

            documentChunks.Add(chunk);
        }

        var embeddingList = (await _embeddingService.GenerateEmbeddingsBatchAsync(
            documentChunks.Select(c => _embeddingService.GetChunkText(c)).ToList(), ct)).ToList();
        if (embeddingList.Count != chunks.Count)
        {
            throw new InvalidOperationException(
                $"Embedding count mismatch: expected {chunks.Count}, got {embeddingList.Count}");
        }

        for (var i = 0; i < documentChunks.Count; i++)
            documentChunks[i].SetEmbedding(embeddingList[i]);

        // The store keeps the revision each vector was computed in only when the writer records it.
        _embeddingService.StampVectorSpace(documentChunks);

        // Store in vector store (batch operation)
        var storedIds = await _vectorStore.StoreBatchAsync(documentChunks, ct);
        var storedCount = storedIds.Count();

        LogMemorized(_logger, storedCount, chunks.Count, documentId);

        return storedCount;
    }

    /// <summary>
    /// Removes all chunks for an entry from the vector store.
    /// </summary>
    public async Task RemoveAsync(VaultEntry entry, CancellationToken ct = default)
    {
        var documentId = entry.FilepathHash;
        await _vectorStore.DeleteByDocumentIdAsync(documentId, ct);
        LogRemovedChunks(_logger, documentId);
    }

    #region LoggerMessage Definitions

    [LoggerMessage(Level = LogLevel.Information, Message = "Memorizing {ChunkCount} chunks for {SourcePath}")]
    private static partial void LogMemorizing(ILogger logger, int chunkCount, string sourcePath);

    [LoggerMessage(Level = LogLevel.Information, Message = "Memorized {StoredCount}/{TotalCount} chunks for document {DocumentId}")]
    private static partial void LogMemorized(ILogger logger, int storedCount, int totalCount, string documentId);

    [LoggerMessage(Level = LogLevel.Information, Message = "Removed chunks for document {DocumentId}")]
    private static partial void LogRemovedChunks(ILogger logger, string documentId);

    #endregion
}
