using AwesomeAssertions;
using FluxIndex.Core.Application.Interfaces;
using FluxIndex.Core.Domain.Entities;
using FluxIndex.Core.Domain.Models;
using FluxFeed.Interfaces;
using FluxFeed.Services;
using Microsoft.Extensions.Logging.Abstractions;
using NSubstitute;
using NSubstitute.ExceptionExtensions;
using Xunit;

namespace FluxFeed.Tests.Services;

/// <summary>
/// Strategy routing in <see cref="VaultPipeline.SearchAsync"/>. Verifies that a hybrid
/// request is routed to <see cref="IHybridSearchService"/> and a keyword request to
/// <see cref="IKeywordSearchService"/> when each is available, and that both otherwise degrade to
/// vector while reporting the executed strategy truthfully (no silent mismatch).
/// </summary>
public class VaultPipelineSearchStrategyTests
{
    private readonly IGitService _git = Substitute.For<IGitService>();
    private readonly IContentHasher _hasher = Substitute.For<IContentHasher>();
    private readonly IVaultStorageService _storage = Substitute.For<IVaultStorageService>();
    private readonly IVectorStore _vectorStore = Substitute.For<IVectorStore>();
    private readonly IEmbeddingService _embedding = Substitute.For<IEmbeddingService>();

    private VaultPipeline CreatePipeline(IHybridSearchService? hybrid, IKeywordSearchService? keyword = null)
    {
        _embedding.GenerateEmbeddingAsync(Arg.Any<string>(), Arg.Any<CancellationToken>())
            .Returns(new float[] { 0.1f, 0.2f, 0.3f, 0.4f });

        _vectorStore.SearchAsync(Arg.Any<float[]>(), Arg.Any<int>(), Arg.Any<float>(), Arg.Any<Dictionary<string, object>?>(), Arg.Any<CancellationToken>())
            .Returns(new List<DocumentChunk>
            {
                new() { Id = "vec-chunk", DocumentId = "doc-1", Content = "vector hit", ChunkIndex = 0, Score = 0.8f }
            });

        return new VaultPipeline(
            _git, _hasher, _storage, NullLogger<VaultPipeline>.Instance,
            options: null, extractor: null, chunker: null,
            vectorStore: _vectorStore, embeddingService: _embedding, hybridSearch: hybrid,
            keywordSearchService: keyword);
    }

    [Fact]
    public async Task SearchAsync_VectorRequest_ExecutesVector()
    {
        var hybrid = Substitute.For<IHybridSearchService>();
        var pipeline = CreatePipeline(hybrid);

        var response = await pipeline.SearchAsync("q", documentIds: null, topK: 5, minScore: 0f, strategy: VaultSearchStrategy.Vector, ct: TestContext.Current.CancellationToken);

        response.ExecutedStrategy.Should().Be(VaultSearchStrategy.Vector);
        response.Results.Should().ContainSingle().Which.DocumentId.Should().Be("doc-1");
        await hybrid.DidNotReceive().SearchAsync(Arg.Any<string>(), Arg.Any<HybridSearchOptions?>(), Arg.Any<CancellationToken>());
    }

    [Fact]
    public async Task SearchAsync_HybridRequest_WithHybridService_ExecutesHybrid()
    {
        var hybrid = Substitute.For<IHybridSearchService>();
        hybrid.SearchAsync(Arg.Any<string>(), Arg.Any<HybridSearchOptions?>(), Arg.Any<CancellationToken>())
            .Returns(new HybridSearchResponse
            {
                Results =
                [
                    new() { Chunk = new DocumentChunk { Id = "hyb-chunk", DocumentId = "doc-2", Content = "fused hit", ChunkIndex = 1 }, FusedScore = 0.95 }
                ]
            });
        var pipeline = CreatePipeline(hybrid);

        var response = await pipeline.SearchAsync("q", documentIds: null, topK: 5, minScore: 0f, strategy: VaultSearchStrategy.Hybrid, ct: TestContext.Current.CancellationToken);

        response.ExecutedStrategy.Should().Be(VaultSearchStrategy.Hybrid);
        var item = response.Results.Should().ContainSingle().Subject;
        item.DocumentId.Should().Be("doc-2");
        item.Content.Should().Be("fused hit");
        item.Score.Should().BeApproximately(0.95f, 0.0001f);
        await _vectorStore.DidNotReceive().SearchAsync(Arg.Any<float[]>(), Arg.Any<int>(), Arg.Any<float>(), Arg.Any<Dictionary<string, object>?>(), Arg.Any<CancellationToken>());
    }

    [Fact]
    public async Task SearchAsync_HybridRequest_WithoutHybridService_DegradesToVectorTruthfully()
    {
        var pipeline = CreatePipeline(hybrid: null);

        var response = await pipeline.SearchAsync("q", documentIds: null, topK: 5, minScore: 0f, strategy: VaultSearchStrategy.Hybrid, ct: TestContext.Current.CancellationToken);

        // No IHybridSearchService registered: executes vector and says so (this is the #2 fix).
        response.ExecutedStrategy.Should().Be(VaultSearchStrategy.Vector);
        response.Results.Should().ContainSingle().Which.DocumentId.Should().Be("doc-1");
    }

    [Fact]
    public async Task SearchAsync_HybridRequest_FiltersByDocumentIds()
    {
        var hybrid = Substitute.For<IHybridSearchService>();
        hybrid.SearchAsync(Arg.Any<string>(), Arg.Any<HybridSearchOptions?>(), Arg.Any<CancellationToken>())
            .Returns(new HybridSearchResponse
            {
                Results =
                [
                    new() { Chunk = new DocumentChunk { Id = "a", DocumentId = "keep", Content = "in scope", ChunkIndex = 0 }, FusedScore = 0.9 },
                    new() { Chunk = new DocumentChunk { Id = "b", DocumentId = "drop", Content = "out of scope", ChunkIndex = 0 }, FusedScore = 0.8 }
                ]
            });
        var pipeline = CreatePipeline(hybrid);

        var response = await pipeline.SearchAsync("q", documentIds: new[] { "keep" }, topK: 5, minScore: 0f, strategy: VaultSearchStrategy.Hybrid, ct: TestContext.Current.CancellationToken);

        response.ExecutedStrategy.Should().Be(VaultSearchStrategy.Hybrid);
        response.Results.Should().ContainSingle().Which.DocumentId.Should().Be("keep");
    }

    // Pure-keyword search: routed through IKeywordSearchService directly, never through
    // IHybridSearchService with VectorWeight=0 (that path still burns an embedding call + vector
    // search it then discards — the "degenerate weighted hybrid" this strategy value exists to avoid).

    [Fact]
    public async Task SearchAsync_KeywordRequest_WithKeywordService_ExecutesKeyword_NoEmbeddingCall()
    {
        var keyword = Substitute.For<IKeywordSearchService>();
        keyword.SearchAsync(Arg.Any<string>(), Arg.Any<KeywordSearchOptions?>(), Arg.Any<CancellationToken>())
            .Returns(new List<KeywordSearchResult>
            {
                new() { Chunk = new DocumentChunk { Id = "kw-chunk", DocumentId = "doc-3", Content = "bm25 hit", ChunkIndex = 2 }, Score = 4.2 }
            });
        var pipeline = CreatePipeline(hybrid: null, keyword: keyword);

        var response = await pipeline.SearchAsync("q", documentIds: null, topK: 5, minScore: 0f, strategy: VaultSearchStrategy.Keyword, ct: TestContext.Current.CancellationToken);

        response.ExecutedStrategy.Should().Be(VaultSearchStrategy.Keyword);
        var item = response.Results.Should().ContainSingle().Subject;
        item.DocumentId.Should().Be("doc-3");
        item.Content.Should().Be("bm25 hit");
        item.Score.Should().BeApproximately(4.2f, 0.0001f);
        // The whole point of a dedicated Keyword strategy: no embedding call, no vector search.
        await _embedding.DidNotReceive().GenerateEmbeddingAsync(Arg.Any<string>(), Arg.Any<CancellationToken>());
        await _vectorStore.DidNotReceive().SearchAsync(Arg.Any<float[]>(), Arg.Any<int>(), Arg.Any<float>(), Arg.Any<Dictionary<string, object>?>(), Arg.Any<CancellationToken>());
    }

    [Fact]
    public async Task SearchAsync_KeywordRequest_WithoutKeywordService_DegradesToVectorTruthfully()
    {
        var pipeline = CreatePipeline(hybrid: null, keyword: null);

        var response = await pipeline.SearchAsync("q", documentIds: null, topK: 5, minScore: 0f, strategy: VaultSearchStrategy.Keyword, ct: TestContext.Current.CancellationToken);

        // No IKeywordSearchService registered: executes vector and says so (mirrors the Hybrid fallback).
        response.ExecutedStrategy.Should().Be(VaultSearchStrategy.Vector);
        response.Results.Should().ContainSingle().Which.DocumentId.Should().Be("doc-1");
    }

    [Fact]
    public async Task SearchAsync_KeywordRequest_FiltersByDocumentIds()
    {
        var keyword = Substitute.For<IKeywordSearchService>();
        keyword.SearchAsync(Arg.Any<string>(), Arg.Any<KeywordSearchOptions?>(), Arg.Any<CancellationToken>())
            .Returns(new List<KeywordSearchResult>
            {
                new() { Chunk = new DocumentChunk { Id = "a", DocumentId = "keep", Content = "in scope", ChunkIndex = 0 }, Score = 3.0 },
                new() { Chunk = new DocumentChunk { Id = "b", DocumentId = "drop", Content = "out of scope", ChunkIndex = 0 }, Score = 2.0 }
            });
        var pipeline = CreatePipeline(hybrid: null, keyword: keyword);

        var response = await pipeline.SearchAsync("q", documentIds: new[] { "keep" }, topK: 5, minScore: 0f, strategy: VaultSearchStrategy.Keyword, ct: TestContext.Current.CancellationToken);

        response.ExecutedStrategy.Should().Be(VaultSearchStrategy.Keyword);
        response.Results.Should().ContainSingle().Which.DocumentId.Should().Be("keep");
    }

    // Store-native hybrid preference: a hybrid route must not bypass a populated full-text index.

    private VaultPipeline CreatePipelineWithStore(IVectorStore store, IHybridSearchService? hybrid)
    {
        _embedding.GenerateEmbeddingAsync(Arg.Any<string>(), Arg.Any<CancellationToken>())
            .Returns(new float[] { 0.1f, 0.2f, 0.3f, 0.4f });
        return new VaultPipeline(
            _git, _hasher, _storage, NullLogger<VaultPipeline>.Instance,
            options: null, extractor: null, chunker: null,
            vectorStore: store, embeddingService: _embedding, hybridSearch: hybrid);
    }

    [Fact]
    public async Task SearchAsync_HybridRequest_PrefersStoreNativeHybrid_OverHybridService()
    {
        // Store exposes native hybrid (vec + its own populated keyword index, e.g. chunk_fts).
        var nativeStore = Substitute.For<IVectorStore, INativeHybridSearch>();
        ((INativeHybridSearch)nativeStore).HybridSearchAsync(
                Arg.Any<float[]>(), Arg.Any<string>(), Arg.Any<int>(), Arg.Any<float>(), Arg.Any<float?>(), Arg.Any<Dictionary<string, object>?>(), Arg.Any<CancellationToken>())
            .Returns(new List<HybridSearchResult>
            {
                new() { Chunk = new DocumentChunk { Id = "n", DocumentId = "doc-native", Content = "native fused", ChunkIndex = 0 }, FusedScore = 0.99 }
            });
        var hybridService = Substitute.For<IHybridSearchService>();
        var pipeline = CreatePipelineWithStore(nativeStore, hybridService);

        var response = await pipeline.SearchAsync("q", documentIds: null, topK: 5, minScore: 0f, strategy: VaultSearchStrategy.Hybrid, ct: TestContext.Current.CancellationToken);

        response.ExecutedStrategy.Should().Be(VaultSearchStrategy.Hybrid);
        response.Results.Should().ContainSingle().Which.DocumentId.Should().Be("doc-native");
        // The empty Core retriever path (IHybridSearchService) must be bypassed when native is available.
        await hybridService.DidNotReceive().SearchAsync(Arg.Any<string>(), Arg.Any<HybridSearchOptions?>(), Arg.Any<CancellationToken>());
    }

    [Fact]
    public async Task SearchAsync_HybridRequest_StoreNativeHybrid_NoServiceRegistered_UsesNative()
    {
        var nativeStore = Substitute.For<IVectorStore, INativeHybridSearch>();
        ((INativeHybridSearch)nativeStore).HybridSearchAsync(
                Arg.Any<float[]>(), Arg.Any<string>(), Arg.Any<int>(), Arg.Any<float>(), Arg.Any<float?>(), Arg.Any<Dictionary<string, object>?>(), Arg.Any<CancellationToken>())
            .Returns(new List<HybridSearchResult>
            {
                new() { Chunk = new DocumentChunk { Id = "n2", DocumentId = "doc-native-2", Content = "fts hit", ChunkIndex = 0 }, FusedScore = 0.88 }
            });
        var pipeline = CreatePipelineWithStore(nativeStore, hybrid: null);

        var response = await pipeline.SearchAsync("q", documentIds: null, topK: 5, minScore: 0f, strategy: VaultSearchStrategy.Hybrid, ct: TestContext.Current.CancellationToken);

        response.ExecutedStrategy.Should().Be(VaultSearchStrategy.Hybrid);
        response.Results.Should().ContainSingle().Which.Content.Should().Be("fts hit");
    }

    // The keyword leg of hybrid is the registered keyword index whenever one is wired in: the pipeline writes it at
    // ingestion, so the population gap that made the store's native hybrid preferable does not exist, and fusing
    // over the store's own FTS rows would bypass the registered text analyzer and keyword fields.

    private static INativeHybridSearch NativeStoreReturning(out IVectorStore store)
    {
        store = Substitute.For<IVectorStore, INativeHybridSearch>();
        var native = (INativeHybridSearch)store;
        native.HybridSearchAsync(
                Arg.Any<float[]>(), Arg.Any<string>(), Arg.Any<int>(), Arg.Any<float>(), Arg.Any<float?>(), Arg.Any<Dictionary<string, object>?>(), Arg.Any<CancellationToken>())
            .Returns(new List<HybridSearchResult>
            {
                new() { Chunk = new DocumentChunk { Id = "n", DocumentId = "doc-native", Content = "native fused", ChunkIndex = 0 }, FusedScore = 0.99 }
            });
        store.SearchAsync(Arg.Any<float[]>(), Arg.Any<int>(), Arg.Any<float>(), Arg.Any<Dictionary<string, object>?>(), Arg.Any<CancellationToken>())
            .Returns(new List<DocumentChunk> { new() { Id = "kw", DocumentId = "doc-kw", Content = "indexed", ChunkIndex = 0, Score = 0.8f } });
        return native;
    }

    private static IKeywordSearchService KeywordIndexReturning()
    {
        var keyword = Substitute.For<IKeywordSearchService>();
        keyword.SearchAsync(Arg.Any<string>(), Arg.Any<KeywordSearchOptions?>(), Arg.Any<CancellationToken>())
            .Returns(new List<KeywordSearchResult>
            {
                new() { Chunk = new DocumentChunk { Id = "kw", DocumentId = "doc-kw", Content = "indexed", ChunkIndex = 0 }, Score = 3.0 }
            });
        return keyword;
    }

    private VaultPipeline CreatePipelineWith(IVectorStore store, IHybridSearchService? hybrid, IKeywordSearchService? keyword)
    {
        _embedding.GenerateEmbeddingAsync(Arg.Any<string>(), Arg.Any<CancellationToken>())
            .Returns(new float[] { 0.1f, 0.2f, 0.3f, 0.4f });
        return new VaultPipeline(
            _git, _hasher, _storage, NullLogger<VaultPipeline>.Instance,
            options: null, extractor: null, chunker: null,
            vectorStore: store, embeddingService: _embedding, hybridSearch: hybrid, keywordSearchService: keyword);
    }

    [Fact]
    public async Task SearchAsync_HybridRequest_WithKeywordIndex_FusesOverIt_NotTheStoreNativeHybrid()
    {
        var native = NativeStoreReturning(out var store);
        var keyword = KeywordIndexReturning();
        var pipeline = CreatePipelineWith(store, hybrid: null, keyword);

        var response = await pipeline.SearchAsync("q", documentIds: new[] { "doc-kw" }, topK: 5, minScore: 0f, strategy: VaultSearchStrategy.Hybrid, ct: TestContext.Current.CancellationToken);

        pipeline.HybridKeywordLeg.Should().Be(HybridKeywordLeg.KeywordIndex);
        response.ExecutedStrategy.Should().Be(VaultSearchStrategy.Hybrid);
        response.Results.Should().ContainSingle().Which.DocumentId.Should().Be("doc-kw");
        await native.DidNotReceive().HybridSearchAsync(
            Arg.Any<float[]>(), Arg.Any<string>(), Arg.Any<int>(), Arg.Any<float>(), Arg.Any<float?>(), Arg.Any<Dictionary<string, object>?>(), Arg.Any<CancellationToken>());
        // The stock fusion runs both legs over our index and store, each scoped before fusion.
        await keyword.Received().SearchAsync("q", Arg.Is<KeywordSearchOptions?>(o => o != null && o.MetadataFilter != null && o.MetadataFilter.ContainsKey("document_id")), Arg.Any<CancellationToken>());
        await store.Received().SearchAsync(Arg.Any<float[]>(), Arg.Any<int>(), Arg.Any<float>(), Arg.Is<Dictionary<string, object>?>(f => f != null && f.ContainsKey("document_id")), Arg.Any<CancellationToken>());
    }

    [Fact]
    public async Task SearchAsync_HybridRequest_WithKeywordIndex_UsesTheRegisteredHybridService()
    {
        NativeStoreReturning(out var store);
        var hybrid = Substitute.For<IHybridSearchService>();
        hybrid.SearchAsync(Arg.Any<string>(), Arg.Any<HybridSearchOptions?>(), Arg.Any<CancellationToken>())
            .Returns(new HybridSearchResponse
            {
                Results =
                [
                    new() { Chunk = new DocumentChunk { Id = "h", DocumentId = "doc-hybrid", Content = "registered fusion", ChunkIndex = 0 }, FusedScore = 0.7 }
                ]
            });
        var pipeline = CreatePipelineWith(store, hybrid, KeywordIndexReturning());

        var response = await pipeline.SearchAsync("q", documentIds: null, topK: 5, minScore: 0f, strategy: VaultSearchStrategy.Hybrid, ct: TestContext.Current.CancellationToken);

        pipeline.HybridKeywordLeg.Should().Be(HybridKeywordLeg.KeywordIndex);
        response.Results.Should().ContainSingle().Which.DocumentId.Should().Be("doc-hybrid");
    }

    [Fact]
    public void HybridKeywordLeg_ReportsNative_WithoutAKeywordIndex_AndNone_WithNothing()
    {
        NativeStoreReturning(out var store);
        CreatePipelineWith(store, hybrid: Substitute.For<IHybridSearchService>(), keyword: null)
            .HybridKeywordLeg.Should().Be(HybridKeywordLeg.Native, "a hybrid service without our keyword index would search an index nothing fills");
        CreatePipeline(hybrid: null).HybridKeywordLeg.Should().Be(HybridKeywordLeg.None);
    }

    // Scope push-down (VectorSearchAsync/HybridSearchAsync/KeywordSearchAsync never pushed a
    // filter into the underlying store, so a document-id scope was only ever applied as a client-side
    // Where() over an unscoped candidate window — silent-empty in any vault where unrelated content
    // outnumbers the scoped folder's own competitive matches). These assert the filter argument
    // itself reaches the store/service, not just that the (still over-fetched, still small) window
    // happened to contain the right rows.

    [Fact]
    public async Task VectorSearchAsync_ScopedToDocumentIds_PushesFilterIntoVectorStoreSearch()
    {
        var pipeline = CreatePipeline(hybrid: null);

        await pipeline.SearchAsync("q", documentIds: new[] { "keep" }, topK: 5, minScore: 0f, strategy: VaultSearchStrategy.Vector, ct: TestContext.Current.CancellationToken);

        await _vectorStore.Received().SearchAsync(
            Arg.Any<float[]>(),
            Arg.Any<int>(),
            Arg.Any<float>(),
            Arg.Is<Dictionary<string, object>?>(f =>
                f != null && ((HashSet<string>)f["document_id"]).Contains("keep")),
            Arg.Any<CancellationToken>());
    }

    [Fact]
    public async Task VectorSearchAsync_UnscopedRequest_PassesNullFilter()
    {
        var pipeline = CreatePipeline(hybrid: null);

        await pipeline.SearchAsync("q", documentIds: null, topK: 5, minScore: 0f, strategy: VaultSearchStrategy.Vector, ct: TestContext.Current.CancellationToken);

        await _vectorStore.Received().SearchAsync(
            Arg.Any<float[]>(), Arg.Any<int>(), Arg.Any<float>(), null, Arg.Any<CancellationToken>());
    }

    [Fact]
    public async Task KeywordSearchAsync_ScopedToDocumentIds_PushesMetadataFilter()
    {
        var keyword = Substitute.For<IKeywordSearchService>();
        keyword.SearchAsync(Arg.Any<string>(), Arg.Any<KeywordSearchOptions?>(), Arg.Any<CancellationToken>())
            .Returns(new List<KeywordSearchResult>());
        var pipeline = CreatePipeline(hybrid: null, keyword: keyword);

        await pipeline.SearchAsync("q", documentIds: new[] { "keep" }, topK: 5, minScore: 0f, strategy: VaultSearchStrategy.Keyword, ct: TestContext.Current.CancellationToken);

        await keyword.Received().SearchAsync(
            "q",
            Arg.Is<KeywordSearchOptions>(o =>
                o.MetadataFilter != null && ((HashSet<string>)o.MetadataFilter["document_id"]).Contains("keep")),
            Arg.Any<CancellationToken>());
    }

    [Fact]
    public async Task HybridSearchAsync_ScopedToDocumentIds_PushesFilters()
    {
        var hybrid = Substitute.For<IHybridSearchService>();
        hybrid.SearchAsync(Arg.Any<string>(), Arg.Any<HybridSearchOptions?>(), Arg.Any<CancellationToken>())
            .Returns(new HybridSearchResponse { Results = [] });
        var pipeline = CreatePipeline(hybrid);

        await pipeline.SearchAsync("q", documentIds: new[] { "keep" }, topK: 5, minScore: 0f, strategy: VaultSearchStrategy.Hybrid, ct: TestContext.Current.CancellationToken);

        await hybrid.Received().SearchAsync(
            "q",
            Arg.Is<HybridSearchOptions>(o =>
                ((HashSet<string>)o.Filters["document_id"]).Contains("keep")),
            Arg.Any<CancellationToken>());
    }

    [Fact]
    public async Task SearchAsync_HybridRequest_Scoped_NativeHybrid_PushesScopeIntoNativeFusion()
    {
        // The native path used to be taken only for unscoped requests, so a
        // consumer whose every search carries a PathScope never got hybrid at all — every default
        // search silently ran as Vector. The scope now goes into the native call as a metadata
        // filter (INativeHybridSearch gained the parameter in FluxIndex.Core 0.32.0) and the response
        // reports the strategy that actually ran.
        var nativeStore = Substitute.For<IVectorStore, INativeHybridSearch>();
        ((INativeHybridSearch)nativeStore).HybridSearchAsync(
                Arg.Any<float[]>(), Arg.Any<string>(), Arg.Any<int>(), Arg.Any<float>(), Arg.Any<float?>(),
                Arg.Is<Dictionary<string, object>?>(f => f != null && ((HashSet<string>)f["document_id"]).SetEquals(new[] { "keep" })),
                Arg.Any<CancellationToken>())
            .Returns(new List<HybridSearchResult>
            {
                new() { Chunk = new DocumentChunk { Id = "n", DocumentId = "keep", Content = "scoped fused hit", ChunkIndex = 0 }, FusedScore = 0.9 }
            });
        var pipeline = CreatePipelineWithStore(nativeStore, hybrid: null);

        var response = await pipeline.SearchAsync("q", documentIds: new[] { "keep" }, topK: 5, minScore: 0f, strategy: VaultSearchStrategy.Hybrid, ct: TestContext.Current.CancellationToken);

        response.ExecutedStrategy.Should().Be(VaultSearchStrategy.Hybrid);
        response.Results.Should().ContainSingle().Which.Content.Should().Be("scoped fused hit");
        // The filterable vector leg is not consulted: the scope was honoured inside the fusion.
        await nativeStore.DidNotReceive().SearchAsync(Arg.Any<float[]>(), Arg.Any<int>(), Arg.Any<float>(), Arg.Any<Dictionary<string, object>?>(), Arg.Any<CancellationToken>());
    }

    [Fact]
    public async Task SearchAsync_HybridRequest_Scoped_NativeHybrid_KeepsTheClientSideScopeBackstop()
    {
        // A store that ignored the filter it was handed must still not leak an out-of-scope chunk to
        // the caller — the projection re-applies the scope, the same backstop the vector path keeps.
        var nativeStore = Substitute.For<IVectorStore, INativeHybridSearch>();
        ((INativeHybridSearch)nativeStore).HybridSearchAsync(
                Arg.Any<float[]>(), Arg.Any<string>(), Arg.Any<int>(), Arg.Any<float>(), Arg.Any<float?>(), Arg.Any<Dictionary<string, object>?>(), Arg.Any<CancellationToken>())
            .Returns(new List<HybridSearchResult>
            {
                new() { Chunk = new DocumentChunk { Id = "a", DocumentId = "keep", Content = "in scope", ChunkIndex = 0 }, FusedScore = 0.5 },
                new() { Chunk = new DocumentChunk { Id = "b", DocumentId = "drop", Content = "leaked", ChunkIndex = 0 }, FusedScore = 0.9 },
            });
        var pipeline = CreatePipelineWithStore(nativeStore, hybrid: null);

        var response = await pipeline.SearchAsync("q", documentIds: new[] { "keep" }, topK: 5, minScore: 0f, strategy: VaultSearchStrategy.Hybrid, ct: TestContext.Current.CancellationToken);

        response.ExecutedStrategy.Should().Be(VaultSearchStrategy.Hybrid);
        response.Results.Should().ContainSingle().Which.DocumentId.Should().Be("keep");
    }

    // Fusion choice (VaultSearchOptions.Fusion): a set fusion reaches the hybrid call as method plus both weights, an
    // unset one leaves all three to FluxIndex, and a native store that fuses by rank only refuses another method.

    [Fact]
    public async Task SearchAsync_HybridRequest_WithFusion_PassesMethodAndBothWeights()
    {
        HybridSearchOptions? seen = null;
        var hybrid = Substitute.For<IHybridSearchService>();
        hybrid.SearchAsync(Arg.Any<string>(), Arg.Do<HybridSearchOptions?>(o => seen = o), Arg.Any<CancellationToken>())
            .Returns(new HybridSearchResponse { Results = [] });
        var pipeline = CreatePipeline(hybrid);

        await pipeline.SearchAsync("q", topK: 5, strategy: VaultSearchStrategy.Hybrid,
            fusion: new VaultSearchFusion(FusionMethod.RRF, VectorWeight: 0.8), ct: TestContext.Current.CancellationToken);

        seen.Should().NotBeNull();
        seen!.FusionMethod.Should().Be(FusionMethod.RRF);
        seen.VectorWeight.Should().BeApproximately(0.8, 1e-9);
        seen.SparseWeight.Should().BeApproximately(0.2, 1e-9);
    }

    [Fact]
    public async Task SearchAsync_HybridRequest_WithoutFusion_LeavesTheChoiceToFluxIndex()
    {
        HybridSearchOptions? seen = null;
        var hybrid = Substitute.For<IHybridSearchService>();
        hybrid.SearchAsync(Arg.Any<string>(), Arg.Do<HybridSearchOptions?>(o => seen = o), Arg.Any<CancellationToken>())
            .Returns(new HybridSearchResponse { Results = [] });
        var pipeline = CreatePipeline(hybrid);

        await pipeline.SearchAsync("q", topK: 5, strategy: VaultSearchStrategy.Hybrid, ct: TestContext.Current.CancellationToken);

        seen.Should().NotBeNull();
        seen!.FusionMethod.Should().BeNull();
        seen.VectorWeight.Should().BeNull();
        seen.SparseWeight.Should().BeNull();
    }

    [Fact]
    public async Task SearchAsync_HybridRequest_WithMethodOnly_PinsTheMethodAndLeavesTheWeightsToFluxIndex()
    {
        HybridSearchOptions? seen = null;
        var hybrid = Substitute.For<IHybridSearchService>();
        hybrid.SearchAsync(Arg.Any<string>(), Arg.Do<HybridSearchOptions?>(o => seen = o), Arg.Any<CancellationToken>())
            .Returns(new HybridSearchResponse { Results = [] });
        var pipeline = CreatePipeline(hybrid);

        await pipeline.SearchAsync("q", topK: 5, strategy: VaultSearchStrategy.Hybrid,
            fusion: new VaultSearchFusion(FusionMethod.RRF), ct: TestContext.Current.CancellationToken);

        seen.Should().NotBeNull();
        seen!.FusionMethod.Should().Be(FusionMethod.RRF);
        seen.VectorWeight.Should().BeNull();
        seen.SparseWeight.Should().BeNull();
    }

    [Fact]
    public async Task SearchAsync_HybridRequest_NativeHybrid_WithRrfMethodOnly_LeavesTheWeightToTheStore()
    {
        float? seenWeight = -1f;
        var nativeStore = Substitute.For<IVectorStore, INativeHybridSearch>();
        ((INativeHybridSearch)nativeStore).HybridSearchAsync(
                Arg.Any<float[]>(), Arg.Any<string>(), Arg.Any<int>(), Arg.Any<float>(), Arg.Do<float?>(w => seenWeight = w), Arg.Any<Dictionary<string, object>?>(), Arg.Any<CancellationToken>())
            .Returns(new List<HybridSearchResult>());
        var pipeline = CreatePipelineWithStore(nativeStore, hybrid: null);

        await pipeline.SearchAsync("q", topK: 5, strategy: VaultSearchStrategy.Hybrid,
            fusion: new VaultSearchFusion(FusionMethod.RRF), ct: TestContext.Current.CancellationToken);

        seenWeight.Should().BeNull();
    }

    [Fact]
    public async Task SearchAsync_HybridRequest_NativeHybrid_WithRrfFusion_PassesTheVectorWeight()
    {
        float? seenWeight = -1f;
        var nativeStore = Substitute.For<IVectorStore, INativeHybridSearch>();
        ((INativeHybridSearch)nativeStore).HybridSearchAsync(
                Arg.Any<float[]>(), Arg.Any<string>(), Arg.Any<int>(), Arg.Any<float>(), Arg.Do<float?>(w => seenWeight = w), Arg.Any<Dictionary<string, object>?>(), Arg.Any<CancellationToken>())
            .Returns(new List<HybridSearchResult>());
        var pipeline = CreatePipelineWithStore(nativeStore, hybrid: null);

        var response = await pipeline.SearchAsync("q", topK: 5, strategy: VaultSearchStrategy.Hybrid,
            fusion: new VaultSearchFusion(FusionMethod.RRF, VectorWeight: 0.3), ct: TestContext.Current.CancellationToken);

        response.ExecutedStrategy.Should().Be(VaultSearchStrategy.Hybrid);
        seenWeight.Should().NotBeNull();
        seenWeight!.Value.Should().BeApproximately(0.3f, 1e-6f);
    }

    [Fact]
    public async Task SearchAsync_HybridRequest_NativeHybrid_WithOtherMethod_Throws()
    {
        var nativeStore = Substitute.For<IVectorStore, INativeHybridSearch>();
        var pipeline = CreatePipelineWithStore(nativeStore, hybrid: null);

        var act = () => pipeline.SearchAsync("q", topK: 5, strategy: VaultSearchStrategy.Hybrid,
            fusion: new VaultSearchFusion(FusionMethod.RelativeScoreFusion, VectorWeight: 0.6), ct: TestContext.Current.CancellationToken);

        (await act.Should().ThrowAsync<NotSupportedException>()).WithMessage("*RRF*");
        await ((INativeHybridSearch)nativeStore).DidNotReceive().HybridSearchAsync(
            Arg.Any<float[]>(), Arg.Any<string>(), Arg.Any<int>(), Arg.Any<float>(), Arg.Any<float?>(), Arg.Any<Dictionary<string, object>?>(), Arg.Any<CancellationToken>());
    }

    [Theory]
    [InlineData(-0.1)]
    [InlineData(1.1)]
    public void VaultSearchFusion_RejectsAWeightOutsideZeroToOne(double weight)
    {
        var act = () => new VaultSearchFusion(FusionMethod.RRF, weight);

        act.Should().Throw<ArgumentOutOfRangeException>();
    }

    // What a failed leg looks like to the caller: the answer says so, or the search fails, as asked.

    private static IKeywordSearchService FailingKeywordIndex()
    {
        var keyword = Substitute.For<IKeywordSearchService>();
        keyword.SearchAsync(Arg.Any<string>(), Arg.Any<KeywordSearchOptions?>(), Arg.Any<CancellationToken>())
            .ThrowsAsync(new TimeoutException("keyword index is down"));
        return keyword;
    }

    [Fact]
    public async Task HybridSearch_WhenTheKeywordIndexFails_AnswersFromTheVectorLegAndReportsIt()
    {
        NativeStoreReturning(out var store);
        var pipeline = CreatePipelineWith(store, hybrid: null, FailingKeywordIndex());

        var response = await pipeline.SearchAsync("q", topK: 5, strategy: VaultSearchStrategy.Hybrid, ct: TestContext.Current.CancellationToken);

        response.ExecutedStrategy.Should().Be(VaultSearchStrategy.Hybrid);
        response.IsDegraded.Should().BeTrue();
        response.Results.Should().ContainSingle();
        response.Legs.Single(l => l.Leg == HybridLeg.Vector).Status.Should().Be(HybridLegStatus.Completed);
        response.Legs.Single(l => l.Leg == HybridLeg.Keyword).Exception.Should().BeOfType<TimeoutException>();
    }

    [Fact]
    public async Task HybridSearch_WhenBothLegsAnswer_IsNotDegraded()
    {
        NativeStoreReturning(out var store);
        var pipeline = CreatePipelineWith(store, hybrid: null, KeywordIndexReturning());

        var response = await pipeline.SearchAsync("q", topK: 5, strategy: VaultSearchStrategy.Hybrid, ct: TestContext.Current.CancellationToken);

        response.IsDegraded.Should().BeFalse();
        response.Legs.Should().HaveCount(2).And.OnlyContain(l => l.Status == HybridLegStatus.Completed);
    }

    [Fact]
    public async Task HybridSearch_AskedToThrow_FailsWhenTheKeywordIndexFails()
    {
        NativeStoreReturning(out var store);
        var pipeline = CreatePipelineWith(store, hybrid: null, FailingKeywordIndex());

        var act = () => pipeline.SearchAsync("q", topK: 5, strategy: VaultSearchStrategy.Hybrid,
            legFailure: LegFailureMode.Throw, ct: TestContext.Current.CancellationToken);

        (await act.Should().ThrowAsync<HybridSearchLegException>()).WithInnerException<TimeoutException>();
    }

    private VaultPipeline NativePipelineFailingWith(Exception failure, out IVectorStore store)
    {
        var native = NativeStoreReturning(out store);
        native.HybridSearchAsync(
                Arg.Any<float[]>(), Arg.Any<string>(), Arg.Any<int>(), Arg.Any<float>(), Arg.Any<float?>(), Arg.Any<Dictionary<string, object>?>(), Arg.Any<CancellationToken>())
            .ThrowsAsync(failure);
        return CreatePipelineWith(store, hybrid: null, keyword: null);
    }

    [Fact]
    public async Task NativeHybridSearch_WhenTheStoreFails_AnswersFromTheVectorLegAndReportsIt()
    {
        var failure = new InvalidOperationException("text index is damaged");
        var pipeline = NativePipelineFailingWith(failure, out _);

        var response = await pipeline.SearchAsync("q", documentIds: ["doc-kw"], topK: 5, strategy: VaultSearchStrategy.Hybrid, ct: TestContext.Current.CancellationToken);

        response.IsDegraded.Should().BeTrue();
        response.Results.Should().ContainSingle().Which.DocumentId.Should().Be("doc-kw");
        response.Legs.Single(l => l.Leg == HybridLeg.Keyword).Exception.Should().BeSameAs(failure);
    }

    [Fact]
    public async Task NativeHybridSearch_AskedToThrow_PassesTheStoresExceptionOn()
    {
        var pipeline = NativePipelineFailingWith(new InvalidOperationException("text index is damaged"), out _);

        var act = () => pipeline.SearchAsync("q", topK: 5, strategy: VaultSearchStrategy.Hybrid,
            legFailure: LegFailureMode.Throw, ct: TestContext.Current.CancellationToken);

        await act.Should().ThrowAsync<InvalidOperationException>().WithMessage("text index is damaged");
    }

    [Fact]
    public async Task NativeHybridSearch_WhenTheVectorLegFailsToo_Throws()
    {
        var pipeline = NativePipelineFailingWith(new InvalidOperationException("store is down"), out var store);
        store.SearchAsync(Arg.Any<float[]>(), Arg.Any<int>(), Arg.Any<float>(), Arg.Any<Dictionary<string, object>?>(), Arg.Any<CancellationToken>())
            .ThrowsAsync(new TimeoutException("store is down"));

        var act = () => pipeline.SearchAsync("q", topK: 5, strategy: VaultSearchStrategy.Hybrid, ct: TestContext.Current.CancellationToken);

        await act.Should().ThrowAsync<TimeoutException>();
    }

    [Fact]
    public async Task NativeHybridSearch_CancelledByTheCaller_IsNotAnsweredByTheVectorLeg()
    {
        using var cts = new CancellationTokenSource();
        var pipeline = NativePipelineFailingWith(new OperationCanceledException(), out var store);
        await cts.CancelAsync();

        var act = () => pipeline.SearchAsync("q", topK: 5, strategy: VaultSearchStrategy.Hybrid, ct: cts.Token);

        await act.Should().ThrowAsync<OperationCanceledException>();
        await store.DidNotReceive().SearchAsync(Arg.Any<float[]>(), Arg.Any<int>(), Arg.Any<float>(), Arg.Any<Dictionary<string, object>?>(), Arg.Any<CancellationToken>());
    }
}
