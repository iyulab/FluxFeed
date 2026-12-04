using AwesomeAssertions;
using FluxIndex.Core.Application.Interfaces;
using FluxIndex.Core.Domain.Entities;
using FluxIndex.Core.Domain.ValueObjects;
using FluxFeed.Domain.Entities;
using FluxFeed.Interfaces;
using FluxFeed.Options;
using FluxFeed.Services;
using Microsoft.Extensions.Logging.Abstractions;
using NSubstitute;
using Xunit;
using MsOptions = Microsoft.Extensions.Options.Options;

namespace FluxFeed.Tests.Services;

/// <summary>
/// A memorize cut between two chunks and resumed from its checkpoint ends where an uninterrupted one would: the
/// keyword and graph legs hold every chunk of the document, not only the ones the resumed run embedded, and the
/// generation the cut run was replacing is gone.
/// </summary>
public sealed class VaultPipelineResumeCompletenessTests : IDisposable
{
    private const int LastCommitted = 3;

    private readonly string _testDir = Path.Combine(Path.GetTempPath(), $"FluxFeedResume_{Guid.NewGuid():N}");
    private readonly string _vaultDir;
    private readonly IGitService _git = Substitute.For<IGitService>();
    private readonly VaultStorageService _storage;
    private readonly IVectorStore _vectorStore = Substitute.For<IVectorStore>();
    private readonly IKeywordSearchService _keyword = Substitute.For<IKeywordSearchService>();
    private readonly IGraphRAGService _graph = Substitute.For<IGraphRAGService>();
    private readonly IEmbeddingService _embedding = Substitute.For<IEmbeddingService>();

    private readonly Dictionary<string, DocumentChunk> _vectorRows = [];
    private readonly Dictionary<string, DocumentChunk> _keywordRows = [];
    private readonly List<string> _graphChunkIds = [];
    private int _embedded;

    public VaultPipelineResumeCompletenessTests()
    {
        _vaultDir = Path.Combine(_testDir, ".vault");
        Directory.CreateDirectory(_vaultDir);
        _git.CommitAsync(Arg.Any<string>(), Arg.Any<string>(), Arg.Any<CancellationToken>()).Returns("commit-hash");
        _storage = new VaultStorageService(
            NullLogger<VaultStorageService>.Instance, _git, MsOptions.Create(new FileVaultOptions { VaultBasePath = _vaultDir }));

        _vectorStore.StoreBatchAsync(Arg.Any<IEnumerable<DocumentChunk>>(), Arg.Any<CancellationToken>())
            .Returns(ci =>
            {
                var chunks = ci.Arg<IEnumerable<DocumentChunk>>().ToList();
                chunks.ForEach(c => _vectorRows[c.Id] = c);
                return Task.FromResult<IEnumerable<string>>(chunks.Select(c => c.Id).ToList());
            });
        _vectorStore.GetChunksByIdsAsync(Arg.Any<IEnumerable<string>>(), Arg.Any<CancellationToken>())
            .Returns(ci => Task.FromResult<IEnumerable<DocumentChunk>>(
                ci.Arg<IEnumerable<string>>().Where(_vectorRows.ContainsKey).Select(id => _vectorRows[id]).ToList()));
        _vectorStore.GetChunkIdsByDocumentIdAsync(Arg.Any<string>(), Arg.Any<CancellationToken>())
            .Returns(_ => Task.FromResult<IReadOnlyList<string>>(_vectorRows.Keys.ToList()));
        _vectorStore.DeleteAsync(Arg.Any<string>(), Arg.Any<CancellationToken>())
            .Returns(ci => Task.FromResult(_vectorRows.Remove(ci.Arg<string>())));

        _keyword.IndexChunksAsync(Arg.Any<IEnumerable<DocumentChunk>>(), Arg.Any<CancellationToken>())
            .Returns(ci =>
            {
                ci.Arg<IEnumerable<DocumentChunk>>().ToList().ForEach(c => _keywordRows[c.Id] = c);
                return Task.CompletedTask;
            });
        _keyword.GetChunkIdsByDocumentIdAsync(Arg.Any<string>(), Arg.Any<CancellationToken>())
            .Returns(_ => Task.FromResult<IReadOnlyList<string>>(_keywordRows.Keys.ToList()));
        _keyword.DeleteChunksAsync(Arg.Any<IEnumerable<string>>(), Arg.Any<CancellationToken>())
            .Returns(ci =>
            {
                ci.Arg<IEnumerable<string>>().ToList().ForEach(id => _keywordRows.Remove(id));
                return Task.CompletedTask;
            });

        _graph.BuildIndexAsync(Arg.Any<IEnumerable<DocumentChunk>>(), Arg.Any<GraphRAGBuildOptions?>(), Arg.Any<CancellationToken>())
            .Returns(ci =>
            {
                _graphChunkIds.AddRange(ci.Arg<IEnumerable<DocumentChunk>>().Select(c => c.Id));
                return Task.FromResult(new GraphRAGIndex());
            });

        _embedding.GenerateEmbeddingAsync(Arg.Any<string>(), Arg.Any<CancellationToken>())
            .Returns(_ =>
            {
                _embedded++;
                return Task.FromResult(new[] { 0.1f, 0.2f, 0.3f });
            });
        _embedding.GetIdentity().Returns(new EmbeddingIdentity { Provider = "Test", Model = "test", Dimension = 3 });
    }

    public void Dispose()
    {
        try
        {
            Directory.Delete(_testDir, recursive: true);
        }
        catch (IOException)
        {
            // A locked temp directory does not fail the test.
        }
    }

    [Fact]
    public async Task ResumedRun_LeavesTheKeywordLegHoldingTheChunksTheCutRunCommitted()
    {
        var (entry, generation) = await CutAfterCheckpointAsync(withPreviousGeneration: false);

        await ResumeAsync(entry);

        _embedded.Should().Be(generation.Count - LastCommitted - 1, "the committed chunks are not embedded again");
        _vectorRows.Keys.Should().BeEquivalentTo(generation);
        _keywordRows.Keys.Should().BeEquivalentTo(generation);
    }

    [Fact]
    public async Task ResumedRun_BuildsTheGraphFromEveryChunk()
    {
        var (entry, generation) = await CutAfterCheckpointAsync(withPreviousGeneration: false);

        await ResumeAsync(entry);

        _graphChunkIds.Should().Equal(generation);
    }

    [Fact]
    public async Task ResumedRun_DropsTheGenerationTheCutRunWasReplacing()
    {
        var (entry, generation) = await CutAfterCheckpointAsync(withPreviousGeneration: true);
        _vectorRows.Keys.Should().Contain(id => !generation.Contains(id), "the cut run never reached the swap");

        await ResumeAsync(entry);

        _vectorRows.Keys.Should().BeEquivalentTo(generation);
        _keywordRows.Keys.Should().BeEquivalentTo(generation);
    }

    [Fact]
    public async Task ResumedRun_OfADocumentEditedSinceTheCut_WritesTheChunksTheStoreDoesNotHold()
    {
        var (entry, _) = await CutAfterCheckpointAsync(withPreviousGeneration: false);
        await File.WriteAllTextAsync(entry.SourcePath, Text("edited"), TestContext.Current.CancellationToken);

        await ResumeAsync(entry);

        _vectorRows.Values.Should().OnlyContain(c => c.Content.Contains("edited"));
        _vectorRows.Values.Select(c => c.ChunkIndex).Should().BeEquivalentTo(Enumerable.Range(0, _vectorRows.Count));
        _keywordRows.Keys.Should().BeEquivalentTo(_vectorRows.Keys);
    }

    [Fact]
    public async Task ResumedRun_OfADocumentWhosePassagesMoved_WritesTheirNewPositions()
    {
        // A chunk id names a passage, not its place: a passage pushed down by an insertion keeps its id, so a stored row
        // under that id is not yet the row this document needs.
        var (entry, generation) = await CutAfterCheckpointAsync(withPreviousGeneration: false);
        var inserted = string.Concat(Enumerable.Repeat("New opening. ", 20))[..200];
        await File.WriteAllTextAsync(entry.SourcePath, inserted + Text("current"), TestContext.Current.CancellationToken);

        await ResumeAsync(entry);

        _vectorRows.Keys.Should().Contain(generation.Take(LastCommitted + 1), "precondition: the passages themselves did not change");
        _vectorRows.Values.Select(c => c.ChunkIndex).Should().BeEquivalentTo(Enumerable.Range(0, _vectorRows.Count));
        _vectorRows.Values.Should().OnlyContain(c => c.TotalChunks == _vectorRows.Count);
        _keywordRows.Values.Select(c => c.ChunkIndex).Should().BeEquivalentTo(Enumerable.Range(0, _vectorRows.Count));
    }

    private static string Text(string word) =>
        string.Join(" ", Enumerable.Range(0, 40).Select(i => $"Section {i} {word} describes a separate procedure in detail."));

    /// <summary>
    /// The stores as a process killed between two chunks leaves them: the vector rows of the committed chunks, no keyword
    /// rows of this generation (they are written once, at the end), and whatever the previous generation had.
    /// </summary>
    private async Task<(VaultEntry Entry, IReadOnlyList<string> Generation)> CutAfterCheckpointAsync(bool withPreviousGeneration)
    {
        var ct = TestContext.Current.CancellationToken;
        var path = Path.Combine(_testDir, "handbook.txt");
        var entry = VaultEntry.Create(path, _vaultDir);
        List<DocumentChunk> vectorBefore = [], keywordBefore = [];
        if (withPreviousGeneration)
        {
            await File.WriteAllTextAsync(path, Text("previous"), ct);
            await _storage.InitializeEntryAsync(entry, ct);
            (await CreatePipeline().MemorizeAsync(entry, Options(-1), ct)).Success.Should().BeTrue();
            vectorBefore = [.. _vectorRows.Values];
            keywordBefore = [.. _keywordRows.Values];
        }

        await File.WriteAllTextAsync(path, Text("current"), ct);
        await _storage.InitializeEntryAsync(entry, ct);
        (await CreatePipeline().MemorizeAsync(entry, Options(-1), ct)).Success.Should().BeTrue();
        var generation = _vectorRows.Values.OrderBy(c => c.ChunkIndex).ToList();
        generation.Count.Should().BeGreaterThan(LastCommitted + 2);

        _vectorRows.Clear();
        _keywordRows.Clear();
        foreach (var row in vectorBefore.Concat(generation.Take(LastCommitted + 1)))
        {
            _vectorRows[row.Id] = row;
        }

        keywordBefore.ForEach(row => _keywordRows[row.Id] = row);
        _graphChunkIds.Clear();
        _embedded = 0;
        return (entry, generation.Select(c => c.Id).ToList());
    }

    private async Task ResumeAsync(VaultEntry entry) =>
        (await CreatePipeline().MemorizeAsync(entry, Options(LastCommitted), TestContext.Current.CancellationToken))
            .Success.Should().BeTrue();

    private static MemorizeOptions Options(int startFrom) => new()
    {
        MaxChunkSize = 200,
        StartFromChunkIndex = startFrom,
        CheckpointCallback = (_, _) => Task.CompletedTask,
    };

    private VaultPipeline CreatePipeline() =>
        new(
            _git,
            new ContentHasher(),
            _storage,
            NullLogger<VaultPipeline>.Instance,
            options: null,
            extractor: null,
            chunker: null,
            vectorStore: _vectorStore,
            embeddingService: _embedding,
            hybridSearch: null,
            graphRAGService: _graph,
            keywordSearchService: _keyword);
}
