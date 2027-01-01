using AwesomeAssertions;
using FluxFeed.Domain.Enums;
using FluxFeed.Extensions;
using FluxFeed.Interfaces;
using FluxFeed.Services;
using FluxIndex.Core.Application.Interfaces;
using FluxIndex.Core.Domain.Entities;
using FluxIndex.Core.Domain.ValueObjects;
using FluxIndex.Storage.SQLite;
using FluxIndex.Storage.SQLite.KeywordSearch;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Xunit;

namespace FluxFeed.Tests.Integration;

/// <summary>
/// What a search answers once a sync has noticed that files are gone, on the README stack with the default options (orphans
/// are not removed): their text takes no place among the results, and a file that comes back is found without embedding.
/// </summary>
public sealed class DeletedSourceSearchRealStackTests : IDisposable
{
    private const string Query = "the usual adult dosage of the harbor medicine";

    private readonly string _root = Path.Combine(Path.GetTempPath(), "fluxfeed-gone-" + Guid.NewGuid().ToString("N"));
    private readonly CountingEmbeddingService _embedder = new(new DeterministicEmbeddingService());

    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    private string Files => Path.Combine(_root, "files");

    public void Dispose()
    {
        Microsoft.Data.Sqlite.SqliteConnection.ClearAllPools();
        try { Directory.Delete(_root, recursive: true); } catch (IOException) { } catch (UnauthorizedAccessException) { }
    }

    [Theory]
    [InlineData(VaultSearchStrategy.Vector)]
    [InlineData(VaultSearchStrategy.Keyword)]
    [InlineData(VaultSearchStrategy.Hybrid)]
    public async Task Text_of_files_that_are_gone_takes_no_place_among_the_results(VaultSearchStrategy strategy)
    {
        await using var stack = await Stack.StartAsync(Path.Combine(_root, "stack"), _embedder);
        var vault = stack.Vault;
        // The files that go match the query best, so they would fill the results were they filtered afterwards.
        var gone = await MemorizeAsync(vault, 6, i => $"old-{i}.md", i => $"{Query} is {i} gram.");
        var kept = await MemorizeAsync(vault, 3, i => $"new-{i}.md", i => $"Harbor medicine leaflet {i}: dosage for an adult, storage and the ferry timetable.");
        await vault.AddWatchedFolderAsync(Files, ct: Ct);
        (await SourcesAsync(vault, strategy)).Should().OnlyContain(p => gone.Contains(p), "the control: they fill the results while they are there");
        gone.ForEach(File.Delete);

        (await vault.SyncAsync(Ct)).OrphansDetected.Should().Be(gone.Count);

        (await SourcesAsync(vault, strategy)).Should().BeEquivalentTo(kept);
        (await SourcesAsync(vault, strategy, includeDeleted: true)).Should().OnlyContain(p => gone.Contains(p));
    }

    [Fact]
    public async Task A_file_that_comes_back_is_found_again_without_embedding_even_after_a_restart()
    {
        var root = Path.Combine(_root, "stack");
        string file, text;
        await using (var stack = await Stack.StartAsync(root, _embedder))
        {
            file = (await MemorizeAsync(stack.Vault, 1, _ => "a.md", _ => Query + " is 1 gram."))[0];
            text = await File.ReadAllTextAsync(file, Ct);
            File.Delete(file);
            await stack.Vault.SyncAsync(Ct); // in no watched folder: the sync itself marks it
            (await SourcesAsync(stack.Vault, VaultSearchStrategy.Vector)).Should().BeEmpty();
        }

        await using var restarted = await Stack.StartAsync(root, _embedder);
        await File.WriteAllTextAsync(file, text, Ct);
        var before = _embedder.Calls;
        await restarted.Vault.SyncAsync(Ct);

        _embedder.Calls.Should().Be(before);
        (await SourcesAsync(restarted.Vault, VaultSearchStrategy.Vector)).Should().Equal(file);
    }

    [Fact]
    public async Task Similar_entries_leave_out_files_that_are_gone()
    {
        await using var stack = await Stack.StartAsync(Path.Combine(_root, "stack"), _embedder);
        var files = await MemorizeAsync(stack.Vault, 3, i => $"f-{i}.md", i => $"{Query} is {i} gram.");
        File.Delete(files[1]);
        await stack.Vault.SyncAsync(Ct);

        var similar = await stack.Vault.FindSimilarEntriesAsync(files[0], ct: Ct);
        var all = await stack.Vault.FindSimilarEntriesAsync(files[0], new VaultSimilarityOptions { IncludeDeletedSources = true }, Ct);

        similar.Select(s => s.Entry.SourcePath).Should().Equal(files[2]);
        all.Select(s => s.Entry.SourcePath).Should().BeEquivalentTo(files[1], files[2]);
    }

    private static async Task<List<string>> SourcesAsync(IVault vault, VaultSearchStrategy strategy, bool includeDeleted = false)
    {
        var result = await vault.SearchAsync(
            Query, new VaultSearchOptions { TopK = 3, SearchStrategy = strategy, IncludeDeletedSources = includeDeleted }, Ct);
        result.ExecutedStrategy.Should().Be(strategy);
        return result.Items.Select(i => i.SourcePath).ToList();
    }

    private async Task<List<string>> MemorizeAsync(IVault vault, int count, Func<int, string> name, Func<int, string> text)
    {
        Directory.CreateDirectory(Files);
        var paths = new List<string>();
        for (var i = 1; i <= count; i++)
        {
            var path = Path.Combine(Files, name(i));
            await File.WriteAllTextAsync(path, text(i), Ct);
            var entry = await vault.MemorizeAsync(path, waitForCompletion: true, Ct);
            entry.Stage.Should().Be(ProcessingStage.Memorized, entry.LastError);
            paths.Add(path);
        }
        return paths;
    }

    private sealed class Stack : IAsyncDisposable
    {
        private readonly ServiceProvider _provider;
        private readonly IReadOnlyList<IHostedService> _hosted;
        private readonly IServiceScope _scope;

        private Stack(ServiceProvider provider, IReadOnlyList<IHostedService> hosted, string vaultBasePath)
        {
            _provider = provider;
            _hosted = hosted;
            _scope = provider.CreateScope();
            VaultBasePath = vaultBasePath;
        }

        public string VaultBasePath { get; }
        public IVault Vault => _scope.ServiceProvider.GetRequiredService<IVault>();
        public IVectorStore VectorStore => _scope.ServiceProvider.GetRequiredService<IVectorStore>();
        public IKeywordSearchService KeywordIndex => _scope.ServiceProvider.GetRequiredService<IKeywordSearchService>();

        public static async Task<Stack> StartAsync(string root, IEmbeddingService embedder)
        {
            Directory.CreateDirectory(root);
            var vaultBasePath = Path.Combine(root, ".vault");
            var services = new ServiceCollection();
            services.AddLogging(b => b.SetMinimumLevel(LogLevel.Warning));
            services.AddSQLiteVecVectorStore(o =>
            {
                o.DatabasePath = Path.Combine(root, "fluxindex.db");
                o.VectorDimension = embedder.GetEmbeddingDimension();
                o.FallbackToInMemoryOnError = false;
            });
            services.AddSingleton(embedder);
            services.AddSQLiteKeywordSearch();
            services.AddFileVaultWithFluxIndex(o =>
            {
                o.VaultBasePath = vaultBasePath;
                o.EnableRealTimeWatch = false;
            });
            var provider = services.BuildServiceProvider();
            var hosted = provider.GetServices<IHostedService>().ToList();
            foreach (var service in hosted)
                await service.StartAsync(CancellationToken.None);
            return new Stack(provider, hosted, vaultBasePath);
        }

        public async ValueTask DisposeAsync()
        {
            using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(10));
            foreach (var service in _hosted)
                await service.StopAsync(cts.Token);
            _scope.Dispose();
            await _provider.DisposeAsync();
        }
    }

    /// <summary>Counts every embedding request, single or batched — what a move must not make.</summary>
    private sealed class CountingEmbeddingService(IEmbeddingService inner) : IEmbeddingService
    {
        private int _calls;

        public int Calls => Volatile.Read(ref _calls);

        public Task<float[]> GenerateEmbeddingAsync(string text, CancellationToken ct = default)
        {
            Interlocked.Increment(ref _calls);
            return inner.GenerateEmbeddingAsync(text, ct);
        }

        public Task<IEnumerable<float[]>> GenerateEmbeddingsBatchAsync(IEnumerable<string> texts, CancellationToken ct = default)
        {
            Interlocked.Increment(ref _calls);
            return inner.GenerateEmbeddingsBatchAsync(texts, ct);
        }

        public int GetEmbeddingDimension() => inner.GetEmbeddingDimension();
        public string GetModelName() => inner.GetModelName();
        public EmbeddingIdentity GetIdentity() => inner.GetIdentity();
    }
}
