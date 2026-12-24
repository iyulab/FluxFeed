using AwesomeAssertions;
using FluxIndex.Core.Application.Interfaces;
using FluxIndex.Core.Domain.Entities;
using FluxIndex.Core.Domain.ValueObjects;
using FluxFeed.Domain.Enums;
using FluxFeed.Interfaces;
using FluxFeed.Options;
using FluxFeed.Services;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging.Abstractions;
using NSubstitute;
using Xunit;
using MsOptions = Microsoft.Extensions.Options.Options;

namespace FluxFeed.Tests.Services;

/// <summary>
/// VaultFactory hands every tenant's VaultPipeline its optional processing services (IVectorStore,
/// IEmbeddingService, IHybridSearchService, IGraphRAGService, IKeywordSearchService, ...) from the
/// tenant's DI scope. It used to do so through a hand-built constructor call, and one of the five
/// then-optional services (IHybridSearchService) was found silently hardcoded to null while the
/// other four were wired; the pipeline is now assembled by the container (ActivatorUtilities), and
/// the last test in this suite pins that every optional constructor parameter arrives - whatever
/// gets added to the constructor later.
/// </summary>
public sealed class VaultFactoryTests : IDisposable
{
    private const string TenantId = "tenant-a";

    private readonly string _basePath;
    private readonly IGitService _git;
    private readonly IFileWatcherService _fileWatcher;
    private readonly IVectorStore _vectorStore;
    private readonly IEmbeddingService _embeddingService;

    public VaultFactoryTests()
    {
        _basePath = Path.Combine(Path.GetTempPath(), $"FileVaultFactory_{Guid.NewGuid():N}");
        Directory.CreateDirectory(_basePath);

        _git = Substitute.For<IGitService>();
        _git.CommitAsync(Arg.Any<string>(), Arg.Any<string>(), Arg.Any<CancellationToken>())
            .Returns("commit-hash");

        _fileWatcher = Substitute.For<IFileWatcherService>();
        _fileWatcher.GetAllWatchers().Returns([]);

        _vectorStore = Substitute.For<IVectorStore>();
        _vectorStore.StoreBatchAsync(Arg.Any<IEnumerable<DocumentChunk>>(), Arg.Any<CancellationToken>())
            .Returns(ci => Task.FromResult<IEnumerable<string>>(
                ((IEnumerable<DocumentChunk>)ci[0]).Select(_ => Guid.NewGuid().ToString()).ToList()));

        _embeddingService = Substitute.For<IEmbeddingService>();
        _embeddingService.GenerateEmbeddingsBatchAsync(Arg.Any<IEnumerable<string>>(), Arg.Any<CancellationToken>())
            .Returns(ci => Task.FromResult<IEnumerable<float[]>>(
                ((IEnumerable<string>)ci[0]).Select(_ => new[] { 0.1f, 0.2f, 0.3f }).ToList()));
        _embeddingService.GenerateEmbeddingAsync(Arg.Any<string>(), Arg.Any<CancellationToken>())
            .Returns(new[] { 0.1f, 0.2f, 0.3f });
        _embeddingService.GetIdentity()
            .Returns(new EmbeddingIdentity { Provider = "Test", Model = "test", Dimension = 3 });
    }

    public void Dispose()
    {
        try
        {
            if (Directory.Exists(_basePath))
                Directory.Delete(_basePath, recursive: true);
        }
        catch { /* ignore cleanup errors */ }
    }

    /// <summary>
    /// The factory resolves a vault's processing services from a scope of the container it was
    /// built in, so the shared services are registered here rather than handed to the constructor.
    /// Scope validation is on: a captive dependency would fail these tests, not hide in them.
    /// </summary>
    private static ServiceProvider BuildProvider(
        IVectorStore? vectorStore = null,
        IEmbeddingService? embeddingService = null,
        IHybridSearchService? hybridSearch = null,
        IGraphRAGService? graphRAGService = null,
        IKeywordSearchService? keywordSearchService = null)
    {
        var services = new ServiceCollection();
        if (vectorStore is not null) services.AddSingleton(vectorStore);
        if (embeddingService is not null) services.AddSingleton(embeddingService);
        if (hybridSearch is not null) services.AddSingleton(hybridSearch);
        if (graphRAGService is not null) services.AddSingleton(graphRAGService);
        if (keywordSearchService is not null) services.AddSingleton(keywordSearchService);
        return services.BuildServiceProvider(new ServiceProviderOptions { ValidateScopes = true });
    }

    private VaultFactory CreateFactory(
        IHybridSearchService? hybridSearch = null,
        IGraphRAGService? graphRAGService = null,
        IKeywordSearchService? keywordSearchService = null,
        bool backgroundProcessing = false) =>
        new(
            BuildProvider(_vectorStore, _embeddingService, hybridSearch, graphRAGService, keywordSearchService),
            NullLoggerFactory.Instance,
            MsOptions.Create(new FileVaultOptions { VaultBasePath = _basePath, EnableBackgroundProcessing = backgroundProcessing }),
            new ContentHasher(),
            _git,
            _fileWatcher);

    private async Task MemorizeThroughTenantAsync(VaultFactory factory)
    {
        var vault = factory.GetOrCreate(TenantId);
        var context = factory.GetContext(TenantId)!;

        var docDir = Path.Combine(_basePath, "sources");
        Directory.CreateDirectory(docDir);
        var docPath = Path.Combine(docDir, "doc.txt");
        await File.WriteAllTextAsync(docPath, "Alice works at Acme Corp. Bob manages the project in Seoul.");

        await vault.MemorizeAsync(docPath);
        _ = context; // context kept for callers that need VaultBasePath/Pipeline
    }

    [Fact]
    public void GetOrCreate_CarriesEverySettableOptionToTheTenant()
    {
        // VaultFactory clones the default options per tenant with a hand-maintained copy list; three
        // options added in 0.20.0 were missing from it and tenants silently fell back to defaults. Give
        // every settable property a non-default value and require it to arrive on the tenant, so a new
        // option cannot be forgotten without failing here. VaultBasePath/VaultId are the factory's own.
        var source = new FileVaultOptions { VaultBasePath = _basePath, EnableBackgroundProcessing = false };
        var skip = new[] { nameof(FileVaultOptions.VaultBasePath), nameof(FileVaultOptions.VaultId), nameof(FileVaultOptions.EnableBackgroundProcessing) };
        var scalar = typeof(FileVaultOptions).GetProperties()
            .Where(p => p.CanWrite && !skip.Contains(p.Name) && p.PropertyType != typeof(ChunkingDefaults) && p.PropertyType != typeof(ContextualEnrichmentDefaults))
            .ToList();
        foreach (var p in scalar)
            p.SetValue(source, Distinct(p.PropertyType, p.GetValue(source), p.Name));
        var chunkingProps = typeof(ChunkingDefaults).GetProperties().Where(p => p.CanWrite).ToList();
        foreach (var p in chunkingProps)
            p.SetValue(source.Chunking, Distinct(p.PropertyType, p.GetValue(source.Chunking), p.Name));
        var enrichmentProps = typeof(ContextualEnrichmentDefaults).GetProperties().Where(p => p.CanWrite).ToList();
        foreach (var p in enrichmentProps)
            p.SetValue(source.ContextualEnrichment, Distinct(p.PropertyType, p.GetValue(source.ContextualEnrichment), p.Name));

        using var factory = new VaultFactory(
            BuildProvider(_vectorStore, _embeddingService), NullLoggerFactory.Instance, MsOptions.Create(source),
            new ContentHasher(), _git, _fileWatcher);
        factory.GetOrCreate(TenantId);
        var tenant = factory.GetContext(TenantId)!.Options;

        foreach (var p in scalar)
            p.GetValue(tenant).Should().BeEquivalentTo(p.GetValue(source), because: $"{p.Name} must survive CloneOptions");
        foreach (var p in chunkingProps)
            p.GetValue(tenant.Chunking).Should().BeEquivalentTo(p.GetValue(source.Chunking), because: $"Chunking.{p.Name} must survive CloneOptions");
        foreach (var p in enrichmentProps)
            p.GetValue(tenant.ContextualEnrichment).Should().BeEquivalentTo(p.GetValue(source.ContextualEnrichment), because: $"ContextualEnrichment.{p.Name} must survive CloneOptions");
        tenant.ContextualEnrichment.Should().NotBeSameAs(source.ContextualEnrichment, "the tenant must get its own copy, not the shared defaults object");
    }

    private static object? Distinct(Type type, object? current, string name)
    {
        type = Nullable.GetUnderlyingType(type) ?? type;
        if (type == typeof(bool)) return !(current is true);
        if (type == typeof(int)) return (current is int i ? i : 0) + 7;
        if (type == typeof(long)) return (current is long l ? l : 0) + 7;
        if (type == typeof(double)) return (current is double d ? d : 0) + 0.5;
        if (type == typeof(string)) return "distinct-" + name;
        if (type == typeof(TimeSpan)) return (current is TimeSpan t ? t : TimeSpan.Zero) + TimeSpan.FromSeconds(11);
        if (type.IsEnum)
        {
            var values = Enum.GetValues(type).Cast<object>().ToList();
            return values.First(v => !Equals(v, current));
        }
        if (type == typeof(List<string>) || type == typeof(IList<string>) || type == typeof(IReadOnlyList<string>) || type == typeof(string[]))
            return type == typeof(string[]) ? new[] { "distinct-" + name } : new List<string> { "distinct-" + name };
        if (type == typeof(HashSet<string>)) return new HashSet<string>(StringComparer.OrdinalIgnoreCase) { ".distinct-" + name };
        if (type == typeof(Dictionary<string, string>)) return new Dictionary<string, string> { ["." + name] = "distinct" };
        if (type == typeof(FileFlux.Core.LlmRefineOptions))
            return new FileFlux.Core.LlmRefineOptions { Scope = FileFlux.Core.LlmRefineScope.Pages, MinNativeCoverage = 0.9 };
        if (type == typeof(FileFlux.Core.PageReadingOptions))
            return new FileFlux.Core.PageReadingOptions { SelectPages = q => !q.HasTextLayer, Dpi = 200 };
        if (type == typeof(FileFlux.Core.PageRenderingOptions))
            return new FileFlux.Core.PageRenderingOptions { SelectPages = q => q.FillOperators > 20, Dpi = 120 };
        if (type == typeof(Func<VaultImage, bool>))
            return new Func<VaultImage, bool>(image => image.Width > 7);
        if (type == typeof(FileFlux.Core.SlideRenderingOptions))
            return new FileFlux.Core.SlideRenderingOptions { SelectSlides = FileFlux.Core.SlideRenderingOptions.DrawnSlides, Dpi = 120 };
        throw new InvalidOperationException($"No distinct value generator for {name} ({type.Name}) - extend the test when FileVaultOptions grows a new kind of property");
    }

    [Fact]
    public async Task GetOrCreate_BackgroundProcessingOn_TenantQueueHasItsOwnWorker_MemorizeCompletes()
    {
        // Default options keep background processing on. The hosted VaultBackgroundService only
        // consumes the container queue, so a tenant queue needs the worker the factory now starts -
        // before this, the job sat Queued forever and waitForCompletion hung (or, since 0.20.0, threw).
        await using var factory = CreateFactory(backgroundProcessing: true);
        var vault = factory.GetOrCreate(TenantId);
        var context = factory.GetContext(TenantId)!;
        context.Worker.Should().NotBeNull();

        var docDir = Path.Combine(_basePath, "sources");
        Directory.CreateDirectory(docDir);
        var docPath = Path.Combine(docDir, "background.txt");
        await File.WriteAllTextAsync(docPath, "Tenant queues are consumed by a worker the factory owns.", TestContext.Current.CancellationToken);

        var entry = await vault.MemorizeAsync(docPath, waitForCompletion: true, TestContext.Current.CancellationToken);

        entry.Stage.Should().Be(ProcessingStage.Memorized);
        await _vectorStore.Received(1).StoreBatchAsync(Arg.Is<IEnumerable<DocumentChunk>>(c => c.Any()), Arg.Any<CancellationToken>());

        await factory.DisposeAsync(TenantId);
        factory.GetContext(TenantId).Should().BeNull();
    }

    [Fact]
    public async Task GetOrCreate_ThreadsVectorStoreAndEmbeddingService_TenantChunksAreStored()
    {
        using var factory = CreateFactory();

        await MemorizeThroughTenantAsync(factory);

        await _vectorStore.Received(1).StoreBatchAsync(
            Arg.Is<IEnumerable<DocumentChunk>>(c => c.Any()),
            Arg.Any<CancellationToken>());
    }

    [Fact]
    public void GetOrCreate_SuppliesEveryOptionalPipelineDependencyFromTheScope()
    {
        // Structural: derived from the constructor rather than from a list kept here, so a
        // parameter added to VaultPipeline is covered the moment it exists. A hand-built call in
        // the factory would leave the new parameter at its default and this test red.
        var optionalParameters = typeof(VaultPipeline).GetConstructors().Single().GetParameters()
            // IOptions<FileVaultOptions> is optional too, but it is the tenant's options, handed in by
            // the factory rather than resolved from the scope; the processing services are the rest.
            .Where(p => p.HasDefaultValue && p.ParameterType.IsInterface
                        && !(p.ParameterType.IsGenericType
                             && p.ParameterType.GetGenericTypeDefinition() == typeof(Microsoft.Extensions.Options.IOptions<>)))
            .ToList();
        optionalParameters.Should().HaveCountGreaterThan(5, "the pipeline takes several optional services");

        var services = new ServiceCollection();
        var substitutes = new Dictionary<Type, object>();
        foreach (var parameter in optionalParameters)
        {
            var substitute = Substitute.For([parameter.ParameterType], []);
            substitutes[parameter.ParameterType] = substitute;
            services.AddSingleton(parameter.ParameterType, substitute);
        }
        ((IEmbeddingService)substitutes[typeof(IEmbeddingService)]).GetIdentity()
            .Returns(new EmbeddingIdentity { Provider = "Test", Model = "test", Dimension = 3 });
        using var provider = services.BuildServiceProvider(new ServiceProviderOptions { ValidateScopes = true });
        using var factory = new VaultFactory(
            provider,
            NullLoggerFactory.Instance,
            MsOptions.Create(new FileVaultOptions { VaultBasePath = _basePath, EnableBackgroundProcessing = false }),
            new ContentHasher(),
            _git,
            _fileWatcher);

        factory.GetOrCreate(TenantId);
        var pipeline = (VaultPipeline)factory.GetContext(TenantId)!.Pipeline;

        foreach (var parameter in optionalParameters)
        {
            var field = typeof(VaultPipeline)
                .GetFields(System.Reflection.BindingFlags.NonPublic | System.Reflection.BindingFlags.Instance)
                .Where(f => f.FieldType == parameter.ParameterType)
                .ToList();
            field.Should().ContainSingle($"the pipeline keeps its {parameter.ParameterType.Name} in exactly one field");
            field[0].GetValue(pipeline).Should().BeSameAs(substitutes[parameter.ParameterType],
                $"the {parameter.ParameterType.Name} registered in the tenant scope must reach the pipeline");
        }
    }

    [Fact]
    public void GetOrCreate_ThreadsGraphRAGService_PipelineReportsSupport()
    {
        var graph = Substitute.For<IGraphRAGService>();
        using var factory = CreateFactory(graphRAGService: graph);

        factory.GetOrCreate(TenantId);
        var pipeline = (VaultPipeline)factory.GetContext(TenantId)!.Pipeline;

        pipeline.SupportsGraphRAG.Should().BeTrue();
    }

    [Fact]
    public void GetOrCreate_WithoutGraphRAGService_PipelineReportsNoSupport()
    {
        using var factory = CreateFactory();

        factory.GetOrCreate(TenantId);
        var pipeline = (VaultPipeline)factory.GetContext(TenantId)!.Pipeline;

        pipeline.SupportsGraphRAG.Should().BeFalse();
    }

    [Fact]
    public void GetOrCreate_ThreadsKeywordSearchService_PipelineReportsSupport()
    {
        var keyword = Substitute.For<IKeywordSearchService>();
        using var factory = CreateFactory(keywordSearchService: keyword);

        factory.GetOrCreate(TenantId);
        var pipeline = (VaultPipeline)factory.GetContext(TenantId)!.Pipeline;

        pipeline.SupportsKeywordIndex.Should().BeTrue();
    }

    [Fact]
    public void GetOrCreate_WithoutKeywordSearchService_PipelineReportsNoSupport()
    {
        using var factory = CreateFactory();

        factory.GetOrCreate(TenantId);
        var pipeline = (VaultPipeline)factory.GetContext(TenantId)!.Pipeline;

        pipeline.SupportsKeywordIndex.Should().BeFalse();
    }

    [Fact]
    public async Task GetOrCreate_ThreadsHybridSearchService_UsedForHybridSearchStrategy()
    {
        // Regression guard: hybridSearch used to be hardcoded to null in
        // VaultFactory's constructor call, so a tenant-scoped vault could never reach this path no
        // matter what was registered in DI.
        var hybrid = Substitute.For<IHybridSearchService>();
        hybrid.SearchAsync(Arg.Any<string>(), Arg.Any<FluxIndex.Core.Domain.Models.HybridSearchOptions>(),
                Arg.Any<CancellationToken>())
            .Returns(new FluxIndex.Core.Domain.Models.HybridSearchResponse { Results = [] });
        using var factory = CreateFactory(hybridSearch: hybrid);

        factory.GetOrCreate(TenantId);
        var pipeline = (VaultPipeline)factory.GetContext(TenantId)!.Pipeline;
        await pipeline.SearchAsync("query", strategy: VaultSearchStrategy.Hybrid, ct: TestContext.Current.CancellationToken);

        await hybrid.Received(1).SearchAsync(
            "query", Arg.Any<FluxIndex.Core.Domain.Models.HybridSearchOptions>(), Arg.Any<CancellationToken>());
    }

    [Fact]
    public async Task GetOrCreate_WithoutAnyOptionalSharedServices_StillCreatesUsableVault()
    {
        using var factory = new VaultFactory(
            BuildProvider(),
            NullLoggerFactory.Instance,
            MsOptions.Create(new FileVaultOptions { VaultBasePath = _basePath }),
            new ContentHasher(),
            _git,
            _fileWatcher);

        var vault = factory.GetOrCreate(TenantId);
        var status = await vault.StatusAsync(TestContext.Current.CancellationToken);

        status.Should().NotBeNull();
    }
}
