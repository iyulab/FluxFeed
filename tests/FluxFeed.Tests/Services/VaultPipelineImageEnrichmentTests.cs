using AwesomeAssertions;
using FluxIndex.Core.Application.Interfaces;
using FluxIndex.Core.Domain.Entities;
using FluxIndex.Core.Domain.ValueObjects;
using FluxFeed.Domain.Entities;
using FluxFeed.Domain.Enums;
using FluxFeed.Interfaces;
using FluxFeed.Options;
using FluxFeed.Services;
using Microsoft.Extensions.Logging.Abstractions;
using NSubstitute;
using Xunit;
using MsOptions = Microsoft.Extensions.Options.Options;

namespace FluxFeed.Tests.Services;

/// <summary>
/// Pins the extracted-image enrichment contract: the consumer supplies only a describer, and the
/// pipeline owns when it is called, what is retried, and how a description reaches the index —
/// as its own chunk carrying image provenance in metadata, never as a marker in body text.
/// </summary>
public class VaultPipelineImageEnrichmentTests : IDisposable
{
    private readonly string _testDir;
    private readonly string _vaultDir;
    private readonly VaultStorageService _storage;
    private readonly IGitService _git;
    private readonly CapturingVectorStore _capture = new();
    private readonly IVectorStore _vectorStore;

    public VaultPipelineImageEnrichmentTests()
    {
        _testDir = Path.Combine(Path.GetTempPath(), $"VaultImg_{Guid.NewGuid():N}");
        _vaultDir = Path.Combine(_testDir, ".vault");
        Directory.CreateDirectory(_vaultDir);

        _git = Substitute.For<IGitService>();
        _git.InitAsync(Arg.Any<string>(), Arg.Any<CancellationToken>()).Returns(Task.CompletedTask);
        _git.CommitAsync(Arg.Any<string>(), Arg.Any<string>(), Arg.Any<CancellationToken>()).Returns("commit");

        _vectorStore = _capture.Build();

        _storage = new VaultStorageService(
            NullLogger<VaultStorageService>.Instance,
            _git,
            MsOptions.Create(new FileVaultOptions { VaultBasePath = _vaultDir }));
    }

    public void Dispose()
    {
        GC.SuppressFinalize(this);
        if (Directory.Exists(_testDir))
        {
            try { Directory.Delete(_testDir, recursive: true); } catch (IOException) { }
        }
    }

    // === Fixtures ===

    private sealed class StubExtractor(ExtractionResult result) : IExtractor
    {
        public Task<ExtractionResult> ExtractAsync(string sourcePath, ExtractionSettings? settings = null, CancellationToken ct = default)
            => Task.FromResult(result);

        public FluxFeed.Domain.ValueObjects.ExtractionIdentity? Identity => null;
    }

    /// <summary>Records every call so idempotence and retry can be asserted per image.</summary>
    private sealed class RecordingEnricher(Func<VaultImageDescriptionRequest, VaultImageDescription?> describe) : IVaultImageEnricher
    {
        public List<string> Calls { get; } = [];
        public List<VaultImageDescriptionRequest> Requests { get; } = [];

        public Task<VaultImageDescription?> DescribeAsync(VaultImageDescriptionRequest request, CancellationToken ct = default)
        {
            Calls.Add(request.Image.Id);
            Requests.Add(request);
            return Task.FromResult(describe(request));
        }
    }

    /// <summary>Captures everything the pipeline stores so chunk metadata can be asserted.</summary>
    private sealed class CapturingVectorStore
    {
        public List<DocumentChunk> Chunks { get; } = [];

        public IVectorStore Build()
        {
            var store = Substitute.For<IVectorStore>();

            store.StoreBatchAsync(Arg.Any<IEnumerable<DocumentChunk>>(), Arg.Any<CancellationToken>())
                .Returns(call =>
                {
                    var batch = ((IEnumerable<DocumentChunk>)call[0]).ToList();
                    Chunks.AddRange(batch);
                    return Task.FromResult<IEnumerable<string>>(batch.Select(c => c.Id.ToString()).ToList());
                });

            store.DeleteByDocumentIdAsync(Arg.Any<string>(), Arg.Any<CancellationToken>())
                .Returns(call =>
                {
                    Chunks.RemoveAll(c => c.DocumentId == (string)call[0]);
                    return Task.FromResult(true);
                });

            return store;
        }
    }

    private static IEmbeddingService CreateEmbeddingService()
    {
        var embedder = Substitute.For<IEmbeddingService>();
        embedder.GenerateEmbeddingAsync(Arg.Any<string>(), Arg.Any<CancellationToken>())
            .Returns(Task.FromResult(new[] { 0.1f, 0.2f, 0.3f }));
        embedder.GenerateEmbeddingsBatchAsync(Arg.Any<IEnumerable<string>>(), Arg.Any<CancellationToken>())
            .Returns(call => Task.FromResult(
                ((IEnumerable<string>)call[0]).Select(_ => new[] { 0.1f, 0.2f, 0.3f })));
        embedder.GetIdentity().Returns(new EmbeddingIdentity
        {
            Provider = "Test",
            Model = "test-embed",
            Dimension = 3
        });
        return embedder;
    }

    private VaultPipeline CreatePipeline(
        ExtractionResult extraction, IVaultImageEnricher? enricher, int? maxImageEnrichmentAttempts = null,
        IReadOnlyList<string>? enricherContentTypes = null, Func<VaultImage, bool>? select = null, bool defer = false,
        IExtractor? extractor = null) => new(
        _git,
        new ContentHasher(),
        _storage,
        NullLogger<VaultPipeline>.Instance,
        options: MsOptions.Create(new FileVaultOptions
        {
            VaultBasePath = _vaultDir,
            MaxImageEnrichmentAttempts = maxImageEnrichmentAttempts ?? new FileVaultOptions().MaxImageEnrichmentAttempts,
            ImageEnrichmentContentTypes = enricherContentTypes,
            SelectImagesForEnrichment = select,
            DeferEnrichment = defer
        }),
        extractor: extractor ?? new StubExtractor(extraction),
        vectorStore: _vectorStore,
        embeddingService: CreateEmbeddingService(),
        imageEnricher: enricher);

    private VaultEntry CreateEntry(string name)
    {
        var path = Path.Combine(_testDir, name);
        File.WriteAllText(path, "source bytes");
        return VaultEntry.Create(path, _vaultDir);
    }

    private static ImageArtifact Image(string id, string? altText = null, int? page = null) => new()
    {
        Id = id,
        Data = [1, 2, 3, 4],
        ContentType = "image/png",
        AltText = altText,
        PageNumber = page
    };

    // === Tests ===

    private static ImageArtifact Sized(string id, int width, int height, string contentType = "image/png") => new()
    {
        Id = id, Data = [1, 2, 3, 4], ContentType = contentType, Width = width, Height = height
    };

    [Fact]
    public async Task AnImageTheSelectionRejects_IsNeitherOfferedNorFailedNorPending_AndTheManifestSaysSo()
    {
        var entry = CreateEntry("selection.pdf");
        var enricher = new RecordingEnricher(_ => "A chart.");
        List<VaultImage> asked = [];
        var pipeline = CreatePipeline(
            new ExtractionResult { Content = "Body text.", Images = [Sized("chart", 800, 600), Sized("logo", 40, 40, "image/x-emf")] },
            enricher, enricherContentTypes: ["image/png"], select: image => { asked.Add(image); return image.Width >= 200; });

        await pipeline.MemorizeAsync(entry, ct: TestContext.Current.CancellationToken);

        enricher.Calls.Should().Equal("chart");
        asked.Should().OnlyContain(i => i.Size == 4);
        var manifest = await _storage.GetImageManifestAsync(entry, TestContext.Current.CancellationToken);
        var logo = manifest.Single(i => i.Id == "logo");
        logo.NotSelected.Should().BeTrue();
        logo.LastEnrichmentFailure.Should().BeNull("an image left out on purpose is not a failure, whatever its type");
        (logo.Width, logo.Height).Should().Be((40, 40));
        manifest.Single(i => i.Id == "chart").NotSelected.Should().BeFalse();
        (await File.ReadAllTextAsync(entry.ImagesManifestPath, TestContext.Current.CancellationToken))
            .Split("notSelected", StringSplitOptions.None).Should().HaveCount(2, "only the rejected image carries the mark");
    }

    [Fact]
    public async Task AWiderSelection_OffersWhatAnEarlierOneRejected_AndKeepsTheDescriptions()
    {
        var entry = CreateEntry("widened.pdf");
        var extraction = new ExtractionResult { Content = "Body text.", Images = [Sized("chart", 800, 600), Sized("icon", 40, 40)] };
        await CreatePipeline(extraction, new RecordingEnricher(_ => "First."), select: i => i.Width >= 200)
            .MemorizeAsync(entry, ct: TestContext.Current.CancellationToken);

        var second = new RecordingEnricher(_ => "Second.");
        await CreatePipeline(extraction, second, select: i => i.Width < 200).RefreshAsync(entry, ct: TestContext.Current.CancellationToken);

        second.Calls.Should().Equal("icon");
        var manifest = await _storage.GetImageManifestAsync(entry, TestContext.Current.CancellationToken);
        manifest.Single(i => i.Id == "chart").Description.Should().Be("First.", "a narrower selection does not take a description away");
        manifest.Should().OnlyContain(i => !i.NotSelected);
    }

    [Fact]
    public async Task AnImageWithNothingToDescribe_IsSettled_WithoutAFailure_AndNotOfferedAgain()
    {
        var entry = CreateEntry("nothing.pdf");
        var extraction = new ExtractionResult { Content = "Body text.", Images = [Sized("chart", 800, 600), Sized("gradient", 900, 80)] };
        await CreatePipeline(extraction, new RecordingEnricher(r => r.Image.Id == "gradient" ? throw new InvalidOperationException("busy") : "A chart."))
            .MemorizeAsync(entry, ct: TestContext.Current.CancellationToken);

        var second = new RecordingEnricher(_ => VaultImageDescription.NothingToDescribe);
        await CreatePipeline(extraction, second).MemorizeAsync(entry, ct: TestContext.Current.CancellationToken);
        var third = new RecordingEnricher(_ => "Never.");
        await CreatePipeline(extraction, third).MemorizeAsync(entry, ct: TestContext.Current.CancellationToken); // extracts again
        await CreatePipeline(extraction, third).RefreshAsync(entry, ct: TestContext.Current.CancellationToken);

        second.Calls.Should().Equal("gradient");
        third.Calls.Should().BeEmpty();
        entry.PendingEnrichment.Should().NotHaveFlag(EnrichmentStages.ImageDescriptions);
        var manifest = await _storage.GetImageManifestAsync(entry, TestContext.Current.CancellationToken);
        var gradient = manifest.Single(i => i.Id == "gradient");
        gradient.NothingToDescribe.Should().BeTrue();
        gradient.IsDescribed.Should().BeFalse();
        gradient.LastEnrichmentFailure.Should().BeNull("the earlier failure is settled by the answer");
        manifest.Single(i => i.Id == "chart").NothingToDescribe.Should().BeFalse();
    }

    [Fact]
    public async Task AChangedImage_IsAskedAboutAgain_AfterNothingToDescribe()
    {
        var entry = CreateEntry("nothing-changed.pdf");
        await CreatePipeline(new ExtractionResult { Content = "Body text.", Images = [Sized("fig", 900, 80)] },
                new RecordingEnricher(_ => VaultImageDescription.NothingToDescribe))
            .MemorizeAsync(entry, ct: TestContext.Current.CancellationToken);

        var changed = new ImageArtifact { Id = "fig", Data = [9, 9, 9], ContentType = "image/png", Width = 900, Height = 80 };
        var second = new RecordingEnricher(_ => "A chart now.");
        await CreatePipeline(new ExtractionResult { Content = "Body text.", Images = [changed] }, second)
            .MemorizeAsync(entry, ct: TestContext.Current.CancellationToken);

        second.Calls.Should().Equal("fig");
        var image = (await _storage.GetImageManifestAsync(entry, TestContext.Current.CancellationToken)).Single();
        image.Description.Should().Be("A chart now.");
        image.NothingToDescribe.Should().BeFalse();
    }

    [Fact]
    public async Task AnEmptyDescription_IsAFailedAttempt_NotNothingToDescribe()
    {
        var entry = CreateEntry("blank.pdf");
        await CreatePipeline(new ExtractionResult { Content = "Body text.", Images = [Sized("fig", 900, 80)] }, new RecordingEnricher(_ => ""))
            .MemorizeAsync(entry, ct: TestContext.Current.CancellationToken);

        var image = (await _storage.GetImageManifestAsync(entry, TestContext.Current.CancellationToken)).Single();
        image.NothingToDescribe.Should().BeFalse();
        image.LastEnrichmentFailure!.AttemptCount.Should().Be(1);
    }

    [Fact]
    public async Task ADeferringVault_IsNotLeftPending_ByImagesTheSelectionRejects()
    {
        var entry = CreateEntry("deferred-selection.pdf");
        var pipeline = CreatePipeline(
            new ExtractionResult { Content = "Body text.", Images = [Sized("logo", 40, 40)] },
            new RecordingEnricher(_ => "Never."), select: i => i.Width >= 200, defer: true);

        await pipeline.MemorizeAsync(entry, ct: TestContext.Current.CancellationToken);

        entry.PendingEnrichment.Should().NotHaveFlag(EnrichmentStages.ImageDescriptions);
        (await _storage.GetImageManifestAsync(entry, TestContext.Current.CancellationToken)).Single().NotSelected
            .Should().BeTrue("the record says why the image has no description");
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task TheExtractorDescribesImages_OnlyWhenTheVaultHasNoEnricherOfItsOwn(bool enricher)
    {
        var entry = CreateEntry($"once-{enricher}.pdf");
        var extractor = Substitute.For<IExtractor>();
        extractor.ExtractAsync(Arg.Any<string>(), Arg.Any<ExtractionSettings?>(), Arg.Any<CancellationToken>())
            .Returns(new ExtractionResult { Content = "Body text." });

        await CreatePipeline(new ExtractionResult(), enricher ? new RecordingEnricher(_ => "x") : null, extractor: extractor)
            .MemorizeAsync(entry, ct: TestContext.Current.CancellationToken);

        await extractor.Received(1).ExtractAsync(
            Arg.Any<string>(), Arg.Is<ExtractionSettings?>(s => s!.DescribeImages == !enricher), Arg.Any<CancellationToken>());
    }

    [Fact]
    public async Task MemorizeAsync_ImageOnlyDocument_IndexesDescriptionsAsChunks()
    {
        // A scanned/figure-only document has no text layer — before enrichment it memorized as
        // 0 chunks. Its images ARE its content, so a described image must be indexed.
        var entry = CreateEntry("figures.pdf");
        var enricher = new RecordingEnricher(_ => "Monthly revenue trend chart, peaking in March.");
        var pipeline = CreatePipeline(
            new ExtractionResult { Content = string.Empty, Images = [Image("img_000")] },
            enricher);

        var result = await pipeline.MemorizeAsync(entry, ct: TestContext.Current.CancellationToken);

        result.Success.Should().BeTrue();
        result.ChunkCount.Should().Be(1);

        var chunk = _capture.Chunks.Should().ContainSingle().Subject;
        chunk.Content.Should().Be("Monthly revenue trend chart, peaking in March.");
        chunk.Metadata!["chunk_kind"].Should().Be(VaultPipeline.ImageDescriptionChunkKind);
        chunk.Metadata["image_id"].Should().Be("img_000");
        chunk.Metadata["image_file"].Should().Be("img_000.png");
        // Standard provenance still applies.
        chunk.Metadata["file_name"].Should().Be("figures.pdf");
    }

    // The capturing store appends every write (a re-memorize stores the same chunk id again), so the newest write is
    // the image's current chunk.
    private DocumentChunk ImageChunk(string imageId) =>
        _capture.Chunks.Last(c => c.Metadata != null && Equals(c.Metadata.GetValueOrDefault("image_id"), imageId));

    [Fact]
    public async Task MemorizeAsync_AnImageReadAsItsPage_IsNotDescribedAgain()
    {
        // A scanned page whose text came from a read of the rendered page: its scan image is that page, so describing it
        // would index the page twice. It is stored, not offered, and is not pending; its sibling still is described.
        var entry = CreateEntry("scan.pdf");
        var enricher = new RecordingEnricher(r => $"Figure {r.Image.Id}.");
        var pipeline = CreatePipeline(
            new ExtractionResult
            {
                Content = "Text read from the scanned page.",
                Images = [new ImageArtifact { Id = "page1_scan", Data = [1, 2, 3, 4], ContentType = "image/png", PageNumber = 1, ReadAsPage = true }, Image("page2_chart", page: 2)],
            },
            enricher);

        await pipeline.MemorizeAsync(entry, ct: TestContext.Current.CancellationToken);

        enricher.Calls.Should().Equal("page2_chart");
        var manifest = await _storage.GetImageManifestAsync(entry, TestContext.Current.CancellationToken);
        manifest.Single(i => i.Id == "page1_scan").ReadAsPage.Should().BeTrue();
        manifest.Single(i => i.Id == "page1_scan").LastEnrichmentFailure.Should().BeNull("skipping it is not a failure");
    }

    [Fact]
    public async Task MemorizeAsync_ImageWithAPage_ChunkCarriesThePageKeysTextChunksUse()
    {
        // A text chunk says where it sits with pageNumber / ff_start_page / ff_end_page; an image chunk from the same
        // page must say the same, or every image reads as "page unknown" in a citation or a page-scoped evaluation.
        var entry = CreateEntry("figures.pdf");
        var pipeline = CreatePipeline(
            new ExtractionResult
            {
                Content = string.Empty,
                Images = [Image("page7_Im1", page: 7), Image("img_x")],
            },
            new RecordingEnricher(r => $"Figure {r.Image.Id}."));

        await pipeline.MemorizeAsync(entry, ct: TestContext.Current.CancellationToken);

        var paged = ImageChunk("page7_Im1").Metadata!;
        paged[VaultPipeline.PageNumberMetadataKey].Should().Be(7);
        paged[VaultPipeline.StartPageMetadataKey].Should().Be(7);
        paged[VaultPipeline.EndPageMetadataKey].Should().Be(7);
        ImageChunk("img_x").Metadata.Should().NotContainKey(VaultPipeline.PageNumberMetadataKey, "no page is reported, none is invented");
        (await _storage.GetImageManifestAsync(entry, TestContext.Current.CancellationToken))
            .Single(i => i.Id == "page7_Im1").PageNumber.Should().Be(7);
    }

    [Fact]
    public async Task MemorizeAsync_ImageOnSeveralSlides_ListsEverySlide_AndKeepsTheFirstInThePageKeys()
    {
        // A picture a deck reuses on slides 1 and 4 is one image with one description. The page keys name the first slide,
        // as for any image; pageNumbers lists both, so a citation can attribute the description to each slide.
        var entry = CreateEntry("deck.pptx");
        var pipeline = CreatePipeline(
            new ExtractionResult
            {
                Content = "Slides.",
                Images =
                [
                    new ImageArtifact { Id = "image1.png", Data = [1, 2, 3, 4], ContentType = "image/png", PageNumber = 1, PageNumbers = [1, 4] },
                    new ImageArtifact { Id = "image2.png", Data = [5, 6, 7, 8], ContentType = "image/png", PageNumber = 2, PageNumbers = [2] },
                ],
            },
            new RecordingEnricher(r => $"Figure {r.Image.Id}."));

        await pipeline.MemorizeAsync(entry, ct: TestContext.Current.CancellationToken);

        var reused = ImageChunk("image1.png").Metadata!;
        reused[VaultPipeline.PageNumberMetadataKey].Should().Be(1);
        reused[VaultPipeline.EndPageMetadataKey].Should().Be(1);
        reused[VaultPipeline.PageNumbersMetadataKey].Should().Be("1,4");
        ImageChunk("image2.png").Metadata.Should().NotContainKey(VaultPipeline.PageNumbersMetadataKey, "a single page needs no list");

        var manifest = await _storage.GetImageManifestAsync(entry, TestContext.Current.CancellationToken);
        manifest.Single(i => i.Id == "image1.png").PageNumbers.Should().Equal(1, 4);
        manifest.Single(i => i.Id == "image2.png").PageNumbers.Should().Equal(2);
        var manifestJson = await File.ReadAllTextAsync(Directory.GetFiles(entry.EntryPath, "*.json", SearchOption.AllDirectories)
            .Single(f => File.ReadAllText(f).Contains("image2.png", StringComparison.Ordinal)), TestContext.Current.CancellationToken);
        manifestJson.Split("pageNumbers").Length.Should().Be(2, "only the image on several pages writes the list");
    }

    [Fact]
    public async Task ReMemorize_AfterAnUpgrade_GainsThePage_WithoutDescribingTheImageAgain()
    {
        // An entry memorized before pages were recorded: re-extraction records the page and the description is
        // carried forward (the image bytes are unchanged), so the enricher - a vision model - is not called again.
        var entry = CreateEntry("figures.pdf");
        var enricher = new RecordingEnricher(_ => "A chart.");
        await CreatePipeline(new ExtractionResult { Content = "Body.", Images = [Image("page3_Im1")] }, enricher)
            .MemorizeAsync(entry, ct: TestContext.Current.CancellationToken);
        ImageChunk("page3_Im1").Metadata.Should().NotContainKey(VaultPipeline.PageNumberMetadataKey);

        await CreatePipeline(new ExtractionResult { Content = "Body.", Images = [Image("page3_Im1", page: 3)] }, enricher)
            .MemorizeAsync(entry, ct: TestContext.Current.CancellationToken);

        ImageChunk("page3_Im1").Metadata![VaultPipeline.PageNumberMetadataKey].Should().Be(3);
        enricher.Calls.Should().ContainSingle("the second memorize carried the description forward");
    }

    [Fact]
    public async Task Refresh_DoesNotReExtract_SoAnOldManifestStaysWithoutPages()
    {
        // The page comes from extraction. Refresh re-chunks what the vault already holds, so an entry memorized before
        // pages were recorded needs a memorize, not a refresh, to gain them.
        var entry = CreateEntry("figures.pdf");
        var enricher = new RecordingEnricher(_ => "A chart.");
        await CreatePipeline(new ExtractionResult { Content = "Body.", Images = [Image("page3_Im1")] }, enricher)
            .MemorizeAsync(entry, ct: TestContext.Current.CancellationToken);

        await CreatePipeline(new ExtractionResult { Content = "Body.", Images = [Image("page3_Im1", page: 3)] }, enricher)
            .RefreshAsync(entry, ct: TestContext.Current.CancellationToken);

        ImageChunk("page3_Im1").Metadata.Should().NotContainKey(VaultPipeline.PageNumberMetadataKey);
    }

    [Fact]
    public async Task MemorizeAsync_TextDocumentWithImage_AppendsImageChunkWithoutTouchingBodyText()
    {
        // The provenance lives in metadata, so nothing has to be injected into — and later stripped
        // out of — the text a user actually reads.
        var entry = CreateEntry("report.docx");
        var pipeline = CreatePipeline(
            new ExtractionResult { Content = "Quarterly report body.", Images = [Image("img_000")] },
            new RecordingEnricher(_ => "Bar chart of quarterly sales."));

        var result = await pipeline.MemorizeAsync(entry, ct: TestContext.Current.CancellationToken);

        result.ChunkCount.Should().Be(2);
        _capture.Chunks[0].Content.Should().Be("Quarterly report body.");
        _capture.Chunks[0].Metadata.Should().NotContainKey("image_id");
        _capture.Chunks[1].Metadata!["image_id"].Should().Be("img_000");

        var refined = await File.ReadAllTextAsync(entry.RefinedMdPath, TestContext.Current.CancellationToken);
        refined.Should().Be("Quarterly report body.");
        refined.Should().NotContain("img_000");
    }

    [Fact]
    public async Task MemorizeAsync_WithoutEnricher_BehavesExactlyAsBefore()
    {
        // Backward compatibility: an existing consumer that registers no enricher sees images
        // stored as always, no image chunks, and an image-only document still memorizes as empty.
        var entry = CreateEntry("report.docx");
        var pipeline = CreatePipeline(
            new ExtractionResult { Content = "Quarterly report body.", Images = [Image("img_000")] },
            enricher: null);

        var result = await pipeline.MemorizeAsync(entry, ct: TestContext.Current.CancellationToken);

        result.ChunkCount.Should().Be(1);
        _capture.Chunks.Should().ContainSingle();
        _capture.Chunks[0].Metadata.Should().NotContainKey("image_id");
        (await _storage.GetImageManifestAsync(entry, TestContext.Current.CancellationToken)).Should().ContainSingle()
            .Which.IsDescribed.Should().BeFalse();
    }

    [Fact]
    public async Task MemorizeAsync_ImageOnlyDocumentWithoutEnricher_StillMemorizesAsEmpty()
    {
        var entry = CreateEntry("scan.pdf");
        var pipeline = CreatePipeline(
            new ExtractionResult { Content = string.Empty, Images = [Image("img_000")] },
            enricher: null);

        var result = await pipeline.MemorizeAsync(entry, ct: TestContext.Current.CancellationToken);

        result.Success.Should().BeTrue();
        result.ChunkCount.Should().Be(0);
        _capture.Chunks.Should().BeEmpty();
    }

    [Fact]
    public async Task MemorizeAsync_ImageTheEnricherCannotRead_IsNotOffered_AndSaysWhy()
    {
        // A vision model reads PNG/JPEG/WebP; a TIFF or EMF sent to it fails on every retry. Declared types let the
        // pipeline skip the call and record a reason that can be counted apart from enricher failures.
        var entry = CreateEntry("scan.docx");
        var enricher = new RecordingEnricher(_ => "A chart.");
        var tiff = new ImageArtifact { Id = "img_001", Data = [1, 2, 3, 4], ContentType = "image/tiff" };
        var extraction = new ExtractionResult { Content = "Body.", Images = [Image("img_000"), tiff] };

        await CreatePipeline(extraction, enricher, enricherContentTypes: ["image/png", "image/jpeg"])
            .MemorizeAsync(entry, ct: TestContext.Current.CancellationToken);

        enricher.Calls.Should().Equal("img_000");
        var manifest = await _storage.GetImageManifestAsync(entry, TestContext.Current.CancellationToken);
        var failure = manifest.Single(i => i.Id == "img_001").LastEnrichmentFailure!;
        failure.Reason.Should().Be(VaultPipeline.UnsupportedContentTypeReason + "image/tiff");
        failure.IsPermanent.Should().BeTrue();
        manifest.Single(i => i.Id == "img_000").IsDescribed.Should().BeTrue();
    }

    [Fact]
    public async Task MemorizeAsync_RunTwice_DoesNotDescribeTheSameImageAgain()
    {
        // Idempotence is the pipeline's job: descriptions are persisted per image, so a re-memorize
        // costs no enricher calls (and no vision-model spend).
        var entry = CreateEntry("figures.pdf");
        var enricher = new RecordingEnricher(_ => "A chart.");
        var extraction = new ExtractionResult { Content = "Body.", Images = [Image("img_000")] };

        await CreatePipeline(extraction, enricher).MemorizeAsync(entry, ct: TestContext.Current.CancellationToken);
        await CreatePipeline(extraction, enricher).MemorizeAsync(entry, ct: TestContext.Current.CancellationToken);

        enricher.Calls.Should().ContainSingle().Which.Should().Be("img_000");
    }

    [Fact]
    public async Task MemorizeAsync_RunTwice_WritesTheImageChunkUnderTheSameId()
    {
        // An image-description chunk is identified by the image, not by its description: the same
        // image memorized again is an update of the same row, and a re-captioned one still is.
        var entry = CreateEntry("figures.pdf");
        var enricher = new RecordingEnricher(_ => "A chart.");
        var extraction = new ExtractionResult { Content = "Body.", Images = [Image("img_000")] };

        await CreatePipeline(extraction, enricher).MemorizeAsync(entry, ct: TestContext.Current.CancellationToken);
        await CreatePipeline(extraction, enricher).MemorizeAsync(entry, ct: TestContext.Current.CancellationToken);

        var imageChunks = _capture.Chunks
            .Where(c => c.Metadata is not null
                        && c.Metadata.TryGetValue("chunk_kind", out var kind)
                        && Equals(kind, VaultPipeline.ImageDescriptionChunkKind))
            .ToList();
        imageChunks.Should().HaveCount(2, "one image chunk per memorize reached the store");
        imageChunks.Select(c => c.Id).Distinct().Should().ContainSingle()
            .Which.Should().Be(ChunkIdentity.ForImage(entry.FilepathHash, "img_000", 0));
    }

    [Fact]
    public async Task MemorizeAsync_OneImageFails_OthersSucceedAndOnlyTheFailedOneIsRetried()
    {
        // Partial failure must not cost the document its other descriptions, nor abort the memorize,
        // nor make the successful images pay for the retry.
        var entry = CreateEntry("figures.pdf");
        var extraction = new ExtractionResult
        {
            Content = "Body.",
            Images = [Image("img_000"), Image("img_001")]
        };

        var failFirst = new RecordingEnricher(request =>
            request.Image.Id == "img_000" ? throw new InvalidOperationException("vision model down") : "Second figure.");

        var first = await CreatePipeline(extraction, failFirst).MemorizeAsync(entry, ct: TestContext.Current.CancellationToken);

        first.Success.Should().BeTrue();
        first.ChunkCount.Should().Be(2);   // 1 text + 1 described image
        _capture.Chunks.Should().ContainSingle(c => c.Metadata!.ContainsKey("image_id"))
            .Which.Metadata!["image_id"].Should().Be("img_001");

        var succeedAll = new RecordingEnricher(_ => "First figure.");
        var second = await CreatePipeline(extraction, succeedAll).MemorizeAsync(entry, ct: TestContext.Current.CancellationToken);

        // Only the image that failed is offered again.
        succeedAll.Calls.Should().ContainSingle().Which.Should().Be("img_000");
        second.ChunkCount.Should().Be(3);  // 1 text + 2 described images
    }

    [Fact]
    public async Task MemorizeAsync_EnricherReturnsNull_ImageStaysPendingForTheNextRun()
    {
        var entry = CreateEntry("figures.pdf");
        var extraction = new ExtractionResult { Content = "Body.", Images = [Image("img_000")] };

        var declines = new RecordingEnricher(_ => null);
        var result = await CreatePipeline(extraction, declines).MemorizeAsync(entry, ct: TestContext.Current.CancellationToken);

        result.Success.Should().BeTrue();
        result.ChunkCount.Should().Be(1);  // text only
        (await _storage.GetImageManifestAsync(entry, TestContext.Current.CancellationToken))[0].IsDescribed.Should().BeFalse();

        var succeeds = new RecordingEnricher(_ => "A chart.");
        await CreatePipeline(extraction, succeeds).MemorizeAsync(entry, ct: TestContext.Current.CancellationToken);
        succeeds.Calls.Should().ContainSingle();
    }

    [Fact]
    public async Task MemorizeAsync_ImageFailsPastTheCeiling_StopsBeingOfferedToTheEnricher()
    {
        // An image that will never succeed (unsupported format, corrupt data)
        // must not cost the enricher's backing resource a call on every single scan forever.
        var entry = CreateEntry("figures.pdf");
        var extraction = new ExtractionResult { Content = "Body.", Images = [Image("img_000")] };
        var alwaysFails = new RecordingEnricher(_ => throw new InvalidOperationException("corrupt image"));

        // Three separate pipeline instances over the same on-disk storage simulate three
        // process-lifetimes worth of retry, ceiling = 2.
        await CreatePipeline(extraction, alwaysFails, maxImageEnrichmentAttempts: 2).MemorizeAsync(entry, ct: TestContext.Current.CancellationToken);
        await CreatePipeline(extraction, alwaysFails, maxImageEnrichmentAttempts: 2).MemorizeAsync(entry, ct: TestContext.Current.CancellationToken);
        alwaysFails.Calls.Should().HaveCount(2, "both attempts up to the ceiling must still be offered");

        var thirdRunEnricher = new RecordingEnricher(_ => throw new InvalidOperationException("corrupt image"));
        await CreatePipeline(extraction, thirdRunEnricher, maxImageEnrichmentAttempts: 2).MemorizeAsync(entry, ct: TestContext.Current.CancellationToken);

        thirdRunEnricher.Calls.Should().BeEmpty("the image already reached the ceiling in an earlier process lifetime");

        var manifest = await _storage.GetImageManifestAsync(entry, TestContext.Current.CancellationToken);
        var failure = manifest.Should().ContainSingle().Subject.LastEnrichmentFailure;
        failure.Should().NotBeNull();
        failure!.IsPermanent.Should().BeTrue();
        failure.AttemptCount.Should().Be(2);
        failure.Reason.Should().Be("corrupt image");
    }

    [Fact]
    public async Task MemorizeAsync_ImageSucceedsAfterAPriorFailure_ClearsTheFailureRecord()
    {
        var entry = CreateEntry("figures.pdf");
        var extraction = new ExtractionResult { Content = "Body.", Images = [Image("img_000")] };

        await CreatePipeline(extraction, new RecordingEnricher(_ => throw new InvalidOperationException("transient")))
            .MemorizeAsync(entry, ct: TestContext.Current.CancellationToken);
        (await _storage.GetImageManifestAsync(entry, TestContext.Current.CancellationToken))[0].LastEnrichmentFailure.Should().NotBeNull();

        await CreatePipeline(extraction, new RecordingEnricher(_ => "A chart.")).MemorizeAsync(entry, ct: TestContext.Current.CancellationToken);

        var image = (await _storage.GetImageManifestAsync(entry, TestContext.Current.CancellationToken))[0];
        image.IsDescribed.Should().BeTrue();
        image.LastEnrichmentFailure.Should().BeNull("a later success clears the stale failure history");
    }

    [Fact]
    public async Task RefreshAsync_RetriesPendingImagesAndReindexesDescriptions()
    {
        // Refresh re-indexes edited vault content; a still-undescribed image gets another chance
        // there too, without re-describing the ones that already succeeded.
        var entry = CreateEntry("figures.pdf");
        var extraction = new ExtractionResult { Content = "Body.", Images = [Image("img_000")] };

        await CreatePipeline(extraction, new RecordingEnricher(_ => null)).MemorizeAsync(entry, ct: TestContext.Current.CancellationToken);

        var succeeds = new RecordingEnricher(_ => "A chart.");
        var refreshed = await CreatePipeline(extraction, succeeds).RefreshAsync(entry, ct: TestContext.Current.CancellationToken);

        succeeds.Calls.Should().ContainSingle();
        refreshed.ChunkCount.Should().Be(2);
        _capture.Chunks.Should().ContainSingle(c => c.Metadata!.ContainsKey("image_id"));
    }

    [Fact]
    public async Task DescribeAsync_ReceivesDocumentContextAndAltText()
    {
        var entry = CreateEntry("report.docx");
        var enricher = new RecordingEnricher(_ => "A chart.");
        await CreatePipeline(
            new ExtractionResult { Content = "Quarterly body.", Images = [Image("img_000", altText: "sales chart")] },
            enricher).MemorizeAsync(entry, ct: TestContext.Current.CancellationToken);

        var request = enricher.Requests.Should().ContainSingle().Subject;
        request.SourcePath.Should().EndWith("report.docx");
        request.DocumentText.Should().Be("Quarterly body.");
        request.Image.AltText.Should().Be("sales chart");
        File.Exists(request.Image.FilePath).Should().BeTrue();
    }

    [Fact]
    public async Task DescribeAsync_ScannedDocument_ReceivesNullDocumentText()
    {
        // Honest signal: there is no text layer to build context from — the image is the content.
        var entry = CreateEntry("scan.pdf");
        var enricher = new RecordingEnricher(_ => "A scanned form.");
        await CreatePipeline(
            new ExtractionResult { Content = string.Empty, Images = [Image("img_000")] },
            enricher).MemorizeAsync(entry, ct: TestContext.Current.CancellationToken);

        enricher.Requests.Should().ContainSingle().Which.DocumentText.Should().BeNull();
    }

    // === Chunk size bound on generated descriptions ===
    //
    // Descriptions used to bypass the chunker and become one chunk each, so MaxChunkSize was
    // unenforced on the one input this pipeline generates rather than reads. A single runaway
    // description then pushed the document's whole embedding request past the model's context
    // window, and since indexing replaces rows by deleting first, the document lost its index
    // rather than merely failing to update.

    [Fact]
    public async Task MemorizeAsync_RunawayImageDescription_IsSplitToRespectMaxChunkSize()
    {
        var entry = CreateEntry("floorplan.pptx");
        // One paragraph, no newlines - the shape a caption model produces when it enumerates.
        var runaway = string.Join(", ", Enumerable.Range(301, 400).Select(n => $"room {n}"));
        var enricher = new RecordingEnricher(_ => runaway);

        var result = await CreatePipeline(
            new ExtractionResult { Content = string.Empty, Images = [Image("img_018")] },
            enricher).MemorizeAsync(entry, new MemorizeOptions { MaxChunkSize = 512 }, TestContext.Current.CancellationToken);

        result.Success.Should().BeTrue();
        runaway.Length.Should().BeGreaterThan(512, "the fixture must exceed the bound to be meaningful");

        _capture.Chunks.Should().HaveCountGreaterThan(1);
        _capture.Chunks.Should().OnlyContain(c => c.Content.Length <= 512);

        // Provenance survives the split on every piece, or a citation cannot resolve its image.
        _capture.Chunks.Should().OnlyContain(c =>
            (string)c.Metadata!["chunk_kind"] == VaultPipeline.ImageDescriptionChunkKind &&
            (string)c.Metadata["image_id"] == "img_018" &&
            (string)c.Metadata["image_file"] == "img_018.png");

        // No text is dropped by the split.
        string.Concat(_capture.Chunks.OrderBy(c => c.ChunkIndex).Select(c => c.Content))
            .Should().Be(runaway);
    }

    [Fact]
    public async Task MemorizeAsync_ShortImageDescription_StillProducesExactlyOneChunk()
    {
        // The bound must not fragment descriptions that already fit - non-regression for the
        // common case, which is what the surrounding tests assert one chunk of.
        var entry = CreateEntry("figure.pdf");
        var enricher = new RecordingEnricher(_ => "Monthly revenue trend chart, peaking in March.");

        await CreatePipeline(
            new ExtractionResult { Content = string.Empty, Images = [Image("img_000")] },
            enricher).MemorizeAsync(entry, new MemorizeOptions { MaxChunkSize = 512 }, TestContext.Current.CancellationToken);

        _capture.Chunks.Should().ContainSingle()
            .Which.Content.Should().Be("Monthly revenue trend chart, peaking in March.");
    }
}
