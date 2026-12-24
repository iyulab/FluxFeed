using System.Text;
using AwesomeAssertions;
using FluxFeed.Domain.Enums;
using FluxFeed.Extensions;
using FluxFeed.Interfaces;
using FluxFeed.Options;
using FluxFeed.Services;
using FluxIndex.Core.Application.Interfaces;
using FluxIndex.Storage.SQLite;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Xunit;

namespace FluxFeed.Tests.Integration;

/// <summary>
/// A real PDF through the README stack with <see cref="FileVaultOptions.PageRendering"/>: the page drawn with shapes becomes
/// an image the enricher is given, <see cref="FileVaultOptions.SelectImagesForEnrichment"/> decides on its real size, and the
/// description is indexed under the page's number while the page keeps its text.
/// </summary>
public sealed class PageRenderingRealStackTests : IDisposable
{
    private readonly string _root = Path.Combine(Path.GetTempPath(), "fluxfeed-pagerender-" + Guid.NewGuid().ToString("N"));
    private readonly DeterministicEmbeddingService _embedder = new();
    private readonly Enricher _enricher = new();

    [Theory]
    [InlineData(400, true)]
    [InlineData(5000, false)]
    public async Task ADrawnPage_IsDescribedUnderItsPageNumber_WhenTheSelectionTakesIt(int minWidth, bool described)
    {
        Directory.CreateDirectory(_root);
        var path = Path.Combine(_root, "report.pdf");
        var bars = string.Concat(Enumerable.Range(0, 6).Select(i => $"0.2 0.4 0.8 rg {40 + (i * 35)} 40 25 {30 + (i * 10)} re f\n"));
        await File.WriteAllBytesAsync(path, Pdf("Introduction to the quarterly numbers", bars + "Quarterly revenue by region"), TestContext.Current.CancellationToken);
        await using var provider = BuildStack(minWidth);
        using var scope = provider.CreateScope();
        var vault = scope.ServiceProvider.GetRequiredService<IVault>();

        var entry = await vault.MemorizeAsync(path, waitForCompletion: true, TestContext.Current.CancellationToken);

        entry.Stage.Should().Be(ProcessingStage.Memorized, because: entry.LastError);
        var image = (await vault.GetImageManifestAsync(path, TestContext.Current.CancellationToken)).Should().ContainSingle().Subject;
        image.IsRenderedPage.Should().BeTrue();
        image.PageNumber.Should().Be(2);
        image.Width.Should().BeInRange(600, 650, "a 300 pt wide page at 150 dpi is 625 pixels");
        image.NotSelected.Should().Be(!described);
        _enricher.Calls.Should().Be(described ? 1 : 0);

        var chunks = (await scope.ServiceProvider.GetRequiredService<IVectorStore>()
            .GetByDocumentIdAsync(entry.FilepathHash, TestContext.Current.CancellationToken)).ToList();
        chunks.Should().Contain(c => c.Content.Contains("Quarterly revenue by region", StringComparison.Ordinal), "the page keeps its text");
        var descriptions = chunks.Where(c => c.Content.Contains("Bar chart", StringComparison.Ordinal)).ToList();
        descriptions.Should().HaveCount(described ? 1 : 0);
        descriptions.Should().OnlyContain(c => c.Metadata![VaultPipeline.PageNumberMetadataKey].ToString() == "2");
    }

    private ServiceProvider BuildStack(int minWidth)
    {
        var services = new ServiceCollection();
        services.AddLogging(b => b.SetMinimumLevel(LogLevel.Warning));
        services.AddSQLiteVecVectorStore(o =>
        {
            o.DatabasePath = Path.Combine(_root, "fluxindex.db");
            o.VectorDimension = _embedder.GetEmbeddingDimension();
            o.FallbackToInMemoryOnError = false;
        });
        services.AddSingleton<IEmbeddingService>(_embedder);
        services.AddSingleton<IVaultImageEnricher>(_enricher);
        services.AddFileVaultWithFluxIndex(o =>
        {
            o.VaultBasePath = Path.Combine(_root, ".vault");
            o.EnableRealTimeWatch = false;
            o.EnableBackgroundProcessing = false;
            o.PageRendering = new FileFlux.Core.PageRenderingOptions { SelectPages = q => q.FillOperators >= 3 };
            o.SelectImagesForEnrichment = image => image.Width >= minWidth;
        });
        return services.BuildServiceProvider();
    }

    private sealed class Enricher : IVaultImageEnricher
    {
        public int Calls { get; private set; }

        public Task<VaultImageDescription?> DescribeAsync(VaultImageDescriptionRequest request, CancellationToken ct = default)
        {
            Calls++;
            return Task.FromResult<VaultImageDescription?>("Bar chart of revenue, rising through the regions.");
        }
    }

    /// <summary>A PDF with one page per argument: its last line is the page's text, what comes before is drawing operators.</summary>
    private static byte[] Pdf(params string[] pages)
    {
        var objects = new List<string>
        {
            "<</Type/Catalog/Pages 2 0 R>>",
            $"<</Type/Pages/Kids[{string.Join(" ", pages.Select((_, i) => $"{4 + (i * 2)} 0 R"))}]/Count {pages.Length}>>",
            "<</Type/Font/Subtype/Type1/BaseFont/Helvetica>>",
        };
        for (var i = 0; i < pages.Length; i++)
        {
            var cut = pages[i].LastIndexOf('\n') + 1;
            var content = $"{pages[i][..cut]}0 g BT /F1 14 Tf 20 170 Td ({pages[i][cut..]}) Tj ET\n";
            objects.Add($"<</Type/Page/Parent 2 0 R/MediaBox[0 0 300 200]/Resources<</Font<</F1 3 0 R>>>>/Contents {5 + (i * 2)} 0 R>>");
            objects.Add($"<</Length {content.Length}>>stream\n{content}endstream");
        }

        using var buffer = new MemoryStream();
        void Write(string text) => buffer.Write(Encoding.ASCII.GetBytes(text));
        Write("%PDF-1.4\n");
        var offsets = new List<long>();
        for (var i = 0; i < objects.Count; i++)
        {
            offsets.Add(buffer.Position);
            Write($"{i + 1} 0 obj{objects[i]}endobj\n");
        }

        var xref = buffer.Position;
        Write($"xref\n0 {objects.Count + 1}\n0000000000 65535 f \n");
        foreach (var offset in offsets)
            Write($"{offset:D10} 00000 n \n");
        Write($"trailer<</Size {objects.Count + 1}/Root 1 0 R>>\nstartxref\n{xref}\n%%EOF\n");
        return buffer.ToArray();
    }

    public void Dispose()
    {
        try { Directory.Delete(_root, recursive: true); } catch (IOException) { } catch (UnauthorizedAccessException) { }
    }
}
