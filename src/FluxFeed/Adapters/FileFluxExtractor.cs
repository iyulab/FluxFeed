using System.Globalization;
using FileFlux;
using FileFlux.Core;
using FluxFeed.Domain.ValueObjects;
using FluxFeed.Interfaces;
using FluxFeed.Services;
using FluxIndex.Core.Application.Services.KeywordSearch;
using Microsoft.Extensions.Logging;

namespace FluxFeed.Adapters;

/// <summary>
/// FileFlux adapter for content extraction.
/// Bridges IExtractor to FileFlux's IDocumentProcessorFactory.
/// </summary>
public sealed partial class FileFluxExtractor : IExtractor
{
    private readonly IDocumentProcessorFactory _processorFactory;
    private readonly ILogger<FileFluxExtractor> _logger;

    public FileFluxExtractor(
        IDocumentProcessorFactory processorFactory,
        ILogger<FileFluxExtractor> logger)
    {
        _processorFactory = processorFactory ?? throw new ArgumentNullException(nameof(processorFactory));
        _logger = logger ?? throw new ArgumentNullException(nameof(logger));
    }

    /// <summary>
    /// <c>FileFlux</c> at the version of the FileFlux package this process loaded — the readers that made the
    /// extraction. Build metadata after <c>+</c> is not part of it.
    /// </summary>
    public ExtractionIdentity Identity { get; } = ExtractionIdentity.FromAssembly("FileFlux", typeof(IDocumentProcessorFactory).Assembly);

    ExtractionIdentity? IExtractor.Identity => Identity;

    public async Task<ExtractionResult> ExtractAsync(string sourcePath, ExtractionSettings? settings = null, CancellationToken ct = default)
    {
        LogExtracting(_logger, sourcePath);

        try
        {
            await using var processor = _processorFactory.Create(sourcePath);

            // Read and refine only (rule-based, then LLM when a refiner is registered): the vault chunks the stored
            // text later, at memorize. The refined text is what gets stored, and its spans (pages, time ranges) index
            // exactly that text. A whole-document LLM rewrite changes the text, so its spans no longer apply and are not
            // kept; a page-scoped refinement re-expresses them over its text, so they are.
            // Extraction first, with the vault's extraction options: refine would otherwise extract on its own, with none.
            await processor.ExtractAsync(new ExtractOptions
            {
                PageReading = settings?.PageReading,
                PageRendering = settings?.PageRendering,
                SlideRendering = settings?.SlideRendering,
                DescribeImages = settings?.DescribeImages ?? true,
                IncludeHiddenContent = settings?.IncludeHiddenContent ?? false,
            }, ct);
            await processor.RefineAsync(cancellationToken: ct);
            if (settings?.SkipLlmRefine != true)
            {
                await processor.LlmRefineAsync(settings?.LlmRefine, cancellationToken: ct);
            }

            var result = processor.Result;
            var refinedText = result.Refined?.Text ?? string.Empty;
            var llmText = result.LlmRefined?.Text;
            var useLlm = !string.IsNullOrEmpty(llmText) && llmText != refinedText;
            var content = useLlm ? llmText! : refinedText;
            var sourceSpans = useLlm ? result.LlmRefined!.Spans : result.Refined?.Spans;
            var readPages = ReplacedPages(result.Raw);
            var spans = sourceSpans is { Count: > 0 }
                ? sourceSpans.Select(s => new ContentSpan(s.Start, s.End)
                {
                    Page = s.Page,
                    StartTime = s.StartTime,
                    EndTime = s.EndTime,
                    ReadFromImage = s.Page is { } page && readPages.Contains(page),
                }).ToList()
                : null;

            // Extract images from RawContent if available
            var images = result.Raw?.Images is { Count: > 0 } rawImages ? ToImageArtifacts(rawImages) : null;

            var tables = result.Raw?.Tables is { Count: > 0 } rawTables ? ToTableArtifacts(rawTables) : null;

            var hints = WithPageRefinement(WithPageOutcomes(ProjectScalarHints(result.Raw?.Hints), result.Raw), result.LlmRefined?.Pages);
            var warnings = result.Raw?.Warnings is { Count: > 0 } w ? w.ToArray() : null;

            LogExtracted(_logger, content.Length, images?.Count ?? 0, sourcePath);
            // The tallies are computed only when the line is written. They are locals rather than call
            // arguments because CA1873 cannot see an IsEnabled guard around a static [LoggerMessage] method.
            if (result.LlmRefined?.Pages is { Count: > 0 } refinedPages && _logger.IsEnabled(LogLevel.Information))
            {
                var refined = refinedPages.Count(p => p.Outcome == PageRefinementOutcome.Refined);
                var native = refinedPages.Count(p => p.Outcome == PageRefinementOutcome.Native);
                var rejected = refinedPages.Count(p => p.Outcome == PageRefinementOutcome.Rejected);
                var skipped = refinedPages.Count(p => p.Outcome == PageRefinementOutcome.Skipped);
                var reasons = PageReasons(refinedPages) ?? "none";
                var failures = PassFailures(refinedPages) ?? "none";
                LogPageRefinement(_logger, sourcePath, refined, native, rejected, skipped, reasons, failures);
            }
            if (hints != null || warnings != null)
            {
                LogExtractionDiagnostics(_logger, hints?.Count ?? 0, warnings?.Length ?? 0, sourcePath);
            }

            return new ExtractionResult
            {
                Content = content,
                Images = images,
                Hints = hints,
                Warnings = warnings,
                Spans = spans,
                Tables = tables,
                DocumentProperties = ToDocumentProperties(result.Refined?.Metadata.CustomProperties, result.Refined?.Metadata.Title)
            };
        }
        catch (Exception ex) when (ex is not OperationCanceledException || !ct.IsCancellationRequested)
        {
            LogExtractionFailed(_logger, ex, sourcePath);
            throw;
        }
    }

    /// <summary>
    /// FileFlux's custom properties of a document (its front matter), the ones that are text or a list of text, and its
    /// title when those do not name one; null when there are none.
    /// </summary>
    internal static Dictionary<string, IReadOnlyList<string>>? ToDocumentProperties(
        IReadOnlyDictionary<string, object>? custom, string? title)
    {
        Dictionary<string, IReadOnlyList<string>>? properties = null;
        foreach (var (key, value) in custom ?? new Dictionary<string, object>())
        {
            IReadOnlyList<string>? values = value switch
            {
                string text => [text],
                IEnumerable<string> list => [.. list],
                _ => null,
            };
            if (values is { Count: > 0 })
                (properties ??= [])[key] = values;
        }

        if (!string.IsNullOrWhiteSpace(title)
            && properties?.Keys.Contains(KeywordFieldOptions.TitleKey, StringComparer.OrdinalIgnoreCase) != true)
        {
            (properties ??= [])[KeywordFieldOptions.TitleKey] = [title];
        }

        return properties;
    }

    /// <summary>The <c>ImageInfo.Properties</c> key FileFlux records the text's name for an image under.</summary>
    internal const string ReferenceNameProperty = "reference_name";

    /// <summary>
    /// FileFlux's images as vault image artifacts; an image without bytes is left out (null when none remain). Ids fall
    /// back to the document position when the reader gave none.
    /// </summary>
    internal static List<ImageArtifact>? ToImageArtifacts(IReadOnlyList<FileFlux.Core.ImageInfo> rawImages)
    {
        List<ImageArtifact>? images = null;
        foreach (var (img, idx) in rawImages.Select((img, idx) => (img, idx)))
        {
            if (img.Data is not { Length: > 0 })
                continue;

            images ??= [];
            var (width, height) = PixelSize(img);
            images.Add(new ImageArtifact
            {
                Id = !string.IsNullOrEmpty(img.Id) ? img.Id : $"img_{idx:D3}",
                Data = img.Data,
                // No format guess here: an unrecognized MIME type must surface as
                // "we don't know" so consumers can decide, not be silently mislabeled
                // as a format the bytes may not actually be.
                ContentType = img.MimeType ?? "application/octet-stream",
                // Alt text / caption when the format carries one (HTML alt, Office alt text).
                AltText = string.IsNullOrWhiteSpace(img.Caption) ? null : img.Caption,
                // The name the Markdown uses for the picture (Word / PowerPoint / Excel); Id is the resource id.
                ReferenceName = img.Properties.TryGetValue(ReferenceNameProperty, out var reference)
                    && reference is string { Length: > 0 } referenceName
                        ? referenceName
                        : null,
                PageNumber = img.PageNumber,
                // Every page that shows it (a picture reused across slides); FileFlux answers [PageNumber] for one page.
                PageNumbers = img.PageNumbers.ToArray(),
                ReadAsPage = img.ReadAsPage,
                IsRenderedPage = img.RenderedPage is not null,
                Width = width,
                Height = height,
            });
        }

        return images;
    }

    /// <summary>The image's size in pixels, from what the reader reported or a PNG's own header; zeros when neither says.</summary>
    private static (int Width, int Height) PixelSize(FileFlux.Core.ImageInfo image)
    {
        if (image.RenderedPage is { } rendered)
            return (rendered.Width, rendered.Height);
        if (image.Properties.TryGetValue("width", out var w) && w is int width and > 0
            && image.Properties.TryGetValue("height", out var h) && h is int height and > 0)
            return (width, height);

        // PNG: an 8-byte signature, then the IHDR chunk (length, type), whose data starts with width and height.
        ReadOnlySpan<byte> data = image.Data;
        if (data.Length >= 24 && data.StartsWith(PngSignature) && data[12..16].SequenceEqual("IHDR"u8))
        {
            var pngWidth = System.Buffers.Binary.BinaryPrimitives.ReadInt32BigEndian(data[16..]);
            var pngHeight = System.Buffers.Binary.BinaryPrimitives.ReadInt32BigEndian(data[20..]);
            if (pngWidth > 0 && pngHeight > 0)
                return (pngWidth, pngHeight);
        }

        return (0, 0);
    }

    private static ReadOnlySpan<byte> PngSignature => [0x89, 0x50, 0x4E, 0x47, 0x0D, 0x0A, 0x1A, 0x0A];

    /// <summary>
    /// FileFlux's tables as vault table artifacts, ids from their document position. The reader's tables are the ones
    /// its text carries, in the same order.
    /// </summary>
    internal static IReadOnlyList<TableArtifact> ToTableArtifacts(IReadOnlyList<FileFlux.Core.TableData> tables) =>
        tables.Select((table, index) => new TableArtifact
        {
            Id = TableArtifact.IdFor(index),
            Index = index,
            Rows = table.Cells.Select(row => (IReadOnlyList<string>)row.ToArray()).ToList(),
            HeaderRows = table.Props.TryGetValue("header_rows", out var headerRows) && headerRows is int declared
                ? declared
                : table.HasHeader ? 1 : 0,
            PageNumber = table.PageNumber > 0 ? table.PageNumber : null,
            Section = table.Props.TryGetValue("section_name", out var section) ? section?.ToString() : null,
            Caption = string.IsNullOrWhiteSpace(table.Caption) ? null : table.Caption,
            Confidence = table.Confidence,
            DetectionMethod = table.DetectionMethod.ToString(),
            MergedCells = table.MergedCells.Select(m => new TableCellSpan(m.StartRow, m.EndRow, m.StartCol, m.EndCol)).ToList(),
        }).ToList();

    /// <summary>The pages whose text a read of the rendered page replaced.</summary>
    private static HashSet<int> ReplacedPages(RawContent? raw) =>
        raw?.PageReads.Where(r => r.Outcome == PageReadOutcome.Replaced).Select(r => r.Page).ToHashSet() ?? [];

    /// <summary>
    /// Names the pages behind the extraction's counts, as page ranges (<c>1-3,7</c>): the pages whose text a read replaced
    /// (<c>page_reads_replaced_pages</c>); the ones a read left as they were, failed on or skipped, by reason
    /// (<c>page_reads_kept_pages</c>, <c>_failed_pages</c>, <c>_skipped_pages</c>, as <c>reason:ranges;reason:ranges</c>);
    /// and the ones that lost part of their own text and were not replaced (<c>pages_with_lost_text</c>). A hint is present
    /// only when it names a page.
    /// </summary>
    internal static IReadOnlyDictionary<string, string>? WithPageOutcomes(IReadOnlyDictionary<string, string>? hints, RawContent? raw)
    {
        if (raw is null)
            return hints;

        var replaced = ReplacedPages(raw);
        var added = new Dictionary<string, string>();
        if (PageRanges.Format(replaced) is { } replacedRanges)
            added["page_reads_replaced_pages"] = replacedRanges;
        AddByReason("page_reads_kept_pages", PageReadOutcome.Kept);
        AddByReason("page_reads_failed_pages", PageReadOutcome.Failed);
        AddByReason("page_reads_skipped_pages", PageReadOutcome.Skipped);
        var lost = raw.Quality.Pages
            .Where(q => (q.SuppressedTextRuns > 0 || q.UndecodableContentStreams > 0 || q.ReplacementCharacters > 0) && !replaced.Contains(q.Page))
            .Select(q => q.Page);
        if (PageRanges.Format(lost) is { } lostRanges)
            added["pages_with_lost_text"] = lostRanges;

        if (added.Count == 0)
            return hints;
        var merged = hints is null ? [] : new Dictionary<string, string>(hints);
        foreach (var (key, value) in added)
            merged[key] = value;
        return merged;

        void AddByReason(string key, PageReadOutcome outcome)
        {
            var groups = raw.PageReads.Where(r => r.Outcome == outcome)
                .GroupBy(r => r.Reason ?? "unknown", StringComparer.Ordinal)
                .OrderBy(g => g.Key, StringComparer.Ordinal)
                .Select(g => $"{g.Key}:{PageRanges.Format(g.Select(r => r.Page))}")
                .ToList();
            if (groups.Count > 0)
                added[key] = string.Join(";", groups);
        }
    }

    #region LoggerMessage Definitions

    /// <summary>
    /// Adds a page-scoped refinement's outcome to the extraction hints: pages per outcome
    /// (<c>llm_refine_pages_refined</c> / <c>_native</c> / <c>_rejected</c> / <c>_skipped</c>); when any page was
    /// rejected, <c>llm_refine_rejected</c> — <c>page:reason</c> pairs, comma separated; when a native page was not changed
    /// by the model, <c>llm_refine_native_reasons</c> — <c>page:no_pass_needed</c> (no call made) or
    /// <c>page:passes_failed</c>; and when a refinement pass failed on a page, <c>llm_refine_pass_failures</c> —
    /// <c>page:pass:reason</c> (<c>truncated</c>, <c>context_too_small</c>, <c>empty_output</c>, <c>error</c>).
    /// </summary>
    internal static IReadOnlyDictionary<string, string>? WithPageRefinement(
        IReadOnlyDictionary<string, string>? hints, IReadOnlyList<PageRefinement>? pages)
    {
        if (pages is not { Count: > 0 })
            return hints;

        var merged = hints is null ? new Dictionary<string, string>() : new Dictionary<string, string>(hints);
        foreach (var outcome in Enum.GetValues<PageRefinementOutcome>())
            merged[$"llm_refine_pages_{outcome.ToString().ToLowerInvariant()}"] =
                pages.Count(p => p.Outcome == outcome).ToString(CultureInfo.InvariantCulture);
        var rejected = pages.Where(p => p.Outcome == PageRefinementOutcome.Rejected).ToList();
        if (rejected.Count > 0)
            merged["llm_refine_rejected"] = string.Join(",", rejected.Select(p => $"{p.Page.ToString(CultureInfo.InvariantCulture)}:{p.Reason}"));
        var native = pages.Where(p => p.Outcome == PageRefinementOutcome.Native && p.Reason is not null).ToList();
        if (native.Count > 0)
            merged["llm_refine_native_reasons"] = string.Join(",", native.Select(p => $"{p.Page.ToString(CultureInfo.InvariantCulture)}:{p.Reason}"));
        if (PassFailures(pages) is { } failures)
            merged["llm_refine_pass_failures"] = failures;
        return merged;
    }

    /// <summary>Every page that has a reason, as <c>page:reason</c> pairs; null when none has one.</summary>
    private static string? PageReasons(IReadOnlyList<PageRefinement> pages)
    {
        var reasons = pages.Where(p => p.Reason is not null).Select(p => $"{p.Page.ToString(CultureInfo.InvariantCulture)}:{p.Reason}").ToList();
        return reasons.Count > 0 ? string.Join(",", reasons) : null;
    }

    /// <summary>Every failed refinement pass, as <c>page:pass:reason</c>; null when none failed.</summary>
    private static string? PassFailures(IReadOnlyList<PageRefinement> pages)
    {
        var failures = pages
            .SelectMany(p => (p.Passes ?? []).Where(pass => pass.Outcome == LlmRefinementPassOutcome.Failed)
                .Select(pass => $"{p.Page.ToString(CultureInfo.InvariantCulture)}:{pass.Name}:{pass.Reason}"))
            .ToList();
        return failures.Count > 0 ? string.Join(",", failures) : null;
    }

    [LoggerMessage(Level = LogLevel.Debug, Message = "Extracting content from {SourcePath}")]
    private static partial void LogExtracting(ILogger logger, string sourcePath);

    [LoggerMessage(Level = LogLevel.Information, Message = "Extracted {ContentLength} chars and {ImageCount} images from {SourcePath}")]
    private static partial void LogExtracted(ILogger logger, int contentLength, int imageCount, string sourcePath);

    [LoggerMessage(Level = LogLevel.Error, Message = "Failed to extract content from {SourcePath}")]
    private static partial void LogExtractionFailed(ILogger logger, Exception exception, string sourcePath);

    [LoggerMessage(Level = LogLevel.Debug, Message = "Extraction reported {HintCount} hints and {WarningCount} warnings for {SourcePath}")]
    private static partial void LogExtractionDiagnostics(ILogger logger, int hintCount, int warningCount, string sourcePath);

    [LoggerMessage(Level = LogLevel.Information, Message = "Page refinement of {SourcePath}: {Refined} refined, {Native} native, {Rejected} rejected, {Skipped} skipped; page reasons: {Reasons}; failed passes: {Failures}")]
    private static partial void LogPageRefinement(ILogger logger, string sourcePath, int refined, int native, int rejected, int skipped, string reasons, string failures);

    #endregion

    /// <summary>
    /// Projects FileFlux's <c>RawContent.Hints</c> (an untyped <c>Dictionary&lt;string, object&gt;</c>)
    /// onto the persistable string map carried by <see cref="ExtractionResult.Hints"/>.
    /// <para>
    /// Keys are passed through opaquely — FluxFeed never interprets FileFlux vocabulary. Values are
    /// filtered by <b>type</b>, not by key: only scalars survive. Reader-internal structural values
    /// (e.g. <c>PageRanges</c>, a <c>Dictionary&lt;int, (int, int)&gt;</c>) would stringify to a bare
    /// type name, so they are dropped rather than persisted as noise in meta.json. A type rule keeps
    /// this free of vocabulary drift as FileFlux adds hint keys.
    /// </para>
    /// </summary>
    private static Dictionary<string, string>? ProjectScalarHints(Dictionary<string, object>? hints)
    {
        if (hints is not { Count: > 0 })
            return null;

        Dictionary<string, string>? projected = null;
        foreach (var (key, value) in hints)
        {
            if (!TryFormatScalar(value, out var formatted))
                continue;

            projected ??= [];
            projected[key] = formatted;
        }

        return projected;
    }

    private static bool TryFormatScalar(object? value, out string formatted)
    {
        formatted = value switch
        {
            string s => s,
            bool b => b ? "true" : "false",
            byte or sbyte or short or ushort or int or uint or long or ulong
                or float or double or decimal or char
                => Convert.ToString(value, CultureInfo.InvariantCulture) ?? string.Empty,
            DateTime dt => dt.ToString("O", CultureInfo.InvariantCulture),
            DateTimeOffset dto => dto.ToString("O", CultureInfo.InvariantCulture),
            TimeSpan ts => ts.ToString("c", CultureInfo.InvariantCulture),
            Guid g => g.ToString(),
            Enum e => e.ToString(),
            _ => string.Empty
        };

        return formatted.Length > 0 || value is string;
    }
}
