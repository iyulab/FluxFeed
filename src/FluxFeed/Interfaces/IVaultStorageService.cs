using FluxFeed.Domain.Entities;

namespace FluxFeed.Interfaces;

/// <summary>
/// Service for managing vault storage structure.
/// Directory structure:
/// .vault/{filepath-hash}/
/// ├── meta.json          (git 추적 X)
/// ├── extracted.md       (git 추적 X) - raw extraction output
/// ├── images/            (git 추적 X)
/// │   └── manifest.json
/// └── vault/             (git 추적 O)
///     ├── .git/
///     ├── refined.md     - LLM-refined content with image descriptions
///     ├── append-text.md
///     └── qa.md
/// </summary>
public interface IVaultStorageService
{
    /// <summary>
    /// Gets the vault base path (.vault directory).
    /// </summary>
    string BasePath { get; }

    /// <summary>
    /// Initializes the vault directory structure for an entry.
    /// Creates: entry dir, vault/ subdir, entry metadata, and initializes git in vault/.
    /// </summary>
    Task InitializeEntryAsync(VaultEntry entry, CancellationToken ct = default);

    /// <summary>
    /// Stores raw extracted content to extracted.md (not git-tracked).
    /// </summary>
    Task StoreExtractedContentAsync(VaultEntry entry, string content, CancellationToken ct = default);

    /// <summary>
    /// Gets raw extracted content from extracted.md.
    /// </summary>
    Task<string?> GetExtractedContentAsync(VaultEntry entry, CancellationToken ct = default);

    /// <summary>
    /// Stores refined content to vault/refined.md.
    /// </summary>
    Task StoreRefinedContentAsync(VaultEntry entry, string content, CancellationToken ct = default);

    /// <summary>
    /// Gets refined content from vault/refined.md.
    /// </summary>
    Task<string?> GetRefinedContentAsync(VaultEntry entry, CancellationToken ct = default);

    /// <summary>
    /// Stores where stretches of the extracted text came from (pages, time ranges) beside extracted.md, keyed by the
    /// hash of the text they index. Null or no spans removes any stored set, so a re-extraction never leaves the
    /// previous document's locations behind.
    /// </summary>
    Task StoreContentSpansAsync(VaultEntry entry, ContentSpanSet? spans, CancellationToken ct = default);

    /// <summary>
    /// Gets the stored span set, or null when none was stored. The caller compares
    /// <see cref="ContentSpanSet.ContentHash"/> with the text it is about to chunk before trusting the offsets.
    /// </summary>
    Task<ContentSpanSet?> GetContentSpansAsync(VaultEntry entry, CancellationToken ct = default);

    /// <summary>
    /// Stores the document's tables beside extracted.md. An empty list removes any stored set, so a re-extraction never
    /// leaves the previous document's tables behind.
    /// </summary>
    Task StoreTablesAsync(VaultEntry entry, IReadOnlyList<TableArtifact> tables, CancellationToken ct = default);

    /// <summary>
    /// Gets the stored tables in document order, or an empty list when the entry has none.
    /// </summary>
    Task<IReadOnlyList<TableArtifact>> GetTablesAsync(VaultEntry entry, CancellationToken ct = default);

    /// <summary>
    /// Stores extracted images to images/ directory.
    /// </summary>
    Task StoreImagesAsync(VaultEntry entry, IEnumerable<ImageArtifact> images, CancellationToken ct = default);

    /// <summary>
    /// Gets all images from images/ directory.
    /// </summary>
    Task<IReadOnlyList<ImageArtifact>> GetImagesAsync(VaultEntry entry, CancellationToken ct = default);

    /// <summary>
    /// Lists the image manifest without reading image bytes — the form used to decide which images
    /// still need description. Returns an empty list when the entry has no images.
    /// </summary>
    Task<IReadOnlyList<VaultImage>> GetImageManifestAsync(VaultEntry entry, CancellationToken ct = default);

    /// <summary>
    /// Persists a description for a single image in the manifest, leaving the other entries and the
    /// stored image files untouched. This is what makes enrichment idempotent across re-runs: a
    /// described image is never offered to the enricher again. Clears any prior
    /// <see cref="VaultImage.LastEnrichmentFailure"/> recorded for this image.
    /// </summary>
    /// <returns>False when the entry has no manifest or no image with that id.</returns>
    Task<bool> SetImageDescriptionAsync(VaultEntry entry, string imageId, string description, CancellationToken ct = default);

    /// <summary>
    /// Records that an enrichment attempt for this image failed, persisting the attempt count so it
    /// survives a process restart. The caller (the pipeline, which owns retry policy) decides
    /// <paramref name="isPermanent"/> — typically once <paramref name="attemptCount"/> reaches a
    /// configured ceiling — and the scan loop skips images marked permanent instead of retrying them
    /// every cycle.
    /// </summary>
    /// <returns>False when the entry has no manifest or no image with that id.</returns>
    Task<bool> SetImageEnrichmentFailureAsync(
        VaultEntry entry,
        string imageId,
        string reason,
        int attemptCount,
        bool isPermanent,
        CancellationToken ct = default);

    /// <summary>
    /// Records that the enricher looked at this image and found nothing to describe
    /// (<see cref="VaultImage.NothingToDescribe"/>), and clears any prior <see cref="VaultImage.LastEnrichmentFailure"/>.
    /// </summary>
    /// <returns>False when the entry has no manifest or no image with that id.</returns>
    Task<bool> SetImageNothingToDescribeAsync(VaultEntry entry, string imageId, CancellationToken ct = default);

    /// <summary>
    /// Records which images the vault's selection leaves out (<see cref="VaultImage.NotSelected"/>): exactly the images
    /// in <paramref name="imageIds"/> are marked, every other image of the entry is unmarked. Nothing is written when the
    /// manifest already says so, or when the entry has none.
    /// </summary>
    Task SetImagesNotSelectedAsync(VaultEntry entry, IReadOnlyCollection<string> imageIds, CancellationToken ct = default);

    /// <summary>
    /// Gets all text content from vault/ directory (refined.md + append-text.md + qa.md).
    /// </summary>
    Task<VaultTextContent> GetAllVaultContentAsync(VaultEntry entry, CancellationToken ct = default);

    /// <summary>
    /// Stores user-appended text to vault/append-text.md.
    /// </summary>
    Task StoreAppendTextAsync(VaultEntry entry, string content, CancellationToken ct = default);

    /// <summary>
    /// Stores QA content to vault/qa.md.
    /// </summary>
    Task StoreQaContentAsync(VaultEntry entry, string content, CancellationToken ct = default);

    /// <summary>
    /// Deletes all storage for an entry.
    /// </summary>
    Task DeleteEntryStorageAsync(VaultEntry entry, CancellationToken ct = default);

    /// <summary>
    /// Moves an entry's whole storage directory — record, artifacts, images and the git-tracked <c>vault/</c> folder with
    /// its history — to the directory of <paramref name="destinationFilepathHash"/>. The entry record itself is not
    /// changed; the caller relocates and saves it.
    /// </summary>
    /// <exception cref="InvalidOperationException">The destination directory already exists.</exception>
    /// <exception cref="DirectoryNotFoundException">The entry has no storage directory.</exception>
    Task MoveEntryStorageAsync(VaultEntry entry, string destinationFilepathHash, CancellationToken ct = default);

    /// <summary>
    /// Gets total storage size for an entry.
    /// </summary>
    Task<long> GetStorageSizeAsync(VaultEntry entry, CancellationToken ct = default);

    /// <summary>
    /// Checks if entry storage exists.
    /// </summary>
    bool EntryStorageExists(VaultEntry entry);

    /// <summary>
    /// Lists all entry directories in the vault.
    /// </summary>
    IEnumerable<string> ListEntryDirectories();
}

/// <summary>
/// Combined text content from vault/ directory.
/// </summary>
public sealed class VaultTextContent
{
    /// <summary>
    /// Content from refined.md.
    /// </summary>
    public string? RefinedContent { get; init; }

    /// <summary>
    /// Content from append-text.md.
    /// </summary>
    public string? AppendText { get; init; }

    /// <summary>
    /// Content from qa.md.
    /// </summary>
    public string? QaContent { get; init; }

    /// <summary>
    /// Gets combined content for chunking/indexing.
    /// </summary>
    public string GetCombinedContent()
    {
        var parts = new List<string>();

        if (!string.IsNullOrWhiteSpace(RefinedContent))
            parts.Add(RefinedContent);

        if (!string.IsNullOrWhiteSpace(AppendText))
            parts.Add($"\n\n---\n\n## Additional Notes\n\n{AppendText}");

        if (!string.IsNullOrWhiteSpace(QaContent))
            parts.Add($"\n\n---\n\n## Q&A\n\n{QaContent}");

        return string.Join("", parts);
    }

    /// <summary>
    /// Checks if any content exists.
    /// </summary>
    public bool HasContent => !string.IsNullOrWhiteSpace(RefinedContent)
                              || !string.IsNullOrWhiteSpace(AppendText)
                              || !string.IsNullOrWhiteSpace(QaContent);
}

/// <summary>
/// Represents an extracted image.
/// </summary>
public sealed class ImageArtifact
{
    public string Id { get; init; } = string.Empty;
    public byte[] Data { get; init; } = [];
    public string ContentType { get; init; } = "application/octet-stream";

    /// <summary>
    /// Description produced by an <see cref="IVaultImageEnricher"/>, once one has succeeded for
    /// this image. Null while the image is still pending description (or when no enricher is
    /// registered).
    /// </summary>
    public string? Description { get; init; }

    /// <summary>
    /// Alt text or caption carried by the source document, when the reader reports one.
    /// </summary>
    public string? AltText { get; init; }

    /// <summary>
    /// The name the extracted text refers to the image by (<c>![](image3.png)</c> in a Word, PowerPoint or Excel
    /// document's Markdown), when the reader reports one. <see cref="Id"/> is the document's own resource id and
    /// names the stored file, so a reference in the text maps to the stored image through this value. Null when the
    /// reader gives no such name.
    /// </summary>
    public string? ReferenceName { get; init; }

    /// <summary>
    /// The page the image is drawn on (1-based), when the source document has pages and its reader reports it (a PDF
    /// page, a presentation's slide). For an image shown on several pages, the first; see <see cref="PageNumbers"/>.
    /// </summary>
    public int? PageNumber { get; init; }

    /// <summary>
    /// Every page that shows the image, ascending — a picture a presentation reuses on several slides lists each slide.
    /// When the reader knows a single page this is <see cref="PageNumber"/> alone; empty when the page is unknown.
    /// </summary>
    public IReadOnlyList<int> PageNumbers { get; init; } = [];

    /// <summary>
    /// The image is on a page whose text was replaced by a read of the rendered page (FileFlux page reading): what it
    /// shows is already in the text, so it is not offered to the image enricher.
    /// </summary>
    public bool ReadAsPage { get; init; }

    /// <summary>The image is a picture of a whole page or slide the extractor rendered, not one the document embeds.</summary>
    public bool IsRenderedPage { get; init; }

    /// <summary>Width in pixels; 0 when the reader does not report it and the bytes do not say.</summary>
    public int Width { get; init; }

    /// <summary>Height in pixels; 0 when the reader does not report it and the bytes do not say.</summary>
    public int Height { get; init; }
}

/// <summary>
/// A table of a document, as structured rows. Stored per entry (rebuilt on re-extraction, removed with the entry) and
/// read with <see cref="IVault.GetTablesAsync"/>; the chunks holding its rows carry its <see cref="Id"/>
/// (<c>table_id</c>).
/// </summary>
public sealed class TableArtifact
{
    /// <summary>
    /// Identifier within the entry, from the table's position (<c>t000</c>, <c>t001</c>, …): stable across
    /// re-extraction of the same document and across a move. Pair it with the entry (<c>document_id</c>) for a key
    /// across documents — tables are never matched by their column set.
    /// </summary>
    public required string Id { get; init; }

    /// <summary>0-based position of the table in the document.</summary>
    public int Index { get; init; }

    /// <summary>The <see cref="Id"/> of the table at <paramref name="index"/> within its entry.</summary>
    public static string IdFor(int index) => string.Create(System.Globalization.CultureInfo.InvariantCulture, $"t{index:D3}");

    /// <summary>Cell text by row and column; every row is as wide as the table.</summary>
    public IReadOnlyList<IReadOnlyList<string>> Rows { get; init; } = [];

    /// <summary>How many leading rows are header rows (0 when the table has none).</summary>
    public int HeaderRows { get; init; }

    /// <summary>The page the table is on (1-based) — for a workbook, the sheet's position.</summary>
    public int? PageNumber { get; init; }

    /// <summary>The section the table belongs to when the format has named sections (a worksheet's name).</summary>
    public string? Section { get; init; }

    /// <summary>Caption or title the source attached to the table, when the reader found one.</summary>
    public string? Caption { get; init; }

    /// <summary>
    /// How sure the reader is of the structure (0–1). A table read from document structure (Office, HWP) is 1; one
    /// inferred from page layout (PDF) is lower, and its header flag is the parser's default rather than a detection.
    /// </summary>
    public double Confidence { get; init; } = 1.0;

    /// <summary>How the reader found the table (<c>Structured</c>, <c>Heuristic</c>, …).</summary>
    public string? DetectionMethod { get; init; }

    /// <summary>Cells that span several rows or columns; their text sits in the first position.</summary>
    public IReadOnlyList<TableCellSpan> MergedCells { get; init; } = [];

    /// <summary>The column labels: the last header row, or empty when the table has no header.</summary>
    public IReadOnlyList<string> Columns => HeaderRows > 0 && Rows.Count >= HeaderRows ? Rows[HeaderRows - 1] : [];
}

/// <summary>A merged cell: 0-based, inclusive row and column bounds.</summary>
public sealed record TableCellSpan(int StartRow, int EndRow, int StartColumn, int EndColumn);

/// <summary>
/// A stored image as recorded in the vault's image manifest, without its bytes — the listing form
/// used to decide which images still need description.
/// </summary>
public sealed class VaultImage
{
    /// <summary>Stable image identifier within the document (e.g. <c>img_000</c>).</summary>
    public required string Id { get; init; }

    /// <summary>Absolute path to the stored image file.</summary>
    public required string FilePath { get; init; }

    /// <summary>File name of the stored image, relative to the entry's images directory.</summary>
    public required string FileName { get; init; }

    public required string ContentType { get; init; }

    /// <summary>Description produced by an enricher, or null while still pending.</summary>
    public string? Description { get; init; }

    /// <summary>Alt text carried by the source document, when the reader reported one.</summary>
    public string? AltText { get; init; }

    /// <summary>
    /// The name the extracted text refers to the image by (<see cref="ImageArtifact.ReferenceName"/>), or null in a
    /// manifest written before it was recorded or when the reader gave none - a re-memorize records it.
    /// </summary>
    public string? ReferenceName { get; init; }

    /// <summary>
    /// The page the image is drawn on (1-based), when the source document has pages and its reader reported it (a PDF
    /// page, a presentation's slide); for an image shown on several pages, the first. Null in a manifest written before
    /// it was recorded - a re-memorize records it.
    /// </summary>
    public int? PageNumber { get; init; }

    /// <summary>
    /// Every page that shows the image, ascending (a reused slide picture lists each slide); <see cref="PageNumber"/>
    /// alone when it is the only page, empty when unknown.
    /// </summary>
    public IReadOnlyList<int> PageNumbers { get; init; } = [];

    /// <summary>
    /// The image is on a page whose text was replaced by a read of the rendered page: what it shows is already in the
    /// entry's text, so the pipeline does not offer it to the image enricher and it does not count as pending.
    /// </summary>
    public bool ReadAsPage { get; init; }

    /// <summary>
    /// The image is a picture of a whole page or slide the extractor rendered
    /// (<see cref="Options.FileVaultOptions.PageRendering"/>, <see cref="Options.FileVaultOptions.SlideRendering"/>), not one
    /// the document embeds.
    /// </summary>
    public bool IsRenderedPage { get; init; }

    /// <summary>Width in pixels; 0 when unknown (a format whose size is not read, or a manifest written before it was recorded).</summary>
    public int Width { get; init; }

    /// <summary>Height in pixels; 0 when unknown, as <see cref="Width"/>.</summary>
    public int Height { get; init; }

    /// <summary>Size of the stored file in bytes.</summary>
    public long Size { get; init; }

    /// <summary>
    /// <see cref="Options.FileVaultOptions.SelectImagesForEnrichment"/> rejected the image on the last run: it was not
    /// offered to the image enricher, and it is neither pending nor failed.
    /// </summary>
    public bool NotSelected { get; init; }

    /// <summary>
    /// The image enricher looked at the image and found nothing to describe
    /// (<see cref="VaultImageDescription.NothingToDescribe"/>): it is neither pending nor failed and is not offered
    /// again. Kept as long as a description is - an entry removed and memorized anew, or a changed image, starts over.
    /// </summary>
    public bool NothingToDescribe { get; init; }

    /// <summary>True once a description has been persisted for this image.</summary>
    public bool IsDescribed => !string.IsNullOrWhiteSpace(Description);

    /// <summary>
    /// The most recent enrichment failure for this image, or null if it has never failed (or last
    /// failed before a description was later persisted, which clears this). Survives process
    /// restarts — this is what lets the scan loop stop retrying an image that will never succeed
    /// instead of re-offering it every cycle for the life of the process.
    /// </summary>
    public EnrichmentFailure? LastEnrichmentFailure { get; init; }
}

/// <summary>
/// A persisted record of a failed <see cref="IVaultImageEnricher"/> attempt for one image.
/// </summary>
public sealed class EnrichmentFailure
{
    /// <summary>The enricher's exception message, or a fixed reason when it returned null instead of
    /// throwing.</summary>
    public required string Reason { get; init; }

    /// <summary>Consecutive failures for this image since its last successful description.</summary>
    public int AttemptCount { get; init; }

    /// <summary>
    /// True once <see cref="AttemptCount"/> reached the pipeline's configured ceiling
    /// (<c>FileVaultOptions.MaxImageEnrichmentAttempts</c>). The scan loop skips a permanently-failed
    /// image instead of offering it to the enricher again.
    /// </summary>
    public bool IsPermanent { get; init; }

    /// <summary>When this failure was recorded.</summary>
    public DateTimeOffset LastAttemptAt { get; init; }
}

/// <summary>
/// A stretch of extracted text, <c>[Start, End)</c> in character offsets, and where it came from in the source.
/// </summary>
/// <param name="Start">Offset of the first character.</param>
/// <param name="End">Offset one past the last character.</param>
public sealed record ContentSpan(int Start, int End)
{
    /// <summary>1-based page number, for paginated sources.</summary>
    public int? Page { get; init; }

    /// <summary>Start of the stretch in a timed source (audio, video).</summary>
    public TimeSpan? StartTime { get; init; }

    /// <summary>End of the stretch in a timed source.</summary>
    public TimeSpan? EndTime { get; init; }

    /// <summary>
    /// The text was read from a picture of the page by a model (<see cref="Options.FileVaultOptions.PageReading"/>), not
    /// from the document's own text. Chunks from such a page say so in their metadata (<c>pages_read_from_image</c>).
    /// </summary>
    [System.Text.Json.Serialization.JsonIgnore(Condition = System.Text.Json.Serialization.JsonIgnoreCondition.WhenWritingDefault)]
    public bool ReadFromImage { get; init; }
}

/// <summary>Spans over one text, and the hash of that text (SHA-256, lowercase hex of its UTF-8 bytes).</summary>
/// <param name="ContentHash">Hash of the text the offsets index.</param>
/// <param name="Spans">The spans.</param>
public sealed record ContentSpanSet(string ContentHash, IReadOnlyList<ContentSpan> Spans)
{
    /// <summary>Hashes a text the way <see cref="ContentHash"/> is computed.</summary>
    public static string Hash(string text) =>
        Convert.ToHexStringLower(System.Security.Cryptography.SHA256.HashData(System.Text.Encoding.UTF8.GetBytes(text)));

    /// <summary>Creates a set over <paramref name="text"/>.</summary>
    public static ContentSpanSet For(string text, IReadOnlyList<ContentSpan> spans) => new(Hash(text), spans);
}
