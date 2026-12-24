namespace FluxFeed.Interfaces;

/// <summary>
/// Consumer-supplied describer for images extracted from a document.
/// <para>
/// This is the one piece a consuming application owns — <b>which</b> vision model, prompt, language
/// and cost policy produce the description. Everything around it belongs to the vault pipeline:
/// when the enricher is called, which images are still pending, idempotence across re-runs, retry
/// of the images that failed, how descriptions reach the index, and how a chunk declares that it
/// came from an image.
/// </para>
/// <para>
/// Registering an implementation is optional. Without one the pipeline behaves exactly as before —
/// images are still extracted and stored, they are simply not described.
/// </para>
/// </summary>
public interface IVaultImageEnricher
{
    /// <summary>
    /// Produces a description of the requested image, suitable for indexing and retrieval.
    /// </summary>
    /// <returns>
    /// The description (a string converts to one); <see cref="VaultImageDescription.NothingToDescribe"/> when the
    /// image was looked at and holds nothing worth describing, which settles it as a description does; or <c>null</c>
    /// to report "not this time". A null return is treated as a retryable failure: the image stays pending and is
    /// offered again on the next memorize or refresh, while the images that did succeed are persisted and never
    /// re-described. Throwing has the same effect for this image and does not abort the other images or the memorize.
    /// </returns>
    Task<VaultImageDescription?> DescribeAsync(VaultImageDescriptionRequest request, CancellationToken ct = default);
}

/// <summary>
/// What an <see cref="IVaultImageEnricher"/> says about an image it looked at: its description, or that there is
/// nothing to describe.
/// </summary>
public sealed class VaultImageDescription
{
    private VaultImageDescription(string? text) => Text = text;

    /// <summary>
    /// The image was looked at and holds nothing worth indexing (a bullet, a gradient, an empty background). It is
    /// recorded as <see cref="VaultImage.NothingToDescribe"/>: not a failure, not pending, and not offered again.
    /// </summary>
    public static VaultImageDescription NothingToDescribe { get; } = new(null);

    /// <summary>The description, or null for <see cref="NothingToDescribe"/>.</summary>
    public string? Text { get; }

    /// <summary>
    /// A description with this text. A null text converts to null ("not this time"); an empty one is a description
    /// without content, which the pipeline treats the same way - it never means <see cref="NothingToDescribe"/>.
    /// </summary>
    public static VaultImageDescription? FromString(string? text) => text is null ? null : new VaultImageDescription(text);

    /// <inheritdoc cref="FromString"/>
    public static implicit operator VaultImageDescription?(string? text) => FromString(text);
}

/// <summary>
/// An image to describe, together with the document context the pipeline can supply for the prompt.
/// </summary>
public sealed class VaultImageDescriptionRequest
{
    /// <summary>The stored image itself.</summary>
    public required VaultImage Image { get; init; }

    /// <summary>
    /// Path of the source document this image was extracted from — useful as prompt context
    /// ("this figure comes from a quotation sheet").
    /// </summary>
    public required string SourcePath { get; init; }

    /// <summary>
    /// Full extracted text of the source document, so the enricher can build surrounding context
    /// for the prompt. Null when the document has no text layer (a scanned document — the very case
    /// where the image <em>is</em> the content).
    /// <para>
    /// Character-offset anchoring of an image inside this text is deliberately not offered: only the
    /// HTML reader reports a real position while the Office readers report 0, so an offset would
    /// silently mis-anchor for most formats.
    /// </para>
    /// </summary>
    public string? DocumentText { get; init; }
}
