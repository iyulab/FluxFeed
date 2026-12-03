namespace FluxFeed.Domain.Exceptions;

/// <summary>
/// The keyword index did not hold every chunk a keyword-index repair wrote to it from the vector leg. The entry would
/// keep auditing as mismatched, so the repair reports it as a failure (inside <see cref="KeywordIndexRepairException"/>)
/// instead of counting it as repaired.
/// </summary>
/// <remarks>
/// <see cref="MissingChunkIds"/> are the entry's vector rows that the keyword leg still does not hold. They can be
/// removed from the vector leg, or the entry can be memorized again.
/// </remarks>
public sealed class KeywordLegShortfallException : Exception
{
    /// <summary>Creates the exception for one entry.</summary>
    /// <param name="filepathHash">The entry's document id in the index.</param>
    /// <param name="missingChunkIds">The chunk ids the vector leg holds and the keyword leg did not keep.</param>
    public KeywordLegShortfallException(string filepathHash, IReadOnlyList<string> missingChunkIds)
        : base(BuildMessage(filepathHash, missingChunkIds))
    {
        FilepathHash = filepathHash;
        MissingChunkIds = missingChunkIds;
    }

    /// <summary>The entry's document id in the index.</summary>
    public string FilepathHash { get; }

    /// <summary>The chunk ids the vector leg holds and the keyword leg did not keep after the rewrite.</summary>
    public IReadOnlyList<string> MissingChunkIds { get; }

    private static string BuildMessage(string filepathHash, IReadOnlyList<string> missingChunkIds) =>
        $"The keyword index did not keep {missingChunkIds.Count} chunk(s) of document {filepathHash} that were written to it " +
        $"from the vector store ({string.Join(", ", missingChunkIds.Take(5))}{(missingChunkIds.Count > 5 ? ", ..." : string.Empty)}). " +
        "The entry still audits as mismatched.";
}
