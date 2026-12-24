using System.Globalization;

namespace FluxFeed.Services;

/// <summary>Page numbers as compact ranges: <c>1-3,7</c>.</summary>
internal static class PageRanges
{
    /// <summary>The distinct pages, ascending, consecutive ones joined; null when there is none.</summary>
    public static string? Format(IEnumerable<int> pages)
    {
        var parts = new List<string>();
        int? start = null;
        var end = 0;
        foreach (var page in pages.Distinct().Order())
        {
            if (start is not null && page == end + 1)
            {
                end = page;
                continue;
            }

            Close();
            start = end = page;
        }

        Close();
        return parts.Count > 0 ? string.Join(",", parts) : null;

        void Close()
        {
            if (start is { } first)
                parts.Add(first == end
                    ? first.ToString(CultureInfo.InvariantCulture)
                    : string.Create(CultureInfo.InvariantCulture, $"{first}-{end}"));
        }
    }
}
