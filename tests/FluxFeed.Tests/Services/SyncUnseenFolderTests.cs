using AwesomeAssertions;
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
/// A share that is not connected and a volume that is not mounted look like a folder whose files were all deleted. A sync
/// that removes orphans must tell the two apart: what it could not see is kept and named, what it saw missing is removed.
/// </summary>
public sealed class SyncUnseenFolderTests : IDisposable
{
    private readonly string _root = Path.Combine(Path.GetTempPath(), "fluxfeed-unseen-" + Guid.NewGuid().ToString("N"));
    private readonly IVaultQueueService _queue = Substitute.For<IVaultQueueService>();
    private readonly FileVaultOptions _options;
    private readonly VaultManager _vault;

    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    public SyncUnseenFolderTests()
    {
        Directory.CreateDirectory(_root);
        _options = new FileVaultOptions
        {
            VaultBasePath = Path.Combine(_root, ".vault"),
            EnableRealTimeWatch = false,
            AutoCleanupOrphans = true,
        };
        var git = Substitute.For<IGitService>();
        var hasher = new ContentHasher();
        var storage = new VaultStorageService(NullLogger<VaultStorageService>.Instance, git, MsOptions.Create(_options));
        var pipeline = new VaultPipeline(git, hasher, storage, NullLogger<VaultPipeline>.Instance,
            extractor: null, chunker: null, vectorStore: null, embeddingService: null);
        _vault = new VaultManager(hasher, git, pipeline, _queue, Substitute.For<IFileWatcherService>(), storage,
            NullLogger<VaultManager>.Instance, MsOptions.Create(_options));
    }

    [Fact]
    public async Task A_folder_that_is_gone_keeps_its_entries_and_is_named()
    {
        var share = await WatchedWithEntriesAsync("share", "a.md", "b.md");
        Directory.Delete(share, recursive: true);

        var result = await _vault.SyncAsync(Ct);

        Removed().Should().BeEmpty();
        result.OrphansDetected.Should().Be(0);
        result.HeldFolders.Should().Equal(new HeldFolder(share, FolderHoldReason.NotReadable, 2));
        result.Errors.Should().ContainSingle().Which.FilePath.Should().Be(share);
    }

    [Fact]
    public async Task A_folder_that_holds_no_file_keeps_its_entries_and_is_named()
    {
        var mount = await WatchedWithEntriesAsync("mount", "a.md", "b.md");
        Delete(mount, "a.md", "b.md");

        var result = await _vault.SyncAsync(Ct);

        Removed().Should().BeEmpty();
        result.HeldFolders.Should().Equal(new HeldFolder(mount, FolderHoldReason.Empty, 2));
        result.IsSuccess.Should().BeTrue();
    }

    [Fact]
    public async Task Files_deleted_from_a_folder_that_still_holds_others_are_removed()
    {
        var docs = await WatchedWithEntriesAsync("docs", "a.md", "b.md", "c.md");
        Delete(docs, "a.md", "b.md");

        var result = await _vault.SyncAsync(Ct);

        Removed().Should().BeEquivalentTo(Path.Combine(docs, "a.md"), Path.Combine(docs, "b.md"));
        result.OrphansDetected.Should().Be(2);
        result.HeldFolders.Should().BeEmpty();
    }

    [Fact]
    public async Task One_unseen_folder_does_not_hold_back_another()
    {
        var share = await WatchedWithEntriesAsync("share", "a.md");
        var docs = await WatchedWithEntriesAsync("docs", "b.md", "c.md");
        Directory.Delete(share, recursive: true);
        Delete(docs, "b.md");

        var result = await _vault.SyncAsync(Ct);

        Removed().Should().Equal(Path.Combine(docs, "b.md"));
        result.HeldFolders.Select(f => f.Path).Should().Equal(share);
    }

    [Fact]
    public async Task A_nested_watched_folder_that_is_gone_is_held_although_its_parent_was_scanned()
    {
        var docs = await WatchedWithEntriesAsync("docs", "a.md");
        var nested = await WatchedWithEntriesAsync(Path.Combine("docs", "share"), "b.md");
        Directory.Delete(nested, recursive: true);

        var result = await _vault.SyncAsync(Ct);

        Directory.Exists(docs).Should().BeTrue();
        Removed().Should().BeEmpty();
        result.HeldFolders.Should().Equal(new HeldFolder(nested, FolderHoldReason.NotReadable, 1));
    }

    [Theory]
    [InlineData(true, FolderHoldReason.NotReadable)]
    [InlineData(false, FolderHoldReason.Empty)]
    public async Task A_paused_folder_is_held_too(bool gone, FolderHoldReason reason)
    {
        var share = await WatchedWithEntriesAsync("share", "a.md");
        await _vault.PauseWatchingAsync((await _vault.GetAllWatchedFoldersAsync(Ct)).Single().Id, Ct);
        Delete(share, "a.md");
        if (gone)
            Directory.Delete(share);

        (await _vault.SyncAsync(Ct)).HeldFolders.Should().Equal(new HeldFolder(share, reason, 1));

        Removed().Should().BeEmpty();
    }

    [Fact]
    public async Task A_folder_registered_without_its_subfolders_and_with_a_trailing_separator_is_held_too()
    {
        var share = await WatchedWithEntriesAsync("share", "a.md");
        await _vault.RemoveWatchedFolderAsync((await _vault.GetAllWatchedFoldersAsync(Ct)).Single().Id, ct: Ct);
        await _vault.AddWatchedFolderAsync(share + Path.DirectorySeparatorChar, isRecursive: false, ct: Ct);
        Delete(share, "a.md");

        (await _vault.SyncAsync(Ct)).HeldFolders.Should().ContainSingle().Which.EntryCount.Should().Be(1);

        Removed().Should().BeEmpty();
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task What_a_sweep_cannot_see_is_not_marked_deleted(bool gone)
    {
        var share = await WatchedWithEntriesAsync("share", "a.md");
        var docs = await WatchedWithEntriesAsync("docs", "b.md", "c.md");
        Delete(share, "a.md");
        if (gone)
            Directory.Delete(share);
        Delete(docs, "b.md");

        await _vault.SyncAsync(Ct);
        await _vault.DetectChangesAsync(Ct);

        (await _vault.ListByStatusAsync(SyncStatus.SourceDeleted, Ct)).Select(e => e.SourcePath)
            .Should().Equal(Path.Combine(docs, "b.md"));
    }

    [Fact]
    public async Task A_removal_in_progress_keeps_its_state()
    {
        var docs = await WatchedWithEntriesAsync("docs", "a.md", "b.md");
        var entry = (await _vault.GetAsync(Path.Combine(docs, "a.md"), Ct))!;
        entry.MarkRemovalPartial("Vector");
        entry.SaveMetadata();
        Delete(docs, "a.md");

        await _vault.SyncAsync(Ct);

        (await _vault.GetAsync(entry.SourcePath, Ct))!.SyncStatus.Should().Be(SyncStatus.RemovalPartial);
    }

    [Fact]
    public async Task Asked_for_explicitly_the_kept_entries_are_removed()
    {
        var share = await WatchedWithEntriesAsync("share", "a.md");
        Directory.Delete(share, recursive: true);

        (await _vault.CleanupOrphanedEntriesAsync(Ct)).Should().Be(1);

        Removed().Should().Equal(Path.Combine(share, "a.md"));
    }

    private async Task<string> WatchedWithEntriesAsync(string folder, params string[] files)
    {
        var path = Path.Combine(_root, folder);
        Directory.CreateDirectory(path);
        foreach (var file in files)
        {
            var source = Path.Combine(path, file);
            await File.WriteAllTextAsync(source, "content", Ct);
            VaultEntry.Create(source, _options.VaultBasePath!).SaveMetadata();
        }
        await _vault.AddWatchedFolderAsync(path, ct: Ct);
        return path;
    }

    private static void Delete(string folder, params string[] files)
    {
        foreach (var file in files)
            File.Delete(Path.Combine(folder, file));
    }

    private List<string> Removed() =>
        _queue.ReceivedCalls()
            .Where(c => c.GetMethodInfo().Name == nameof(IVaultQueueService.EnqueueRemoveAsync))
            .Select(c => (string)c.GetArguments()[1]!)
            .ToList();

    public void Dispose()
    {
        try { Directory.Delete(_root, recursive: true); } catch (IOException) { /* best effort */ }
    }
}
