using AwesomeAssertions;
using FluxFeed.Services;
using Microsoft.Extensions.Logging.Abstractions;
using Xunit;

namespace FluxFeed.Tests.Services;

public class GitServiceTests : IDisposable
{
    private readonly GitService _git;
    private readonly RecordingLogger _log = new();
    private readonly string _repoDir;

    public GitServiceTests()
    {
        _git = new GitService(_log);
        _repoDir = Path.Combine(Path.GetTempPath(), "GitServiceTests_" + Guid.NewGuid().ToString("N"));
    }

    [Fact]
    public async Task DiffLastChangeAsync_NoCommitsYet_ReturnsEmptyWithoutWarnings()
    {
        // A fresh entry whose memorize failed before its first commit is a normal state, not a
        // damaged repository: no "git command failed" must leak into the consumer's log.
        await _git.InitAsync(_repoDir, TestContext.Current.CancellationToken);

        var diff = await _git.DiffLastChangeAsync(_repoDir, ct: TestContext.Current.CancellationToken);

        diff.Should().BeEmpty();
        _log.Warnings.Should().BeEmpty();
    }

    [Theory]
    [InlineData("[commit]\n\tgpgsign = true\n[gpg]\n\tprogram = no-such-signing-program\n")]
    [InlineData("[core]\n\thooksPath = HOOKS\n")]
    [InlineData("[core]\n\texcludesFile = IGNORE\n")]
    [InlineData("[core]\n\tautocrlf = true\n\tsafecrlf = true\n")]
    [InlineData("[diff]\n\texternal = no-such-diff-program\n")]
    public async Task The_users_git_settings_do_not_apply_to_the_vault(string userSettings)
    {
        // The settings a developer's machine or a company image sets for every repository. They go into the vault's own
        // configuration here, which outranks the global one, so that the test does not touch the machine's.
        var ct = TestContext.Current.CancellationToken;
        await _git.InitAsync(_repoDir, ct);
        var hooks = Directory.CreateDirectory(Path.Combine(_repoDir, ".git", "company-hooks")).FullName;
        var hook = Path.Combine(hooks, "commit-msg");
        await File.WriteAllTextAsync(hook, "#!/bin/sh\nexit 1\n", ct);
        if (!OperatingSystem.IsWindows())
            File.SetUnixFileMode(hook, UnixFileMode.UserRead | UnixFileMode.UserWrite | UnixFileMode.UserExecute);
        var ignore = Path.Combine(_repoDir, ".git", "ignore");
        await File.WriteAllTextAsync(ignore, "*.md\n", ct);
        await File.AppendAllTextAsync(Path.Combine(_repoDir, ".git", "config"),
            userSettings.Replace("HOOKS", hooks.Replace('\\', '/')).Replace("IGNORE", ignore.Replace('\\', '/')), ct);

        await File.WriteAllTextAsync(Path.Combine(_repoDir, "refined.md"), "one\ntwo\n", ct);
        var commit = await _git.CommitAsync(_repoDir, "v1", ct);

        commit.Should().NotBeNull();
        (await _git.ShowFileAsync(_repoDir, "HEAD", "refined.md", ct)).Should().Contain("two");
        (await _git.DiffLastChangeAsync(_repoDir, ct: ct)).Should().Contain("+two");
    }

    [Fact]
    public async Task DiffLastChangeAsync_FirstCommit_DoesNotLogWarnings()
    {
        await _git.InitAsync(_repoDir, TestContext.Current.CancellationToken);
        await File.WriteAllTextAsync(Path.Combine(_repoDir, "refined.md"), "v1 content", TestContext.Current.CancellationToken);
        await _git.CommitAsync(_repoDir, "v1", TestContext.Current.CancellationToken);

        var diff = await _git.DiffLastChangeAsync(_repoDir, ct: TestContext.Current.CancellationToken);

        diff.Should().Contain("+v1 content");
        _log.Warnings.Should().BeEmpty(because: "HEAD~1 is probed, not tried-and-failed");
    }

    [Theory]
    [InlineData(false)] // the vault's first commit: no HEAD yet
    [InlineData(true)]  // a later commit
    public async Task CommitAsync_WhenGitCannotCommit_ThrowsAnIOExceptionCarryingGitsError(bool hasEarlierCommit)
    {
        // Another git process holding the index lock is the common way a commit fails. It used to surface as an
        // ArgumentOutOfRangeException from slicing `rev-parse HEAD`'s output, which hid git's message and was classed
        // as a failure no retry can fix.
        var ct = TestContext.Current.CancellationToken;
        await _git.InitAsync(_repoDir, ct);
        if (hasEarlierCommit)
        {
            await File.WriteAllTextAsync(Path.Combine(_repoDir, "refined.md"), "v1", ct);
            await _git.CommitAsync(_repoDir, "v1", ct);
        }

        await File.WriteAllTextAsync(Path.Combine(_repoDir, "refined.md"), "v2", ct);
        await File.WriteAllTextAsync(Path.Combine(_repoDir, ".git", "index.lock"), "", ct);

        var act = () => _git.CommitAsync(_repoDir, "v2", ct);

        var ex = (await act.Should().ThrowExactlyAsync<IOException>()).Which;
        ex.Message.Should().Contain("index.lock");
        FluxFeed.Interfaces.MemorizeFailureClassifier.Classify(ex.GetType().Name)
            .Should().Be(FluxFeed.Interfaces.MemorizeFailureKind.Transient, "a held lock is released; the job is worth retrying");
    }

    [Fact]
    public async Task CommitAsync_ReturnsTheFullHash()
    {
        var ct = TestContext.Current.CancellationToken;
        await _git.InitAsync(_repoDir, ct);
        await File.WriteAllTextAsync(Path.Combine(_repoDir, "refined.md"), "v1", ct);

        var hash = await _git.CommitAsync(_repoDir, "v1", ct);

        hash.Should().MatchRegex("^[0-9a-f]{40}$");
    }

    [Fact]
    public async Task MissingGit_Default_FailsFastWithActionableMessage()
    {
        var git = new GitService(_log, Microsoft.Extensions.Options.Options.Create(new FluxFeed.Options.FileVaultOptions
        {
            GitExecutablePath = "git-that-does-not-exist-" + Guid.NewGuid().ToString("N")
        }));

        var act = () => git.InitAsync(_repoDir, TestContext.Current.CancellationToken);

        var ex = await act.Should().ThrowAsync<InvalidOperationException>();
        ex.Which.Message.Should().Contain("could not be started")
            .And.Contain("GitExecutablePath")
            .And.Contain("AllowMissingGit");
    }

    [Fact]
    public async Task MissingGit_AllowMissingGit_DegradesWithOneWarning()
    {
        var git = new GitService(_log, Microsoft.Extensions.Options.Options.Create(new FluxFeed.Options.FileVaultOptions
        {
            GitExecutablePath = "git-that-does-not-exist-" + Guid.NewGuid().ToString("N"),
            AllowMissingGit = true
        }));

        await git.InitAsync(_repoDir, TestContext.Current.CancellationToken);
        var diff = await git.DiffLastChangeAsync(_repoDir, ct: TestContext.Current.CancellationToken);

        git.IsAvailable.Should().BeFalse();
        diff.Should().BeEmpty();
        _log.Warnings.Should().ContainSingle(because: "the opt-in degraded mode announces itself exactly once");
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task A_git_that_is_slow_to_answer_is_not_a_missing_git(bool allowMissingGit)
    {
        var ct = TestContext.Current.CancellationToken;
        Directory.CreateDirectory(_repoDir);
        var git = NewGit(await WriteGitAsync("slow", OperatingSystem.IsWindows()
            ? "@ping -n 30 127.0.0.1 >nul"
            : "#!/bin/sh\nsleep 30\n", ct), allowMissingGit);

        git.IsAvailable.Should().BeTrue();
        _log.Warnings.Should().BeEmpty();
    }

    [Fact]
    public async Task A_git_that_answers_with_a_failure_is_a_missing_git()
    {
        // The placeholder some systems install in its place starts, and fails.
        var ct = TestContext.Current.CancellationToken;
        Directory.CreateDirectory(_repoDir);
        var git = NewGit(await WriteGitAsync("broken", OperatingSystem.IsWindows()
            ? "@exit /b 1"
            : "#!/bin/sh\nexit 1\n", ct), allowMissingGit: true, probeWait: TimeSpan.FromSeconds(60));

        git.IsAvailable.Should().BeFalse();
    }

    private GitService NewGit(string executable, bool allowMissingGit, TimeSpan? probeWait = null) =>
        new(_log, Microsoft.Extensions.Options.Options.Create(new FluxFeed.Options.FileVaultOptions
        {
            GitExecutablePath = executable,
            AllowMissingGit = allowMissingGit
        }))
        {
            ProbeWait = probeWait ?? TimeSpan.FromMilliseconds(200)
        };

    private async Task<string> WriteGitAsync(string name, string script, CancellationToken ct)
    {
        var path = Path.Combine(_repoDir, OperatingSystem.IsWindows() ? name + ".cmd" : name);
        await File.WriteAllTextAsync(path, script, ct);
        if (!OperatingSystem.IsWindows())
            File.SetUnixFileMode(path, UnixFileMode.UserRead | UnixFileMode.UserWrite | UnixFileMode.UserExecute);
        return path;
    }

    /// <summary>Captures warnings so tests can assert that a normal path stays silent.</summary>
    private sealed class RecordingLogger : Microsoft.Extensions.Logging.ILogger<GitService>
    {
        public List<string> Warnings { get; } = [];

        public IDisposable? BeginScope<TState>(TState state) where TState : notnull => null;
        public bool IsEnabled(Microsoft.Extensions.Logging.LogLevel logLevel) => true;

        public void Log<TState>(Microsoft.Extensions.Logging.LogLevel logLevel, Microsoft.Extensions.Logging.EventId eventId,
            TState state, Exception? exception, Func<TState, Exception?, string> formatter)
        {
            if (logLevel >= Microsoft.Extensions.Logging.LogLevel.Warning)
                Warnings.Add(formatter(state, exception));
        }
    }

    public void Dispose()
    {
        if (Directory.Exists(_repoDir))
        {
            try { Directory.Delete(_repoDir, recursive: true); } catch { /* best-effort cleanup */ }
        }

        GC.SuppressFinalize(this);
    }

    [Fact]
    public async Task ShowFileAsync_FileTrackedAtCommit_ReturnsThatCommitsContent()
    {
        await _git.InitAsync(_repoDir, TestContext.Current.CancellationToken);
        await File.WriteAllTextAsync(Path.Combine(_repoDir, "refined.md"), "v1 content", TestContext.Current.CancellationToken);
        var firstCommit = await _git.CommitAsync(_repoDir, "v1", TestContext.Current.CancellationToken);
        firstCommit.Should().NotBeNull();

        await File.WriteAllTextAsync(Path.Combine(_repoDir, "refined.md"), "v2 content", TestContext.Current.CancellationToken);
        await _git.CommitAsync(_repoDir, "v2", TestContext.Current.CancellationToken);

        var atFirstCommit = await _git.ShowFileAsync(_repoDir, firstCommit!, "refined.md", TestContext.Current.CancellationToken);

        atFirstCommit.Should().Be("v1 content");
    }

    [Fact]
    public async Task ShowFileAsync_FileNotYetPresentAtCommit_ReturnsNull()
    {
        await _git.InitAsync(_repoDir, TestContext.Current.CancellationToken);
        await File.WriteAllTextAsync(Path.Combine(_repoDir, "refined.md"), "v1 content", TestContext.Current.CancellationToken);
        var firstCommit = await _git.CommitAsync(_repoDir, "v1", TestContext.Current.CancellationToken);
        firstCommit.Should().NotBeNull();

        // append-text.md doesn't exist until a later commit
        await File.WriteAllTextAsync(Path.Combine(_repoDir, "append-text.md"), "notes", TestContext.Current.CancellationToken);
        await _git.CommitAsync(_repoDir, "add notes", TestContext.Current.CancellationToken);

        var atFirstCommit = await _git.ShowFileAsync(_repoDir, firstCommit!, "append-text.md", TestContext.Current.CancellationToken);

        atFirstCommit.Should().BeNull();
    }

    [Fact]
    public async Task ShowFileAsync_UnknownCommit_ReturnsNull()
    {
        await _git.InitAsync(_repoDir, TestContext.Current.CancellationToken);
        await File.WriteAllTextAsync(Path.Combine(_repoDir, "refined.md"), "v1 content", TestContext.Current.CancellationToken);
        await _git.CommitAsync(_repoDir, "v1", TestContext.Current.CancellationToken);

        var result = await _git.ShowFileAsync(_repoDir, "0000000000000000000000000000000000dead", "refined.md", TestContext.Current.CancellationToken);

        result.Should().BeNull();
    }

    // DiffAsync compares the working tree against the index/HEAD, so a caller
    // that auto-commits after every write (as VaultManager's Memorize/RefreshAsync does) sees an
    // empty diff almost every time -- the working tree is already clean by the time it checks.
    // DiffLastChangeAsync answers the actually-useful question ("what did the last commit change")
    // by comparing HEAD against its own parent instead.

    [Fact]
    public async Task DiffAsync_AfterCommit_ReturnsEmpty_WorkingTreeAlreadyClean()
    {
        await _git.InitAsync(_repoDir, TestContext.Current.CancellationToken);
        await File.WriteAllTextAsync(Path.Combine(_repoDir, "refined.md"), "v1 content", TestContext.Current.CancellationToken);
        await _git.CommitAsync(_repoDir, "v1", TestContext.Current.CancellationToken);

        var diff = await _git.DiffAsync(_repoDir, ct: TestContext.Current.CancellationToken);

        diff.Should().BeEmpty();
    }

    [Fact]
    public async Task DiffLastChangeAsync_SecondCommit_ShowsWhatChanged()
    {
        await _git.InitAsync(_repoDir, TestContext.Current.CancellationToken);
        await File.WriteAllTextAsync(Path.Combine(_repoDir, "refined.md"), "v1 content", TestContext.Current.CancellationToken);
        await _git.CommitAsync(_repoDir, "v1", TestContext.Current.CancellationToken);

        await File.WriteAllTextAsync(Path.Combine(_repoDir, "refined.md"), "v2 content", TestContext.Current.CancellationToken);
        await _git.CommitAsync(_repoDir, "v2", TestContext.Current.CancellationToken);

        var diff = await _git.DiffLastChangeAsync(_repoDir, ct: TestContext.Current.CancellationToken);

        diff.Should().Contain("-v1 content").And.Contain("+v2 content");
    }

    [Fact]
    public async Task DiffLastChangeAsync_FirstCommit_DiffsAgainstEmptyTree_NotEmpty()
    {
        await _git.InitAsync(_repoDir, TestContext.Current.CancellationToken);
        await File.WriteAllTextAsync(Path.Combine(_repoDir, "refined.md"), "v1 content", TestContext.Current.CancellationToken);
        await _git.CommitAsync(_repoDir, "v1", TestContext.Current.CancellationToken);

        // HEAD~1 doesn't exist yet -- must fall back to the empty-tree comparison rather than fail.
        var diff = await _git.DiffLastChangeAsync(_repoDir, ct: TestContext.Current.CancellationToken);

        diff.Should().Contain("+v1 content");
    }

    [Fact]
    public async Task DiffLastChangeAsync_ScopedToFile_OnlyShowsThatFilesChange()
    {
        await _git.InitAsync(_repoDir, TestContext.Current.CancellationToken);
        await File.WriteAllTextAsync(Path.Combine(_repoDir, "refined.md"), "unrelated v1", TestContext.Current.CancellationToken);
        await File.WriteAllTextAsync(Path.Combine(_repoDir, "append-text.md"), "notes v1", TestContext.Current.CancellationToken);
        await _git.CommitAsync(_repoDir, "v1", TestContext.Current.CancellationToken);

        await File.WriteAllTextAsync(Path.Combine(_repoDir, "refined.md"), "unrelated v2", TestContext.Current.CancellationToken);
        await File.WriteAllTextAsync(Path.Combine(_repoDir, "append-text.md"), "notes v2", TestContext.Current.CancellationToken);
        await _git.CommitAsync(_repoDir, "v2", TestContext.Current.CancellationToken);

        var diff = await _git.DiffLastChangeAsync(_repoDir, "append-text.md", TestContext.Current.CancellationToken);

        diff.Should().Contain("notes v2").And.NotContain("unrelated");
    }
}
