using System.Diagnostics;
using AwesomeAssertions;
using FluxFeed.Domain.Entities;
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

/// <summary>What a host's stop does to the jobs of <see cref="VaultBackgroundService"/>.</summary>
public sealed class VaultBackgroundServiceStopTests : IDisposable
{
    private readonly string _vaultDir = Path.Combine(Path.GetTempPath(), $"fluxfeed-stop-{Guid.NewGuid():N}");
    private readonly IVaultQueueService _queue = Substitute.For<IVaultQueueService>();
    private readonly IVaultPipeline _pipeline = Substitute.For<IVaultPipeline>();

    public VaultBackgroundServiceStopTests() => Directory.CreateDirectory(_vaultDir);

    public void Dispose()
    {
        try { Directory.Delete(_vaultDir, recursive: true); } catch (IOException) { }
    }

    [Fact(Timeout = 60_000)]
    public async Task Stop_CancelsTheRunningJob_StartsNoOther_AndReportsNoFailure()
    {
        var ct = TestContext.Current.CancellationToken;
        var running = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var started = 0;
        _queue.DequeueAsync(Arg.Any<CancellationToken>()).Returns(_ => Task.FromResult<VaultJob?>(Job(VaultJobType.Memorize)));
        _pipeline.MemorizeAsync(Arg.Any<VaultEntry>(), Arg.Any<MemorizeOptions?>(), Arg.Any<CancellationToken>()).Returns(async call =>
        {
            Interlocked.Increment(ref started);
            running.TrySetResult();
            await Task.Delay(Timeout.Infinite, call.Arg<CancellationToken>());
            return new MemorizeResult();
        });
        using var service = CreateService();
        await service.StartAsync(ct);
        await running.Task.WaitAsync(ct);

        using var budget = new CancellationTokenSource(TimeSpan.FromSeconds(20));
        var stop = Stopwatch.StartNew();
        await service.StopAsync(budget.Token);

        stop.Elapsed.Should().BeLessThan(TimeSpan.FromSeconds(5));
        started.Should().Be(1);
        _queue.ReceivedCalls().Select(c => c.GetMethodInfo().Name).Should()
            .NotContain([nameof(IVaultQueueService.FailAsync), nameof(IVaultQueueService.CompleteAsync)]);
    }

    [Fact(Timeout = 60_000)]
    public async Task Stop_DoesNotStartTheJobThatWaitsForTheSlot_WhenTheRunningOneEndsFirst()
    {
        var ct = TestContext.Current.CancellationToken;
        var nextIsWaiting = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var ready = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        int dequeued = 0, started = 0;
        _queue.DequeueAsync(Arg.Any<CancellationToken>()).Returns(_ =>
        {
            if (Interlocked.Increment(ref dequeued) == 2) nextIsWaiting.TrySetResult();
            return Task.FromResult<VaultJob?>(Job(VaultJobType.Memorize));
        });
        _pipeline.MemorizeAsync(Arg.Any<VaultEntry>(), Arg.Any<MemorizeOptions?>(), Arg.Any<CancellationToken>()).Returns(async call =>
        {
            var token = call.Arg<CancellationToken>();
            if (Interlocked.Increment(ref started) > 1) return new MemorizeResult();
            await nextIsWaiting.Task;
            await Task.Delay(200, CancellationToken.None);
            // The newest registration is called first: this job ends and frees its slot while the waiting one has not
            // been told of the cancellation yet.
            var ended = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            _ = token.Register(() => { ended.TrySetResult(); Thread.Sleep(500); });
            ready.TrySetResult();
            await ended.Task;
            throw new OperationCanceledException(token);
        });
        using var service = CreateService();
        await service.StartAsync(ct);
        await ready.Task.WaitAsync(ct);

        await service.StopAsync(ct);

        started.Should().Be(1);
    }

    [Fact(Timeout = 60_000)]
    public async Task Stop_DuringARemoval_LeavesItPending()
    {
        var ct = TestContext.Current.CancellationToken;
        var entry = VaultEntry.Create(Path.Combine(_vaultDir, "gone.txt"), _vaultDir);
        entry.SaveMetadata();
        var running = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        _queue.DequeueAsync(Arg.Any<CancellationToken>()).Returns(_ => Task.FromResult<VaultJob?>(
            VaultJob.Create(entry.SourcePath, entry.FilepathHash, VaultJobType.Remove, VaultJobPriority.Normal)));
        _pipeline.RemoveAsync(Arg.Any<VaultEntry>(), Arg.Any<CancellationToken>()).Returns(async call =>
        {
            running.TrySetResult();
            await Task.Delay(Timeout.Infinite, call.Arg<CancellationToken>());
        });
        using var service = CreateService();
        await service.StartAsync(ct);
        await running.Task.WaitAsync(ct);

        await service.StopAsync(ct);

        VaultEntry.LoadByHash(entry.FilepathHash, _vaultDir)!.SyncStatus.Should().Be(SyncStatus.RemovalPending);
    }

    private VaultJob Job(VaultJobType type)
    {
        var path = Path.Combine(_vaultDir, "a.txt");
        return VaultJob.Create(path, VaultEntry.Create(path, _vaultDir).FilepathHash, type, VaultJobPriority.Normal);
    }

    private VaultBackgroundService CreateService()
    {
        var provider = Substitute.For<IServiceProvider>();
        provider.GetService(typeof(IVaultPipeline)).Returns(_pipeline);
        var scope = Substitute.For<IServiceScope>();
        scope.ServiceProvider.Returns(provider);
        var scopes = Substitute.For<IServiceScopeFactory>();
        scopes.CreateScope().Returns(scope);
        var storage = Substitute.For<IVaultStorageService>();
        // The sweep for partial removals reads this folder at the start; the record under test is not in a removal state then.
        storage.BasePath.Returns(_vaultDir);
        return new VaultBackgroundService(NullLogger<VaultBackgroundService>.Instance, _queue, scopes, storage,
            MsOptions.Create(new FileVaultOptions { VaultBasePath = _vaultDir, MaxConcurrentProcessing = 1 }));
    }
}
