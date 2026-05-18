namespace Magj.Multithreating;

using System;
using System.Threading;
using System.Threading.Tasks;

public static class SemaphoreSlimExtension
{
    public sealed class Releaser(SemaphoreSlim toRelease) : IDisposable
    {
        private SemaphoreSlim? _semaphore = toRelease;

        public void Dispose()
            => Interlocked.Exchange(ref _semaphore, null)?.Release();
    }

    public static Releaser Acquire(this SemaphoreSlim semaphoreSlim, CancellationToken cancellationToken = default)
    {
        semaphoreSlim.Wait(cancellationToken);
        return new Releaser(semaphoreSlim);
    }

    public static async Task<Releaser> AcquireAsync(this SemaphoreSlim semaphoreSlim, CancellationToken cancellationToken = default)
    {
        await semaphoreSlim.WaitAsync(cancellationToken);
        return new Releaser(semaphoreSlim);
    }

    public static TResult Execute<TArgument, TResult>(
        this SemaphoreSlim semaphoreSlim,
        TArgument argument,
        Func<TArgument, CancellationToken, TResult> function,
        CancellationToken cancellationToken = default)
    {
        semaphoreSlim.Wait(cancellationToken);
        try
        {
            return function(argument, cancellationToken);
        }
        finally
        {
            _ = semaphoreSlim.Release();
        }
    }

    public static TResult Execute<TResult>(
        this SemaphoreSlim semaphoreSlim,
        Func<CancellationToken, TResult> function,
        CancellationToken cancellationToken = default)
        => Execute(
            semaphoreSlim,
            function,
            static (func, token) => func(token),
            cancellationToken);

    public static void Execute<TArgument>(
        this SemaphoreSlim semaphoreSlim,
        TArgument argument,
        Action<TArgument, CancellationToken> action,
        CancellationToken cancellationToken = default)
    {
        semaphoreSlim.Wait(cancellationToken);
        try
        {
            action(argument, cancellationToken);
        }
        finally
        {
            _ = semaphoreSlim.Release();
        }
    }

    public static void Execute(
        this SemaphoreSlim semaphoreSlim,
        Action<CancellationToken> action,
        CancellationToken cancellationToken = default)
        => Execute(
            semaphoreSlim,
            action,
            static (action, token) => action(token),
            cancellationToken);

    public static async ValueTask<TResult> ExecuteAsync<TArgument, TResult>(
        this SemaphoreSlim semaphoreSlim,
        TArgument argument,
        Func<TArgument, CancellationToken, ValueTask<TResult>> function,
        CancellationToken cancellationToken = default)
    {
        await semaphoreSlim.WaitAsync(cancellationToken);
        try
        {
            return await function(argument, cancellationToken);
        }
        finally
        {
            _ = semaphoreSlim.Release();
        }
    }

    public static ValueTask<TResult> ExecuteAsync<TResult>(
        this SemaphoreSlim semaphoreSlim,
        Func<CancellationToken, ValueTask<TResult>> function,
        CancellationToken cancellationToken = default)
        => ExecuteAsync(
            semaphoreSlim,
            function,
            static (func, token) => func(token),
            cancellationToken);

    public static async ValueTask ExecuteAsync<TArgument>(
        this SemaphoreSlim semaphoreSlim,
        TArgument argument,
        Func<TArgument, CancellationToken, ValueTask> action,
        CancellationToken cancellationToken = default)
    {
        await semaphoreSlim.WaitAsync(cancellationToken);
        try
        {
            await action(argument, cancellationToken);
        }
        finally
        {
            _ = semaphoreSlim.Release();
        }
    }

    public static ValueTask ExecuteAsync(
        this SemaphoreSlim semaphoreSlim,
        Func<CancellationToken, ValueTask> action,
        CancellationToken cancellationToken = default)
        => ExecuteAsync(
            semaphoreSlim,
            action,
            static (action, token) => action(token),
            cancellationToken);
}
