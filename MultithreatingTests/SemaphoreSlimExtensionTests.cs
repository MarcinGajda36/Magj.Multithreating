namespace MultithreatingTests;

using System.Linq;
using System.Threading.Tasks;
using Magj.Multithreating;

internal class SemaphoreSlimExtensionTests
{
    private static readonly int[] sumsTo50001 = [.. Enumerable.Range(-50_000, 100_002)];

    [Test]
    public void Sync_Execute()
    {
        using var semaphore = new SemaphoreSlim(1, 1);
        var sum = 0;
        _ = Parallel.ForEach(sumsTo50001, (element) => semaphore.Execute((_) => sum += element));
        Assert.That(sum, Is.EqualTo(50001));
    }

    [Test]
    public async Task Sync_ExecuteAsync()
    {
        using var semaphore = new SemaphoreSlim(1, 1);
        var sum = 0;
        await Parallel.ForEachAsync(sumsTo50001, async (element, token) =>
        {
            await Task.Yield();
            _ = await semaphore.ExecuteAsync(async (_) =>
            {
                await Task.Yield();
                return sum += element;
            }, token);
        });
        Assert.That(sum, Is.EqualTo(50001));
    }

    [Test]
    public async Task Sync_AcquireAsync()
    {
        using var semaphore = new SemaphoreSlim(1, 1);
        var sum = 0;
        await Parallel.ForEachAsync(sumsTo50001, async (element, token) =>
        {
            await Task.Yield();
            using var releaser = await semaphore.AcquireAsync(token);
            sum += element;
        });
        Assert.That(sum, Is.EqualTo(50001));
    }
}
