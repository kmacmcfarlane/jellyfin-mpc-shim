using MPC_HC.Domain;

namespace JellyfinMPCShim;

/// <summary>
/// MPC's web interface with a time limit on every call. The library's own HttpClient waits
/// 100 seconds, and a hung MPC (its window frozen, its web server still accepting connections)
/// never answers at all. Calls that run out of time throw <see cref="MpcNotRespondingException"/>.
/// </summary>
internal sealed class MpcConnection
{
    private static readonly TimeSpan s_timeout = TimeSpan.FromSeconds(5);
    // Opening a stream makes MPC connect to the server before it answers
    private static readonly TimeSpan s_openTimeout = TimeSpan.FromSeconds(15);

    public MpcConnection(int port)
    {
        Inner = new MPCHomeCinema($"http://localhost:{port}");
    }

    public MPCHomeCinema Inner { get; }

    public Task<Info> GetInfo() => Timed(Inner.GetInfo(), "read its state", s_timeout);
    public Task<Result> OpenFileAsync(string path) => Timed(Inner.OpenFileAsync(path), "open a file", s_openTimeout);
    public Task<Result> PlayAsync() => Timed(Inner.PlayAsync(), "play", s_timeout);
    public Task<Result> PauseAsync() => Timed(Inner.PauseAsync(), "pause", s_timeout);
    public Task<Result> StopAsync() => Timed(Inner.StopAsync(), "stop", s_timeout);
    public Task<Result> SetPosition(TimeSpan position) => Timed(Inner.SetPosition(position), "seek", s_timeout);

    private static async Task<T> Timed<T>(Task<T> call, string what, TimeSpan timeout)
    {
        try
        {
            return await call.WaitAsync(timeout);
        }
        catch (TimeoutException)
        {
            // The request itself keeps running until the library gives up; nothing waits for it
            _ = call.ContinueWith(t => _ = t.Exception, TaskContinuationOptions.OnlyOnFaulted);
            throw new MpcNotRespondingException($"MPC did not answer within {timeout.TotalSeconds:0}s when asked to {what}");
        }
    }
}

internal sealed class MpcNotRespondingException(string message) : Exception(message);
