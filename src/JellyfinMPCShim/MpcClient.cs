using System.Diagnostics;
using System.Text.Json;
using Jellyfin.Sdk.Generated.Models;
using Jellyfin.Sdk.Generated.Sessions.Item.Playing;
using JellyfinMPCShim.Interfaces;
using JellyfinMPCShim.Models;
using JellyfinMPCShim.Models.WebsocketData;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using MPC_HC.Domain;

namespace JellyfinMPCShim;

internal class MpcClient : IMpcClient, IJellyfinMessageHandler
{
    private readonly ILogger<MpcClient> _logger;
    private readonly IJellyfinClient _jellyfinClient;
    private readonly IOptions<MpcClientOptions> _mpcClientOptions;
    // The item MPC was last asked to play, and what has been reported to Jellyfin for it.
    // Replaced as a whole on every play request; only touched under _playbackLock.
    private Playback? _playback;
    private readonly SemaphoreSlim _playbackLock = new(1, 1);
    private MpcConnection? _mpc;
    private MPCHomeCinemaObserver? _mpcObserver;
    private string? _path;
    private List<PlaylistItem>? _syncPlaylist;
    private bool _syncPlay;
    private State _syncPlayState;

    private static readonly JsonSerializerOptions s_serializerOptions = new JsonSerializerOptions
    {
        Converters = { new JsonGuidConverter(), new JsonNullableGuidConverter() }
    };

    public MpcClient(ILogger<MpcClient> logger, IJellyfinClient jellyfinClient,
        IOptions<MpcClientOptions> mpcClientOptions)
    {
        _logger = logger;
        _jellyfinClient = jellyfinClient;
        _mpcClientOptions = mpcClientOptions;
    }

    public async Task Start(string path, int port)
    {
        _path = path;
        StopObserver();

        _mpc = new MpcConnection(port);
        _jellyfinClient.AddMessageHandler(this);
        await StartObserver();

        DeleteTemporaryFiles();
    }

    private void DeleteTemporaryFiles()
    {
        if (!string.IsNullOrWhiteSpace(_mpcClientOptions.Value.TempPath) &&
            Directory.Exists(_mpcClientOptions.Value.TempPath))
        {
            var files = Directory.GetFiles(_mpcClientOptions.Value.TempPath, "*.m3u");
            foreach (var file in files)
            {
                try
                {
                    File.Delete(file);
                }
                catch (Exception ex)
                {
                    _logger.LogWarning(ex, "Failed to delete {file}", file);
                }
            }
        }
    }

    private async Task StartObserver()
    {
        StopObserver();

        var mpcObserver = new MPCHomeCinemaObserver(_mpc!.Inner);
        mpcObserver.PropertyChanged += MpcObserverOnPropertyChanged;
        mpcObserver.Error += MpcObserverOnError;
        try
        {
            await mpcObserver.Start();
            _mpcObserver = mpcObserver;
        }
        catch (Exception ex)
        {
            _logger.LogError(ex, "Failed to start MPC observer");
        }
    }

    // The observer polls forever, raising Error on every failed poll, until it is stopped.
    // Stop it whenever MPC goes away; PlayMedia starts a new one once MPC is back.
    private void StopObserver()
    {
        var observer = _mpcObserver;
        _mpcObserver = null;
        if (observer == null)
        {
            return;
        }

        observer.PropertyChanged -= MpcObserverOnPropertyChanged;
        observer.Error -= MpcObserverOnError;
        observer.Stop();
    }

    // Makes sure MPC is running and observed: starts it if it isn't reachable, and
    // (re)starts the observer if none is running.
    private async Task EnsureMpcRunning()
    {
        _ = _mpc ?? throw new InvalidOperationException("MpcClient has not been started");

        try
        {
            await _mpc.GetInfo();
        }
        catch (MpcNotRespondingException e)
        {
            // Something holds MPC's port but doesn't answer: MPC is running and stuck. Starting
            // another one can't work while the stuck one holds the port, so close it first.
            _logger.LogWarning("{message}", e.Message);
            StopObserver();
            await CloseStuckMpc();
            await StartMpc();
        }
        catch (Exception e)
        {
            _logger.LogInformation("MPC is not reachable ({message})", e.Message);
            StopObserver();
            // A hung MPC can refuse connections too, once its web server stops accepting them and
            // the backlog fills up. It still holds the port, so a new MPC could not take it over.
            await CloseStuckMpc();
            await StartMpc();
        }

        if (_mpcObserver == null)
        {
            await StartObserver();
        }
    }

    // Closes an MPC that is stuck, before a new one is started. Only MPC processes
    // started from the configured path are considered, and of those only ones that are stuck:
    // no window left, or a window that stopped responding. Another MPC that still works (one
    // the user opened for something else) is left alone.
    private async Task CloseStuckMpc()
    {
        if (string.IsNullOrWhiteSpace(_path))
        {
            return;
        }

        var path = Path.GetFullPath(_path);
        foreach (var process in Process.GetProcessesByName(Path.GetFileNameWithoutExtension(path)))
        {
            using (process)
            {
                try
                {
                    if (!string.Equals(process.MainModule?.FileName, path, StringComparison.OrdinalIgnoreCase))
                    {
                        continue;
                    }

                    if (DateTime.Now - process.StartTime < TimeSpan.FromSeconds(30))
                    {
                        // Still starting up (no window yet), not stuck
                        continue;
                    }

                    var hasWindow = process.MainWindowHandle != IntPtr.Zero;
                    if (hasWindow && process.Responding)
                    {
                        _logger.LogWarning("MPC (process {pid}) is not answering, but its window still responds; leaving it running", process.Id);
                        continue;
                    }

                    _logger.LogWarning("MPC (process {pid}) is stuck ({why}), closing it", process.Id,
                        hasWindow ? "its window is not responding" : "it has no window left");
                    process.Kill();
                    await process.WaitForExitAsync(new CancellationTokenSource(TimeSpan.FromSeconds(10)).Token);
                }
                catch (Exception e)
                {
                    _logger.LogWarning("Could not close stuck MPC (process {pid}): {message}", process.Id, e.Message);
                }
            }
        }
    }

    private async Task StartMpc()
    {
        //Wenn MPC nicht läuft, dann starten probieren
        if (string.IsNullOrWhiteSpace(_path) || !File.Exists(_path))
        {
            return;
        }

        _logger.LogInformation("Starting mpc {path}", _path);
        using var p = Process.Start(_path);
        try
        {
            p?.WaitForInputIdle(10_000);
        }
        catch (InvalidOperationException)
        {
            // No message loop (yet); the web interface wait below covers it
        }

        await WaitForWebInterface();
    }

    private async Task WaitForWebInterface()
    {
        for (var i = 0; i < 20; i++)
        {
            try
            {
                await _mpc!.GetInfo();
                return;
            }
            catch
            {
                await Task.Delay(500);
            }
        }

        _logger.LogWarning("MPC web interface did not come up");
    }

    public async Task HandlePlay(JellyfinWebsockeMessage<PlayRequest> message)
    {
        //await _jellyfinClient.CloseTranscode(TODO);
        //{"ItemIds":["8fa2e080856823d65e120b0444f8fe15"],"StartPositionTicks":15694430000,"PlayCommand":"PlayNow","ControllingUserId":"1b3df32ba0ca41bda50fc19a02d5a2e1"}
        _logger.LogInformation("Jellyfin sent {command} for {count} item(s), start at {position}", message.Data.PlayCommand,
            message.Data.ItemIds?.Count ?? 0, TimeSpan.FromTicks(message.Data.StartPositionTicks ?? 0));
        if (message.Data.PlayCommand == PlayCommand.PlayNow)
        {
            var media = new Media(_jellyfinClient, message.Data.ItemIds, message.Data.StartIndex ?? 0,
                message.Data.AudioStreamIndex, message.Data.SubtitleStreamIndex, message.Data.MediaSourceId);
            await PlayMedia(media, message.Data.StartPositionTicks ?? 0);
        }
    }

    private async Task<Result> PlayMedia(Media media, long startPosition, bool startPaused = false)
    {
        _ = _mpc ?? throw new InvalidOperationException("MpcClient has not been started");

        // Whatever was playing is being replaced: report it stopped where it was, and stop
        // routing MPC events to it before anything slow happens.
        await FinishPlayback(null, "another item was requested");

        var uri = await media.Video.GetPlaybackUrl();

        var filename = Path.GetRandomFileName() + ".m3u";
        //Create M3U Playlist
        if (!string.IsNullOrWhiteSpace(_mpcClientOptions.Value.TempPath))
        {
            Directory.CreateDirectory(_mpcClientOptions.Value.TempPath);
            filename = Path.Combine(_mpcClientOptions.Value.TempPath, filename);
        }

        filename = Path.GetFullPath(filename);

        await using (var s = File.OpenWrite(filename))
        await using (var write = new StreamWriter(s))
        {
            await write.WriteLineAsync("#EXTM3U");
            await write.WriteAsync(uri.ToString());
        }

        await EnsureMpcRunning();

        // Only now does this item become the one MPC events are reported for.
        await _playbackLock.WaitAsync();
        try
        {
            _playback = new Playback(media, uri.ToString());
        }
        finally
        {
            _playbackLock.Release();
        }

        try
        {
            var result = await _mpc.OpenFileAsync(filename);
            if (startPaused)
            {
                result = await _mpc.PauseAsync();
            }
            else
            {
                result = await _mpc.PlayAsync();
            }

            if (startPosition > 0)
            {
                var pos = TimeSpan.FromTicks(startPosition);
                pos = TimeSpan.FromSeconds(Math.Round(pos.TotalSeconds));
                result = await _mpc.SetPosition(pos);
            }

            return result;
        }
        catch (Exception ex)
        {
            _logger.LogCritical(ex, "Error communicating with MPC");
            throw;
        }
    }

    private async Task<Result> SetPosition(long startPosition)
    {
        _ = _mpc ?? throw new InvalidOperationException("MpcClient has not been started");

        var pos = TimeSpan.FromTicks(startPosition);
        pos = TimeSpan.FromSeconds(Math.Round(pos.TotalSeconds));
        var lastInfo = _playback?.LastInfo;
        if (lastInfo != null)
        {
            if (pos.TotalMilliseconds > lastInfo.Position.TotalMilliseconds - 5000 &&
                pos.TotalMilliseconds < lastInfo.Position.TotalMilliseconds + 5000)
            {
                //Wenn die Position innerhalb von 5 sek liegt, kein Seek machen
                return new Result { Info = lastInfo };
            }
        }

        return await _mpc.SetPosition(pos);
    }

    public async Task HandlePlayState(JellyfinWebsockeMessage<PlaystateRequest> message)
    {
        _logger.LogInformation("Jellyfin sent {command}", message.Data.Command);
        if (_mpc == null)
        {
            return;
        }

        try
        {
            switch (message.Data.Command)
            {
                case PlaystateCommand.Stop:
                    await _mpc.StopAsync();
                    break;
                case PlaystateCommand.Pause:
                    await _mpc.PauseAsync();
                    break;
                case PlaystateCommand.Unpause:
                    await _mpc.PlayAsync();
                    break;
                case PlaystateCommand.NextTrack:
                    break;
                case PlaystateCommand.PreviousTrack:
                    break;
                case PlaystateCommand.Seek:
                    await SetPosition(message.Data.SeekPositionTicks ?? 0);
                    break;
                case PlaystateCommand.Rewind:
                    break;
                case PlaystateCommand.FastForward:
                    break;
                case PlaystateCommand.PlayPause:
                    var info = await _mpc.GetInfo();
                    if (info.State == State.Playing)
                    {
                        await _mpc.PauseAsync();
                    }
                    else if (info.State == State.Paused)
                    {
                        await _mpc.PlayAsync();
                    }

                    break;
                default:
                    throw new ArgumentOutOfRangeException();
            }
        }
        catch (Exception ex) when (ex is HttpRequestException or MpcNotRespondingException)
        {
            _logger.LogError(ex, "Error handling playState command");
        }
        catch (Exception ex)
        {
            _logger.LogCritical(ex, "Fatal error handling playState command");
            throw;
        }
    }

    public async Task HandleSyncGroupUpdate(JellyfinWebsockeMessage<GroupUpdate> syncPlayGroupUpdateMessage)
    {
        switch (syncPlayGroupUpdateMessage.Data.Type)
        {
            case GroupUpdateType.UserJoined:
                break;
            case GroupUpdateType.UserLeft:
                break;
            case GroupUpdateType.GroupJoined:
                _syncPlaylist = null;
                _syncPlay = true;
                break;
            case GroupUpdateType.GroupLeft:
                _syncPlaylist = null;
                _syncPlay = false;
                break;
            case GroupUpdateType.StateUpdate:
                break;
            case GroupUpdateType.PlayQueue:
                var data = syncPlayGroupUpdateMessage.Data.GetData<PlayQueueUpdateData>(s_serializerOptions);
                if (data != null)
                {
                    _syncPlaylist = data.Playlist;
                    var playlistItem = _syncPlaylist[data.PlayingItemIndex];
                    await _jellyfinClient.SyncPlayBuffering(data.IsPlaying, playlistItem.PlaylistItemId,
                        data.StartPositionTicks);
                    var media = new Media(_jellyfinClient, data.Playlist.Select(i => i.ItemId), data.PlayingItemIndex,
                        0, 0, null);
                    var result = await PlayMedia(media, data.StartPositionTicks, !data.IsPlaying);
                    await _jellyfinClient.SyncPlayReady(result.Info.State == State.Playing, playlistItem.PlaylistItemId,
                        result.Info.Position.Ticks);

                }

                break;
            case GroupUpdateType.NotInGroup:
                break;
            case GroupUpdateType.GroupDoesNotExist:
                break;
            case GroupUpdateType.CreateGroupDenied:
                break;
            case GroupUpdateType.JoinGroupDenied:
                break;
            case GroupUpdateType.LibraryAccessDenied:
                break;
            default:
                throw new ArgumentOutOfRangeException();
        }
    }

    public async Task HandleSyncPlayCommand(JellyfinWebsockeMessage<SendCommand> syncPlayCommandMessage)
    {
        if (_mpc == null)
        {
            return;
        }

        _logger.LogInformation("Jellyfin sent SyncPlay {command}", syncPlayCommandMessage.Data.Command);

        _syncPlay = false; //Don't send sync play updates while we handle the command
        try
        {
            switch (syncPlayCommandMessage.Data.Command)
            {
                case SendCommandType.Unpause:
                    if (_syncPlayState == State.Playing)
                    {
                        break;
                    }

                    _syncPlayState = State.Playing;
                    await _jellyfinClient.SyncPlayBuffering(true, syncPlayCommandMessage.Data.PlaylistItemId,
                        syncPlayCommandMessage.Data.PositionTicks ?? 0);
                    if (syncPlayCommandMessage.Data.PositionTicks != null)
                    {
                        await SetPosition(syncPlayCommandMessage.Data.PositionTicks ?? 0);
                    }

                    var result = await _mpc.PlayAsync();
                    await _jellyfinClient.SyncPlayReady(result.Info.State == State.Playing,
                        syncPlayCommandMessage.Data.PlaylistItemId,
                        result.Info.Position.Ticks);
                    break;
                case SendCommandType.Pause:
                    _syncPlayState = State.Paused;
                    await _mpc.PauseAsync();
                    if (syncPlayCommandMessage.Data.PositionTicks != null)
                    {
                        await SetPosition(syncPlayCommandMessage.Data.PositionTicks ?? 0);
                    }

                    break;
                case SendCommandType.Stop:
                    _syncPlayState = State.Stoped;
                    await _mpc.StopAsync();
                    break;
                case SendCommandType.Seek:
                    await _jellyfinClient.SyncPlayBuffering((_playback?.LastInfo?.State ?? State.Stoped) == State.Playing,
                        syncPlayCommandMessage.Data.PlaylistItemId,
                        syncPlayCommandMessage.Data.PositionTicks ?? 0);
                    result = await SetPosition(syncPlayCommandMessage.Data.PositionTicks ?? 0);
                    await _jellyfinClient.SyncPlayReady(result.Info.State == State.Playing,
                        syncPlayCommandMessage.Data.PlaylistItemId,
                        result.Info.Position.Ticks);
                    break;
                default:
                    throw new ArgumentOutOfRangeException();
            }
        }
        catch (Exception ex) when (ex is HttpRequestException or MpcNotRespondingException)
        {
            _logger.LogError(ex, "Error handling syncPlay command");
        }
        catch (Exception ex)
        {
            _logger.LogCritical(ex, "Fatal error handling syncPlay command");
            throw;
        }
        finally
        {
            _syncPlay = true;
        }
    }

    public Task HandleStop()
    {
        return Task.CompletedTask;
    }

    // One item played in MPC, and what Jellyfin has been told about it. Jellyfin gets one
    // Start when MPC first shows the file playing or paused, progress after that, and one
    // Stopped with the last position MPC showed for this file.
    private sealed class Playback
    {
        public Playback(Media media, string url)
        {
            Media = media;
            Url = url;
        }

        public Media Media { get; }
        public string Url { get; }
        public bool Started { get; set; }
        public bool Finished { get; set; }
        public Info? LastInfo { get; set; }
    }

    // Ends the current playback: reports it stopped (if it was ever reported started) with the
    // last position MPC showed for it, and stops routing MPC events to it. When expected is
    // given, only that playback is ended.
    private async Task FinishPlayback(Playback? expected, string reason)
    {
        Playback? playback;
        await _playbackLock.WaitAsync();
        try
        {
            playback = _playback;
            if (playback == null || (expected != null && playback != expected))
            {
                return;
            }

            _playback = null;
            await ReportStopped(playback, reason);
        }
        catch (Exception ex)
        {
            // Never let a failed report keep the next item from playing
            _logger.LogError(ex, "Failed to report playback stopped");
        }
        finally
        {
            _playbackLock.Release();
        }
    }

    // Caller holds _playbackLock.
    private async Task ReportStopped(Playback playback, string reason)
    {
        if (playback.Finished)
        {
            return;
        }

        playback.Finished = true;
        if (!playback.Started || playback.LastInfo == null)
        {
            // Jellyfin was never told this started; a Stopped now would only mark it played
            _logger.LogInformation("Playback of {item} ended before it started ({reason})", playback.Media.Video.Id,
                reason);
            return;
        }

        _logger.LogInformation("Playback of {item} stopped at {position} ({reason})", playback.Media.Video.Id,
            playback.LastInfo.Position, reason);
        await _jellyfinClient.ReportPlaybackStopped(new PlaybackStopInfo
        {
            MediaSourceId = playback.Media.Video.MediaSource?.Id,
            PlaySessionId = playback.Media.Video.PlaySessionId,
            ItemId = playback.Media.Video.Id,
            PositionTicks = playback.LastInfo.Position.Ticks
        });

        if (_syncPlay && _syncPlayState != State.Stoped)
        {
            _syncPlayState = State.Stoped;
            await _jellyfinClient.SyncPlayStop();
        }
    }

    private async void MpcObserverOnError(object sender, ExceptionEventArgs e)
    {
        try
        {
            if (sender != _mpcObserver)
            {
                return;
            }

            // One failed poll may be a hiccup; check once more before treating MPC as gone
            try
            {
                await _mpc!.GetInfo();
                return;
            }
            catch
            {
                // MPC is gone
            }

            if (sender != _mpcObserver)
            {
                return;
            }

            // Captured now: by the time the lock is free, a new play request may have replaced it
            var playback = _playback;
            _logger.LogInformation("Lost contact with MPC ({message})", e.Exception?.Message);
            StopObserver();
            if (playback != null)
            {
                await FinishPlayback(playback, "MPC closed");
            }
        }
        catch (Exception ex)
        {
            _logger.LogError(ex, "Error handling MPC disconnect");
        }
    }

    private PlaybackProgressInfo GetProgessInfo(Playback playback, Info info)
    {
        return new PlaybackProgressInfo
        {
            VolumeLevel = info.VolumeLevel,
            IsMuted = info.Muted,
            IsPaused = info.State == State.Paused,
            RepeatMode = PlaybackProgressInfo_RepeatMode.RepeatNone,
            PositionTicks = info.Position.Ticks,
            PlayMethod = PlaybackProgressInfo_PlayMethod.DirectStream,
            PlaySessionId = playback.Media.Video.PlaySessionId,
            MediaSourceId = playback.Media.Video.MediaSource?.Id,
            CanSeek = true,
            ItemId = playback.Media.Video.Id
        };
    }

    private async void MpcObserverOnPropertyChanged(object sender, PropertyChangedEventArgs args)
    {
        try
        {
            if (sender != _mpcObserver)
            {
                return;
            }

            await _playbackLock.WaitAsync();
            try
            {
                await HandleMpcInfo(args.Property, args.NewInfo);
            }
            finally
            {
                _playbackLock.Release();
            }
        }
        catch (Exception ex)
        {
            _logger.LogError(ex, "Error reporting MPC {property} change to Jellyfin", args.Property);
        }
    }

    // Caller holds _playbackLock.
    private async Task HandleMpcInfo(Property property, Info info)
    {
        var playback = _playback;
        if (playback == null || playback.Finished)
        {
            return;
        }

        if (info.FilePath != playback.Url)
        {
            // Before the start this is MPC still showing the previous file. After it, MPC has
            // moved on (another file opened, or the file closed at the end).
            if (playback.Started)
            {
                _playback = null;
                await ReportStopped(playback, "MPC left the file");
            }

            return;
        }

        if (info.State == State.Stoped)
        {
            // MPC resets the position on stop, so the stop is reported at the last position seen
            if (playback.Started)
            {
                _playback = null;
                await ReportStopped(playback, "stopped in MPC");
            }

            return;
        }

        if (info.State != State.Playing && info.State != State.Paused)
        {
            return;
        }

        playback.LastInfo = info;

        if (!playback.Started)
        {
            playback.Started = true;
            await _jellyfinClient.ReportPlaybackStart(new PlaybackStartInfo
            {
                VolumeLevel = info.VolumeLevel,
                IsMuted = info.Muted,
                IsPaused = info.State == State.Paused,
                RepeatMode = PlaybackStartInfo_RepeatMode.RepeatNone,
                PositionTicks = info.Position.Ticks,
                PlaybackStartTimeTicks = DateTime.Now.Ticks,
                PlayMethod = PlaybackStartInfo_PlayMethod.DirectStream,
                PlaySessionId = playback.Media.Video.PlaySessionId,
                MediaSourceId = playback.Media.Video.MediaSource?.Id,
                CanSeek = true,
                ItemId = playback.Media.Video.Id,
            });
        }
        else if (property is Property.State or Property.Possition)
        {
            await _jellyfinClient.ReportPlaybackProgress(GetProgessInfo(playback, info));
        }

        if (property == Property.State)
        {
            if (info.State == State.Playing && _syncPlay && _syncPlayState != State.Playing)
            {
                _syncPlayState = State.Playing;
                await _jellyfinClient.SyncPlayUnpause();
            }
            else if (info.State == State.Paused && _syncPlay && _syncPlayState != State.Paused)
            {
                _syncPlayState = State.Paused;
                await _jellyfinClient.SyncPlayPause();
            }
        }
    }
}
