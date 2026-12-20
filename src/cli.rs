//! Headless mode: capture until the export is complete, then write it to a file.

use std::error::Error;
use std::fs::File;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use futures::{FutureExt, StreamExt, future, select};
#[cfg(feature = "stream")]
use reliquary_archiver::export::fribbels::CaptureEvent;
use reliquary_archiver::export::fribbels::Export;
use tokio::pin;
use tracing::{Level, debug, error, info, instrument, warn};

use crate::Args;
use crate::accounts::MultiAccountManager;
#[cfg(feature = "pcap-parser")]
use crate::capture::pipe::is_pipe;
use crate::capture::{Replay, SourceSpec, Tap};
use crate::session::{CaptureSession, SessionEvent};
use crate::shutdown::Shutdown;
#[cfg(feature = "warps")]
use crate::warps::service::{Command as WarpCommand, Notice, Update, WarpService};

/// How long the warp service gets to finish the commands it was sent once listening has stopped.
/// A sync it was asked to do keeps fetching banners after the capture's last packet, and the export
/// the capture produced shouldn't wait on that.
#[cfg(feature = "warps")]
const WARP_FINISH_TIMEOUT: Duration = Duration::from_secs(30);

pub async fn run(args: Args, source: SourceSpec, shutdown: Shutdown) {
    match capture(&args, &source, &shutdown).await {
        Some(export) if !args.no_export => write_output(args.output, &export),
        // --no-export: the capture ran, its export is not written
        Some(_) => info!("--no-export given, skipped writing output"),
        None => warn!("skipped writing output"),
    }

    if let Some(log_path) = args.log_path {
        info!(path = %log_path.display(), "wrote logs");
    }
}

impl TryFrom<&Args> for SourceSpec {
    type Error = &'static str;

    fn try_from(args: &Args) -> Result<Self, Self::Error> {
        #[cfg(feature = "pcap")]
        if let Some(path) = &args.pcap {
            // A pipe's packets arrive as they're written, so it's tapped rather than replayed
            if crate::capture::pipe::is_pipe(path) {
                return Ok(Tap::PcapPipe(path.clone()).into());
            }

            return Ok(Replay::Pcap(path.clone()).into());
        }

        #[cfg(feature = "pktmon")]
        if let Some(path) = &args.etl {
            return Ok(Replay::Etl(path.clone()).into());
        }

        #[cfg(feature = "pcap-parser")]
        if let Some(path) = &args.pcap_file_live {
            return Ok(if is_pipe(path) {
                Tap::PcaparsePipe(path.clone()).into()
            } else {
                Replay::Pcaparse(path.clone()).into()
            });
        }

        #[cfg(feature = "tzsp")]
        if let Some(tzsp_address) = &args.tzsp_address {
            return Ok(Tap::TZSP {
                bind_address: tzsp_address.clone(),
                port: args.tzsp_port,
            }
            .into());
        }

        // pcap is preferred when both backends are built in
        #[cfg(feature = "pcap")]
        return Ok(Tap::Pcap.into());

        #[cfg(pktmon_only)]
        return Ok(Tap::Pktmon.into());

        #[cfg(not(any(feature = "pcap", feature = "pktmon")))]
        Err("pcap-parser requires the --pcap-file-live option")
    }
}

#[instrument(skip_all)]
async fn capture(args: &Args, source: &SourceSpec, shutdown: &Shutdown) -> Option<Export> {
    // Warps are kept from live traffic only: a recording's pulls would be kept as made now
    // The service takes commands on a queue of its own, so handing it one needs no lock: only the
    // queue's receiver decides when a command is read
    #[cfg(feature = "warps")]
    let warps = if source.is_tap() {
        WarpService::start(crate::warps::store::default_path(), log_warp_update)
            .await
            .map(Arc::new)
    } else {
        None
    };

    let manager = Arc::new(Mutex::new(MultiAccountManager::new()));

    // Recorded captures are read from start to end, streaming only makes sense for live traffic
    // The account the WebSocket clients follow, and what the capture learns, for the server to send
    #[cfg(feature = "stream")]
    let stream = if args.stream && source.is_tap() {
        let (selected_tx, selected_rx) = tokio::sync::watch::channel::<Option<u32>>(None);
        let captures = tokio::sync::broadcast::channel(100).0;

        info!(port = args.websocket_port, "starting the WebSocket server");
        let server = crate::websocket::start_websocket_server(
            args.websocket_port,
            manager.clone(),
            captures.clone(),
            selected_rx,
            warps.clone(),
            args.cors_origins.clone(),
        );
        if let Err(e) = server.await {
            error!(%e, port = args.websocket_port, "could not start the WebSocket server");
            return None;
        }

        Some((selected_tx, captures))
    } else {
        None
    };

    #[cfg(feature = "stream")]
    let streaming = stream.is_some();

    #[cfg(not(feature = "stream"))]
    let streaming = false;

    let mut packets = match source.open() {
        Ok(packets) => packets.fuse(),
        Err(e) => {
            error!(%e, "cannot start capturing");
            return None;
        }
    };

    let timeout = if !source.is_tap() {
        None
    } else if streaming {
        info!("streaming over the WebSocket, the capture runs until it is stopped manually");
        None
    } else {
        info!(seconds = args.timeout, "listening with a timeout");
        Some(Duration::from_secs(args.timeout))
    };

    debug!(
        tap = source.is_tap(),
        streaming,
        warps = warps.is_some(),
        export = !args.no_export,
        poison_sources = source.poisons_sources(),
        tracking = ?reliquary_archiver::export::tracking::Tracking::current(),
        "the capture loop is set up"
    );

    if source.is_tap() {
        info!("instructions: go to main menu screen and go to the \"Click to Start\" screen");
    }

    pin!(
        let timeout_future = maybe_timeout(timeout).fuse();
        let stopped = shutdown.wait().fuse();
    );

    // Sources are dropped once they stop delivering readable packets, where other sources are
    // reading as well: a capture that reads everything through one source can't afford that
    let mut session = CaptureSession::new(manager, source.poisons_sources());

    'recv: loop {
        let packet = select! {
            packet = packets.next() => match packet {
                Some(Ok(packet)) => packet,
                // A tap reopens itself after an error, a recording can't be read any further
                Some(Err(e)) if source.is_tap() => {
                    warn!(%e, "the capture source failed, reopening");
                    continue 'recv;
                }
                Some(Err(e)) => {
                    warn!(%e, "the recording could not be read any further");
                    break 'recv;
                }
                None => break 'recv,
            },

            _ = timeout_future => break 'recv,

            // Whatever has been read by now is what gets exported, and the warp database is flushed
            signal = stopped => {
                info!(signal = %signal, "asked to stop, listening ended");
                break 'recv;
            },
        };

        for event in session.handle_packet(packet).await {
            match event {
                SessionEvent::Capture(captured) => {
                    debug!(uid = captured.uid, live = captured.live, event = ?captured.event, "what the capture learned, handing it on");

                    #[cfg(feature = "warps")]
                    if let Some(warps) = &warps {
                        debug!(uid = captured.uid, "handing the capture event to the warp service");
                        warps.send(WarpCommand::Capture(captured.clone()));
                    }

                    #[cfg(feature = "stream")]
                    if let Some((selected, captures)) = &stream {
                        if matches!(captured.event, CaptureEvent::LoggedIn) {
                            selected.send(Some(captured.uid)).ok();
                            info!(uid = captured.uid, "selected the account for WebSocket streaming");
                        }
                        debug!(
                            uid = captured.uid,
                            subscribers = captures.receiver_count(),
                            "broadcast the capture event to WebSocket clients"
                        );
                        captures.send(captured).ok();
                    }

                    #[cfg(not(feature = "stream"))]
                    let _ = captured;
                }
                SessionEvent::LoginFinished if !streaming && !args.keep_reading => {
                    info!("detected login end, assume initialization is finished");
                    break 'recv;
                }
                SessionEvent::DecryptionKeyMissing => {
                    warn!(
                        "this game version is not supported yet, it usually takes a few days for Reliquary Archiver to get updated \
                         for new versions, try again at a later point"
                    );
                    break 'recv;
                }
                _ => {}
            }
        }

        // Check if initialized for early exit in non-streaming mode
        if (!streaming && session.is_initialized().await) && !args.keep_reading {
            info!("retrieved all relevant packets, stop listening");
            break 'recv;
        }
    }

    // What the capture saw last, a pull or an authkey and the sync it starts, is kept before exiting
    #[cfg(feature = "warps")]
    if let Some(warps) = &warps {
        debug!("waiting for the warp service to finish the commands it was sent");
        match tokio::time::timeout(WARP_FINISH_TIMEOUT, warps.finish()).await {
            Ok(()) => debug!("the warp service finished"),
            // A sync can still be fetching banners after the last packet. The export waits only so
            // long, so what the database kept by then is written; the rest is whatever runs next
            Err(_) => warn!(
                seconds = WARP_FINISH_TIMEOUT.as_secs(),
                "the warp service was still working when its time ran out, what it hadn't kept yet is left for the next run"
            ),
        }
    }

    let export = session.export().await;
    debug!(exported = export.is_some(), "asked the session for the latest account's export");
    export
}

/// Headless, what the warp service has to say goes to the log. Its notices keep their title as the
/// message and put everything else, their counts included, into fields
#[cfg(feature = "warps")]
fn log_warp_update(update: Update) {
    match update {
        Update::Unavailable(reason) => warn!(reason = %reason, "not keeping warps"),
        Update::Notice(notice) => {
            let detail = notice.detail().unwrap_or_default();
            match &notice {
                Notice::Synced { added, confirmed, waiting } => {
                    info!(added = *added, confirmed = *confirmed, waiting = *waiting, detail = %detail, "{}", notice.title())
                }
                Notice::SrsImported { new, known } => info!(new = *new, known = *known, detail = %detail, "{}", notice.title()),
                Notice::CsvImported { new, known, without_id } => {
                    info!(new = *new, known = *known, without_id = *without_id, detail = %detail, "{}", notice.title())
                }
                Notice::Exported { pulls, path } => info!(pulls = *pulls, path = %path.display(), detail = %detail, "{}", notice.title()),
                Notice::KeyOfAnotherAccount { other } => error!(other_uid = *other, detail = %detail, "{}", notice.title()),
                Notice::ProfileOfAnotherAccount { uid } => error!(uid = *uid, detail = %detail, "{}", notice.title()),
                Notice::PullsOfAnotherAccount { pull, uid } => error!(pull = *pull, uid = *uid, detail = %detail, "{}", notice.title()),
                Notice::SyncFailed { error, retrying } => warn!(%error, retrying = *retrying, detail = %detail, "{}", notice.title()),
                Notice::ExportFailed { path, error } => error!(%error, path = %path.display(), detail = %detail, "{}", notice.title()),
                Notice::Unreadable { path, error } => match path {
                    Some(path) => error!(%error, path = %path.display(), detail = %detail, "{}", notice.title()),
                    None => error!(%error, detail = %detail, "{}", notice.title()),
                },
                notice => match notice.tone() {
                    Level::ERROR => error!(detail = %detail, "{}", notice.title()),
                    Level::WARN => warn!(detail = %detail, "{}", notice.title()),
                    Level::INFO => info!(detail = %detail, "{}", notice.title()),
                    _ => debug!(detail = %detail, "{}", notice.title()),
                },
            }
        }
        Update::Busy {
            what: Some(what), level, ..
        } => {
            let level = if cfg!(feature = "gui") { Level::DEBUG } else { level };
            match level {
                Level::ERROR => error!(what = %what, "the warp service is working"),
                Level::WARN => warn!(what = %what, "the warp service is working"),
                Level::INFO => info!(what = %what, "the warp service is working"),
                _ => debug!(what = %what, "the warp service is working"),
            }
        }
        _ => {}
    }
}

async fn maybe_timeout(timeout: Option<Duration>) {
    if let Some(timeout) = timeout {
        tokio::time::sleep(timeout).await;
    } else {
        future::pending::<()>().await;
    }
}

fn write_output(output: Option<PathBuf>, export: &Export) {
    let default_name = jiff::ZonedDateTime::now()
        .strftime("archive_output-%Y-%m-%dT%H-%M-%S.json")
        .to_string();
    let mut output_file = output.unwrap_or_else(|| PathBuf::from(&default_name));

    info!("exporting collected data");
    loop {
        match write_json(&output_file, export) {
            Ok(()) => {
                let written_to = output_file.canonicalize().unwrap_or(output_file);
                info!(path = %written_to.display(), "wrote the output");
                return;
            }
            Err(e) => {
                error!(%e, path = %output_file.display(), "could not write the output");

                match pick_alternative_path(&default_name) {
                    Some(new_path) => output_file = new_path,
                    None => {
                        error!("no alternative path to write to, aborting");
                        return;
                    }
                }
            }
        }
    }
}

fn write_json(path: &Path, export: &Export) -> Result<(), Box<dyn Error>> {
    let file = File::create(path)?;
    serde_json::to_writer_pretty(&file, export)?;
    Ok(())
}

#[cfg(all(windows, feature = "gui"))]
fn pick_alternative_path(file_name: &str) -> Option<PathBuf> {
    rfd::FileDialog::new()
        .set_title("Select output file location")
        .set_file_name(file_name)
        .add_filter("JSON files", &["json"])
        .save_file()
}

#[cfg(not(all(windows, feature = "gui")))]
fn pick_alternative_path(_file_name: &str) -> Option<PathBuf> {
    None
}
