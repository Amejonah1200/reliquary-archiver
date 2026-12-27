//! Stops the application when the operating system tells it to.
//!
//! Ctrl+C (SIGINT) and SIGTERM (`docker stop`, systemd, a plain `kill`) don't want the process gone
//! at once, they want the capture to stop. A [`Shutdown`] is how the parts of the program hear that:
//! the packet loop ends, the warp database takes what the capture last saw and is flushed, and the
//! export is written unless `--no-export` was given. The WebSocket server goes with the runtime once
//! the capture is done.
//!
//! Asking again while that stop is still being made ends the program right away: asking twice means
//! the graceful stop isn't coming, and there is nothing left to wait for.
//!
//! Windows has Ctrl+C, but no signal a running process can catch as SIGTERM, so only Ctrl+C stops it
//! there.

use std::fmt;
use std::future::pending;
use std::io::Write;

use tokio::sync::watch;
use tracing::{error, info, warn};

/// Ends the program before the graceful stop is finished, because a second signal asked for it
const FORCED_EXIT_CODE: i32 = 1;

/// What the operating system sent to ask the program to stop
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Signal {
    /// SIGINT: Ctrl+C in a terminal
    Interrupt,
    /// SIGTERM: `docker stop`, systemd, `kill`. Windows has no signal a process can catch, so only
    /// Unix sends one
    #[cfg_attr(not(unix), allow(dead_code))]
    Terminate,
}

impl Signal {
    /// The name the operating system gives this signal
    pub fn name(self) -> &'static str {
        match self {
            Signal::Interrupt => "SIGINT",
            Signal::Terminate => "SIGTERM",
        }
    }
}

impl fmt::Display for Signal {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.name())
    }
}

/// The signals that ask the program to stop, as [`Shutdown::listening`] says them
#[cfg(unix)]
const LISTENING_FOR: &str = "SIGINT and SIGTERM";
#[cfg(windows)]
const LISTENING_FOR: &str = "Ctrl+C";
#[cfg(not(any(unix, windows)))]
const LISTENING_FOR: &str = "nothing this platform can catch";

/// Says whether the application has been told to stop, and which signal told it
#[derive(Clone)]
pub struct Shutdown {
    /// Tells the application to stop
    stop_tx: watch::Sender<Option<Signal>>,
    /// What was told, seen by everything that stops with it
    stop_rx: watch::Receiver<Option<Signal>>,
}

impl Shutdown {
    /// A shutdown nothing listens for: only [`Shutdown::stop`] stops it
    pub fn new() -> Self {
        let (stop_tx, stop_rx) = watch::channel(None);
        Self { stop_tx, stop_rx }
    }

    /// A shutdown that stops when the operating system asks the program to stop
    pub fn listening() -> Self {
        let shutdown = Self::new();
        info!(signals = LISTENING_FOR, "listening for the program to be stopped");
        tokio::spawn(listen(shutdown.clone()));
        shutdown
    }

    /// Whether something has asked the application to stop
    pub fn is_stopping(&self) -> bool {
        self.stop_rx.borrow().is_some()
    }

    /// Waits until something asks the application to stop, and returns the signal that did
    pub async fn wait(&self) -> Signal {
        let mut stopping = self.stop_rx.clone();

        loop {
            if let Some(signal) = *stopping.borrow_and_update() {
                return signal;
            }

            // Only [`Shutdown::stop`] changes this, and the sender is held here, so an error means
            // nothing will ever ask to stop
            if stopping.changed().await.is_err() {
                pending::<Signal>().await;
            }
        }
    }

    /// Tells everything holding this that the application should stop. Which signal got the stop
    /// going stays what it is reported as, however many ask afterwards
    pub fn stop(&self, signal: Signal) {
        if self.is_stopping() {
            return;
        }
        self.stop_tx.send(Some(signal)).ok();
    }
}

/// Waits for the signals: the first stops the application, another one ends it without finishing
async fn listen(shutdown: Shutdown) {
    let Some(signal) = receive().await else {
        // Nothing to catch on this platform, so nothing stops the program
        return;
    };

    info!(signal = %signal, "asked to stop, finishing what the capture has learned");
    shutdown.stop(signal);

    // A second ask means the graceful stop isn't coming, so don't wait for it to finish
    let Some(repeated) = receive().await else {
        return;
    };

    error!(signal = %repeated, "asked to stop again, exiting before the capture finished");

    // The console log is buffered when it isn't a terminal, so it has to reach it before exiting
    std::io::stdout().flush().ok();
    std::process::exit(FORCED_EXIT_CODE);
}

/// The next signal asking the program to stop, or `None` where the platform has none to catch
async fn receive() -> Option<Signal> {
    #[cfg(unix)]
    return receive_unix().await;

    #[cfg(windows)]
    return receive_windows().await;

    #[cfg(not(any(unix, windows)))]
    return None;
}

/// Ctrl+C and SIGTERM, whichever arrives first
#[cfg(unix)]
async fn receive_unix() -> Option<Signal> {
    use tokio::signal::unix::{SignalKind, signal};

    // Registering a handler fails only when the process can't install one at all, which leaves the
    // capture running to its own timeout rather than stopping it on a signal that never arrives
    let mut interrupt = match signal(SignalKind::interrupt()) {
        Ok(interrupt) => interrupt,
        Err(e) => {
            warn!(%e, "could not listen for SIGINT, so nothing stops the capture");
            return None;
        }
    };

    // SIGTERM is what process managers send. Where it can't be listened for, Ctrl+C still stops
    let Ok(mut terminate) = signal(SignalKind::terminate()) else {
        warn!("could not listen for SIGTERM, only SIGINT stops the capture");
        interrupt.recv().await;
        return Some(Signal::Interrupt);
    };

    Some(tokio::select! {
        _ = interrupt.recv() => Signal::Interrupt,
        _ = terminate.recv() => Signal::Terminate,
    })
}

/// Ctrl+C, the closest thing Windows has to SIGINT
#[cfg(windows)]
async fn receive_windows() -> Option<Signal> {
    let Ok(mut interrupt) = tokio::signal::windows::ctrl_c() else {
        warn!("could not listen for Ctrl+C, so nothing stops the capture");
        return None;
    };

    interrupt.recv().await;
    Some(Signal::Interrupt)
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use tokio::time::timeout;

    use super::*;

    /// How long a stop that never comes is given before the test calls it missing
    const TOO_LONG: Duration = Duration::from_millis(50);

    #[tokio::test]
    async fn nothing_stops_before_it_is_asked() {
        let shutdown = Shutdown::new();
        assert!(!shutdown.is_stopping());

        // Waiting for a stop that isn't asked for doesn't finish on its own
        assert!(timeout(TOO_LONG, shutdown.wait()).await.is_err());
    }

    #[tokio::test]
    async fn a_stop_is_seen_by_everyone_and_says_which_signal_asked() {
        let shutdown = Shutdown::new();
        let holding = shutdown.clone();
        let waiting = tokio::spawn(async move { holding.wait().await });

        shutdown.stop(Signal::Terminate);

        // Everyone holding it sees the stop, and the one waiting for it wakes up
        assert!(shutdown.is_stopping());
        assert_eq!(shutdown.wait().await, Signal::Terminate);
        assert_eq!(waiting.await.unwrap(), Signal::Terminate);
    }

    #[tokio::test]
    async fn a_stop_that_already_happened_is_reported_right_away() {
        let shutdown = Shutdown::new();
        shutdown.stop(Signal::Interrupt);

        // Nothing waits, so a loop that checks for a stop between packets doesn't hang on it
        assert_eq!(timeout(TOO_LONG, shutdown.wait()).await.unwrap(), Signal::Interrupt);
    }

    #[tokio::test]
    async fn the_signal_that_started_the_stop_is_the_one_kept() {
        let shutdown = Shutdown::new();
        shutdown.stop(Signal::Interrupt);
        shutdown.stop(Signal::Terminate);

        assert_eq!(shutdown.wait().await, Signal::Interrupt);
    }

    #[test]
    fn signals_are_named_as_the_operating_system_names_them() {
        assert_eq!(Signal::Interrupt.to_string(), "SIGINT");
        assert_eq!(Signal::Terminate.to_string(), "SIGTERM");
    }
}
