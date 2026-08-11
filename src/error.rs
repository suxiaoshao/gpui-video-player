use gstreamer as gst;
use thiserror::Error;

/// Stable categories for failures reported after a video has been prepared.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum VideoRuntimeProblem {
    Pipeline,
    Frame,
    LoopRestart,
}

#[derive(Debug, Error)]
pub enum Error {
    #[error("gstreamer operation failed")]
    Glib,
    #[error("gstreamer property operation failed")]
    Bool,
    #[error("failed to get the gstreamer bus")]
    Bus,
    #[error("failed to get AppSink element with name='{0}' from gstreamer pipeline")]
    AppSink(String),
    #[error("gstreamer state change failed")]
    StateChange,
    #[error("failed to cast gstreamer element")]
    Cast,
    #[error("video worker I/O failed")]
    Io,
    #[error("invalid URI")]
    Uri,
    #[error("failed to get media capabilities")]
    Caps,
    #[error("video resolution {width}x{height} exceeds the supported preview envelope")]
    ResolutionUnsupported { width: u32, height: u32 },
    #[error("failed to query media duration or position")]
    Duration,
    #[error("failed to sync with playback")]
    Sync,
    #[error("failed to lock internal sync primitive")]
    Lock,
    #[error("invalid framerate: {0}")]
    Framerate(f64),
    #[error("video preparation was cancelled")]
    Cancelled,
    #[error("video preparation timed out")]
    PreparationTimeout,
    #[error("video preparation result channel closed")]
    PreparationChannelClosed,
    #[error("video stop result channel closed")]
    StopChannelClosed,
    #[error("video worker panicked")]
    WorkerPanicked,
}

impl From<glib::Error> for Error {
    fn from(_: glib::Error) -> Self {
        Self::Glib
    }
}

impl From<glib::BoolError> for Error {
    fn from(_: glib::BoolError) -> Self {
        Self::Bool
    }
}

impl From<gst::StateChangeError> for Error {
    fn from(_: gst::StateChangeError) -> Self {
        Self::StateChange
    }
}

impl From<std::io::Error> for Error {
    fn from(_: std::io::Error) -> Self {
        Self::Io
    }
}
