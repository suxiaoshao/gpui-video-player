use crate::{Error, VideoRuntimeProblem};
use async_channel::{Receiver, Sender};
use gst::message::MessageView;
use gstreamer as gst;
use gstreamer::prelude::*;
use gstreamer_app as gst_app;
use gstreamer_video as gst_video;
use parking_lot::{Mutex, RwLock};
use std::collections::VecDeque;
use std::future::{Future, poll_fn};
use std::pin::pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::task::Poll;
use std::time::{Duration, Instant};

const APPSINK_MAX_BUFFERS: u32 = 3;
const MAX_PRESENTATION_FRAMES: usize = 2;
const EVENT_CHANNEL_CAPACITY: usize = 32;
const CRITICAL_EVENT_CHANNEL_CAPACITY: usize = 4;
const PREPARE_POLL_INTERVAL: Duration = Duration::from_millis(25);
const PREPARE_TIMEOUT: Duration = Duration::from_secs(5);
const POSITION_EVENT_INTERVAL: Duration = Duration::from_millis(250);
const WORKER_POLL_INTERVAL: Duration = Duration::from_millis(16);
const MAX_VIDEO_LONG_EDGE: u32 = 1_920;
const MAX_VIDEO_SHORT_EDGE: u32 = 1_080;

/// Decoder selection policy scoped to one video pipeline.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DecoderPolicy {
    /// Let this playbin instance select the best available decoder.
    Auto,
    /// Enable playbin's per-instance `force-sw-decoders` flag.
    SoftwareOnly,
}

impl DecoderPolicy {
    fn playbin_flags(self) -> Option<&'static str> {
        match self {
            Self::Auto => None,
            Self::SoftwareOnly => {
                Some("video+audio+text+soft-volume+deinterlace+soft-colorbalance+force-sw-decoders")
            }
        }
    }
}

/// Runtime events emitted after preparation has completed.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum VideoEvent {
    Position {
        position: Duration,
        duration: Duration,
    },
    FrameAvailable,
    Ended,
    Error(VideoRuntimeProblem),
    Stopped,
}

/// Single-consumer event endpoint with bounded telemetry and a separate
/// reliable terminal lane.
///
/// Frame and position telemetry may be coalesced when the consumer is busy;
/// lifecycle errors, EOS, and stop completion never compete with telemetry.
pub struct VideoEventReceiver {
    critical: Receiver<VideoEvent>,
    telemetry: Receiver<VideoEvent>,
}

impl VideoEventReceiver {
    pub async fn recv(&self) -> Result<VideoEvent, async_channel::RecvError> {
        let critical = self.critical.recv();
        let telemetry = self.telemetry.recv();
        let mut critical = pin!(critical);
        let mut telemetry = pin!(telemetry);
        poll_fn(|cx| {
            let critical_result = critical.as_mut().poll(cx);
            if let Poll::Ready(Ok(event)) = critical_result {
                return Poll::Ready(Ok(event));
            }
            let telemetry_result = telemetry.as_mut().poll(cx);
            if let Poll::Ready(Ok(event)) = telemetry_result {
                return Poll::Ready(Ok(event));
            }
            if matches!(critical_result, Poll::Ready(Err(_)))
                && matches!(telemetry_result, Poll::Ready(Err(_)))
            {
                Poll::Ready(Err(async_channel::RecvError))
            } else {
                Poll::Pending
            }
        })
        .await
    }
}

/// A prepared, paused video and its typed runtime event stream.
pub struct PreparedVideo {
    pub video: Video,
    pub events: VideoEventReceiver,
}

/// A cancel-on-drop asynchronous preparation handle.
pub struct VideoPreparation {
    cancel: Arc<AtomicBool>,
    receiver: Receiver<Result<PreparedVideo, Error>>,
}

impl VideoPreparation {
    /// Wait asynchronously for preparation. Dropping this future cancels preparation.
    pub async fn wait(self) -> Result<PreparedVideo, Error> {
        match self.receiver.recv().await {
            Ok(result) => result,
            Err(_) => Err(Error::PreparationChannelClosed),
        }
    }

    /// Wait on a non-UI thread for preparation to finish.
    pub fn wait_blocking(self) -> Result<PreparedVideo, Error> {
        match self.receiver.recv_blocking() {
            Ok(result) => result,
            Err(_) => Err(Error::PreparationChannelClosed),
        }
    }

    pub fn cancel(&self) {
        self.cancel.store(true, Ordering::Release);
    }
}

impl Drop for VideoPreparation {
    fn drop(&mut self) {
        self.cancel();
    }
}

/// A handle for deterministic shutdown. Await it away from the GPUI foreground thread.
pub struct VideoStop {
    receiver: Receiver<Result<(), Error>>,
}

impl VideoStop {
    pub async fn wait(self) -> Result<(), Error> {
        match self.receiver.recv().await {
            Ok(result) => result,
            Err(_) => Err(Error::StopChannelClosed),
        }
    }

    pub fn wait_blocking(self) -> Result<(), Error> {
        match self.receiver.recv_blocking() {
            Ok(result) => result,
            Err(_) => Err(Error::StopChannelClosed),
        }
    }
}

/// Position in the media.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum Position {
    Time(Duration),
    Frame(u64),
}

impl From<Position> for gst::GenericFormattedValue {
    fn from(position: Position) -> Self {
        match position {
            Position::Time(time) => gst::ClockTime::from_nseconds(time.as_nanos() as _).into(),
            Position::Frame(frame) => gst::format::Default::from_u64(frame).into(),
        }
    }
}

impl From<Duration> for Position {
    fn from(time: Duration) -> Self {
        Self::Time(time)
    }
}

impl From<u64> for Position {
    fn from(frame: u64) -> Self {
        Self::Frame(frame)
    }
}

#[derive(Debug)]
pub(crate) struct Frame(gst::Sample);

impl Frame {
    fn empty() -> Self {
        Self(gst::Sample::builder().build())
    }

    pub fn readable(&self) -> Option<gst::BufferMap<'_, gst::buffer::Readable>> {
        self.0
            .buffer()
            .and_then(|buffer| buffer.map_readable().ok())
    }
}

/// Options applied while preparing one pipeline.
#[derive(Debug, Clone)]
pub struct VideoOptions {
    /// Presentation queue size. Values above two are clamped to two.
    pub frame_buffer_capacity: Option<usize>,
    pub looping: Option<bool>,
    pub speed: Option<f64>,
    pub decoder_policy: DecoderPolicy,
}

impl Default for VideoOptions {
    fn default() -> Self {
        Self {
            frame_buffer_capacity: Some(MAX_PRESENTATION_FRAMES),
            looping: Some(false),
            speed: Some(1.0),
            decoder_policy: DecoderPolicy::Auto,
        }
    }
}

#[derive(Debug)]
#[allow(unused)]
pub(crate) struct Internal {
    pub(crate) id: u64,
    pub(crate) source: gst::Pipeline,
    pub(crate) alive: Arc<AtomicBool>,
    pub(crate) worker: Option<std::thread::JoinHandle<()>>,
    pub(crate) decoder_policy: DecoderPolicy,

    pub(crate) width: i32,
    pub(crate) height: i32,
    pub(crate) framerate: f64,
    pub(crate) duration: Duration,
    pub(crate) speed: Arc<AtomicU64>,

    pub(crate) frame: Arc<Mutex<Frame>>,
    pub(crate) upload_frame: Arc<AtomicBool>,
    pub(crate) refresh_preroll: Arc<AtomicBool>,
    pub(crate) frame_buffer: Arc<Mutex<VecDeque<Frame>>>,
    pub(crate) frame_buffer_capacity: Arc<AtomicUsize>,
    pub(crate) looping: Arc<AtomicBool>,
    pub(crate) is_eos: Arc<AtomicBool>,

    pub(crate) display_width_override: Option<u32>,
    pub(crate) display_height_override: Option<u32>,
}

impl Internal {
    fn seek(&self, position: impl Into<Position>, accurate: bool) -> Result<(), Error> {
        let position = position.into();
        let current_speed = f64::from_bits(self.speed.load(Ordering::SeqCst));
        self.is_eos.store(false, Ordering::SeqCst);

        let mut flags = gst::SeekFlags::FLUSH;
        if accurate {
            flags |= gst::SeekFlags::ACCURATE;
        } else {
            flags |= gst::SeekFlags::KEY_UNIT;
            flags |= if current_speed >= 0.0 {
                gst::SeekFlags::SNAP_AFTER
            } else {
                gst::SeekFlags::SNAP_BEFORE
            };
        }

        match position {
            Position::Time(_) => self.source.seek(
                current_speed,
                flags,
                gst::SeekType::Set,
                gst::GenericFormattedValue::from(position),
                gst::SeekType::None,
                gst::ClockTime::NONE,
            )?,
            Position::Frame(_) => self.source.seek(
                current_speed,
                flags,
                gst::SeekType::Set,
                gst::GenericFormattedValue::from(position),
                gst::SeekType::None,
                gst::format::Default::NONE,
            )?,
        }

        self.frame_buffer.lock().clear();
        self.upload_frame.store(false, Ordering::SeqCst);
        self.refresh_preroll.store(true, Ordering::Release);
        Ok(())
    }

    fn set_speed(&mut self, speed: f64) -> Result<(), Error> {
        if !speed.is_finite() || speed.abs() < f64::EPSILON {
            return Err(Error::Caps);
        }
        let position = self
            .source
            .query_position::<gst::ClockTime>()
            .ok_or(Error::Duration)?;
        if speed > 0.0 {
            self.source.seek(
                speed,
                gst::SeekFlags::FLUSH | gst::SeekFlags::ACCURATE,
                gst::SeekType::Set,
                position,
                gst::SeekType::End,
                gst::ClockTime::ZERO,
            )?;
        } else {
            self.source.seek(
                speed,
                gst::SeekFlags::FLUSH | gst::SeekFlags::ACCURATE,
                gst::SeekType::Set,
                gst::ClockTime::ZERO,
                gst::SeekType::Set,
                position,
            )?;
        }
        self.speed.store(speed.to_bits(), Ordering::SeqCst);
        self.refresh_preroll.store(true, Ordering::Release);
        Ok(())
    }

    fn restart_stream(&mut self) -> Result<(), Error> {
        self.is_eos.store(false, Ordering::SeqCst);
        self.seek(Duration::ZERO, false)?;
        self.set_paused(false)
    }

    fn set_paused(&mut self, paused: bool) -> Result<(), Error> {
        if self.is_eos.load(Ordering::Acquire) && !paused {
            return self.restart_stream();
        }
        self.source
            .set_state(if paused {
                gst::State::Paused
            } else {
                gst::State::Playing
            })
            .map(|_| ())
            .map_err(Error::from)
    }

    fn paused(&self) -> bool {
        self.source.state(gst::ClockTime::ZERO).1 == gst::State::Paused
    }
}

/// A prepared multimedia video. Clones share one pipeline.
#[derive(Debug, Clone)]
pub struct Video(pub(crate) Arc<RwLock<Internal>>);

impl Drop for Video {
    fn drop(&mut self) {
        if Arc::strong_count(&self.0) == 1
            && let Some(mut inner) = self.0.try_write()
        {
            inner.alive.store(false, Ordering::Release);
            inner.worker.take();
        }
    }
}

impl Video {
    /// Begin preparation on a dedicated worker thread.
    pub fn prepare(uri: &url::Url) -> Result<VideoPreparation, Error> {
        Self::prepare_with_options(uri, VideoOptions::default())
    }

    /// Begin preparation on a dedicated worker thread with per-instance options.
    pub fn prepare_with_options(
        uri: &url::Url,
        options: VideoOptions,
    ) -> Result<VideoPreparation, Error> {
        let uri = uri.clone();
        let cancel = Arc::new(AtomicBool::new(false));
        let cancel_for_worker = Arc::clone(&cancel);
        let (sender, receiver) = async_channel::bounded(1);

        std::thread::Builder::new()
            .name("gpui-video-prepare".into())
            .spawn(move || {
                let result = prepare_video(&uri, options, &cancel_for_worker);
                if let Err(unsent) = sender.send_blocking(result) {
                    drop(unsent);
                }
            })?;

        Ok(VideoPreparation { cancel, receiver })
    }

    pub(crate) fn read(&self) -> parking_lot::RwLockReadGuard<'_, Internal> {
        self.0.read()
    }

    pub(crate) fn write(&self) -> parking_lot::RwLockWriteGuard<'_, Internal> {
        self.0.write()
    }

    pub fn decoder_policy(&self) -> DecoderPolicy {
        self.read().decoder_policy
    }

    pub fn size(&self) -> (i32, i32) {
        (self.read().width, self.read().height)
    }

    pub fn aspect_ratio(&self) -> f32 {
        let (width, height) = self.size();
        if width <= 0 || height <= 0 {
            1.0
        } else {
            width as f32 / height as f32
        }
    }

    pub fn set_display_width(&self, width: Option<u32>) {
        self.write().display_width_override = width;
    }

    pub fn set_display_height(&self, height: Option<u32>) {
        self.write().display_height_override = height;
    }

    pub fn set_display_size(&self, width: Option<u32>, height: Option<u32>) {
        let mut inner = self.write();
        inner.display_width_override = width;
        inner.display_height_override = height;
    }

    pub fn display_size(&self) -> (u32, u32) {
        let inner = self.read();
        let natural_width = inner.width.max(0) as u32;
        let natural_height = inner.height.max(0) as u32;
        let aspect_ratio = if natural_height == 0 {
            1.0
        } else {
            natural_width as f32 / natural_height as f32
        };

        match (inner.display_width_override, inner.display_height_override) {
            (Some(width), Some(height)) => (width, height),
            (Some(width), None) => {
                let height = if aspect_ratio <= f32::EPSILON {
                    natural_height
                } else {
                    (width as f32 / aspect_ratio).round() as u32
                };
                (width, height)
            }
            (None, Some(height)) => {
                let width = (height as f32 * aspect_ratio).round() as u32;
                (width, height)
            }
            (None, None) => (natural_width, natural_height),
        }
    }

    pub fn framerate(&self) -> f64 {
        self.read().framerate
    }

    pub fn set_volume(&self, volume: f64) {
        self.read()
            .source
            .set_property("volume", volume.clamp(0.0, 1.0));
    }

    pub fn volume(&self) -> f64 {
        self.read().source.property("volume")
    }

    pub fn set_muted(&self, muted: bool) {
        self.read().source.set_property("mute", muted);
    }

    pub fn muted(&self) -> bool {
        self.read().source.property("mute")
    }

    pub fn eos(&self) -> bool {
        self.read().is_eos.load(Ordering::Acquire)
    }

    pub fn looping(&self) -> bool {
        self.read().looping.load(Ordering::SeqCst)
    }

    pub fn set_looping(&self, looping: bool) {
        self.read().looping.store(looping, Ordering::SeqCst);
    }

    pub fn set_paused(&self, paused: bool) -> Result<(), Error> {
        self.write().set_paused(paused)
    }

    pub fn paused(&self) -> bool {
        self.read().paused()
    }

    pub fn seek(&self, position: impl Into<Position>, accurate: bool) -> Result<(), Error> {
        self.read().seek(position, accurate)
    }

    pub fn set_speed(&self, speed: f64) -> Result<(), Error> {
        self.write().set_speed(speed)
    }

    pub fn speed(&self) -> f64 {
        f64::from_bits(self.read().speed.load(Ordering::SeqCst))
    }

    pub fn position(&self) -> Duration {
        query_position(&self.read().source)
    }

    pub fn duration(&self) -> Duration {
        self.read().duration
    }

    pub fn restart_stream(&self) -> Result<(), Error> {
        self.write().restart_stream()
    }

    /// Stop the shared pipeline and return an explicit background wait handle.
    pub fn stop(&self) -> Result<VideoStop, Error> {
        let (pipeline, worker) = {
            let mut inner = self.write();
            inner.alive.store(false, Ordering::Release);
            (inner.source.clone(), inner.worker.take())
        };
        let (sender, receiver) = async_channel::bounded(1);

        std::thread::Builder::new()
            .name("gpui-video-stop".into())
            .spawn(move || {
                let state_result = pipeline
                    .set_state(gst::State::Null)
                    .map(|_| ())
                    .map_err(Error::from);
                let join_result = match worker {
                    Some(worker) => worker.join().map_err(|_| Error::WorkerPanicked),
                    None => Ok(()),
                };
                let result = state_result.and(join_result);
                if let Err(unsent) = sender.send_blocking(result) {
                    drop(unsent);
                }
            })?;

        Ok(VideoStop { receiver })
    }

    /// Get the underlying pipeline for diagnostics and feature-local integration.
    pub fn pipeline(&self) -> gst::Pipeline {
        self.read().source.clone()
    }

    pub fn current_frame_data(&self) -> Option<(Vec<u8>, u32, u32)> {
        let inner = self.read();
        let frame = inner.frame.lock();
        let readable = frame.readable()?;
        let data = readable.as_slice().to_vec();
        (!data.is_empty()).then_some((data, inner.width as u32, inner.height as u32))
    }

    pub fn take_frame_ready(&self) -> bool {
        self.read().upload_frame.swap(false, Ordering::SeqCst)
    }

    /// Configure the bounded presentation queue. Values above two are clamped.
    pub fn set_frame_buffer_capacity(&self, capacity: usize) {
        let capacity = capacity.min(MAX_PRESENTATION_FRAMES);
        let inner = self.read();
        inner
            .frame_buffer_capacity
            .store(capacity, Ordering::SeqCst);
        let mut frames = inner.frame_buffer.lock();
        while frames.len() > capacity {
            frames.pop_front();
        }
    }

    pub fn frame_buffer_capacity(&self) -> usize {
        self.read().frame_buffer_capacity.load(Ordering::SeqCst)
    }

    pub fn pop_buffered_frame(&self) -> Option<(Vec<u8>, u32, u32)> {
        let (width, height) = self.size();
        let inner = self.read();
        let frame = inner.frame_buffer.lock().pop_front()?;
        let readable = frame.readable()?;
        let data = readable.as_slice().to_vec();
        (!data.is_empty()).then_some((data, width as u32, height as u32))
    }

    pub fn buffered_len(&self) -> usize {
        self.read().frame_buffer.lock().len()
    }
}

fn prepare_video(
    uri: &url::Url,
    options: VideoOptions,
    cancel: &AtomicBool,
) -> Result<PreparedVideo, Error> {
    if cancel.load(Ordering::Acquire) {
        return Err(Error::Cancelled);
    }
    gst::init()?;

    let flags = options
        .decoder_policy
        .playbin_flags()
        .map(|flags| format!(" flags=\"{flags}\""))
        .unwrap_or_default();
    let description = format!(
        "playbin uri=\"{}\"{} video-sink=\"videoscale ! videoconvert ! queue leaky=downstream max-size-buffers={} max-size-bytes=0 max-size-time=0 ! appsink name=gpui_video drop=true max-buffers={} enable-last-sample=false caps=video/x-raw,format=NV12,pixel-aspect-ratio=1/1\"",
        uri.as_str(),
        flags,
        APPSINK_MAX_BUFFERS,
        APPSINK_MAX_BUFFERS,
    );
    let pipeline = gst::parse::launch(&description)?
        .downcast::<gst::Pipeline>()
        .map_err(|_| Error::Cast)?;
    let mut pipeline_guard = PreparationPipelineGuard::new(pipeline.clone());
    let video_sink: gst::Element = pipeline.property("video-sink");
    let video_bin = video_sink.downcast::<gst::Bin>().map_err(|_| Error::Cast)?;
    let appsink = video_bin
        .by_name("gpui_video")
        .ok_or_else(|| Error::AppSink("gpui_video".into()))?
        .downcast::<gst_app::AppSink>()
        .map_err(|_| Error::Cast)?;

    if cancel.load(Ordering::Acquire) {
        stop_pipeline(&pipeline);
        return Err(Error::Cancelled);
    }
    pipeline.set_state(gst::State::Paused)?;
    wait_for_preroll(&pipeline, cancel)?;

    let preroll = appsink.try_pull_preroll(gst::ClockTime::from_mseconds(100));
    let caps = preroll
        .as_ref()
        .and_then(|sample| sample.caps())
        .map(ToOwned::to_owned)
        .or_else(|| {
            appsink
                .static_pad("sink")
                .and_then(|pad| pad.current_caps())
        })
        .ok_or_else(|| {
            stop_pipeline(&pipeline);
            Error::Caps
        })?;
    let structure = caps.structure(0).ok_or_else(|| {
        stop_pipeline(&pipeline);
        Error::Caps
    })?;
    let width = structure.get::<i32>("width").map_err(|_| Error::Caps)?;
    let height = structure.get::<i32>("height").map_err(|_| Error::Caps)?;
    validate_resolution(width, height)?;
    let fraction = structure
        .get::<gst::Fraction>("framerate")
        .map_err(|_| Error::Caps)?;
    let framerate = fraction.numer() as f64 / fraction.denom() as f64;
    let video_info = gst_video::VideoInfo::from_caps(&caps).map_err(|_| Error::Caps)?;
    validate_video_layout(width, height, &video_info)?;
    if !framerate.is_finite() || framerate <= f64::EPSILON {
        stop_pipeline(&pipeline);
        return Err(Error::Framerate(framerate));
    }

    if cancel.load(Ordering::Acquire) {
        stop_pipeline(&pipeline);
        return Err(Error::Cancelled);
    }

    let duration = query_duration(&pipeline);
    let frame = Arc::new(Mutex::new(preroll.map(Frame).unwrap_or_else(Frame::empty)));
    let upload_frame = Arc::new(AtomicBool::new(frame.lock().0.buffer().is_some()));
    let refresh_preroll = Arc::new(AtomicBool::new(false));
    let frame_buffer = Arc::new(Mutex::new(VecDeque::new()));
    let frame_buffer_capacity = Arc::new(AtomicUsize::new(
        options
            .frame_buffer_capacity
            .unwrap_or_default()
            .min(MAX_PRESENTATION_FRAMES),
    ));
    let alive = Arc::new(AtomicBool::new(true));
    let looping = Arc::new(AtomicBool::new(options.looping.unwrap_or(false)));
    let speed_value = options.speed.unwrap_or(1.0);
    if !speed_value.is_finite() || speed_value.abs() < f64::EPSILON {
        stop_pipeline(&pipeline);
        return Err(Error::Caps);
    }
    let speed = Arc::new(AtomicU64::new(speed_value.to_bits()));
    let is_eos = Arc::new(AtomicBool::new(false));
    let (critical_event_sender, critical_events) =
        async_channel::bounded(CRITICAL_EVENT_CHANNEL_CAPACITY);
    let (telemetry_event_sender, telemetry_events) = async_channel::bounded(EVENT_CHANNEL_CAPACITY);

    let worker = spawn_video_worker(
        pipeline.clone(),
        appsink,
        Arc::clone(&alive),
        Arc::clone(&looping),
        Arc::clone(&speed),
        Arc::clone(&is_eos),
        Arc::clone(&frame),
        Arc::clone(&upload_frame),
        Arc::clone(&refresh_preroll),
        Arc::clone(&frame_buffer),
        Arc::clone(&frame_buffer_capacity),
        duration,
        critical_event_sender,
        telemetry_event_sender,
    )?;

    static NEXT_ID: AtomicU64 = AtomicU64::new(0);
    let video = Video(Arc::new(RwLock::new(Internal {
        id: NEXT_ID.fetch_add(1, Ordering::Relaxed),
        source: pipeline,
        alive,
        worker: Some(worker),
        decoder_policy: options.decoder_policy,
        width,
        height,
        framerate,
        duration,
        speed,
        frame,
        upload_frame,
        refresh_preroll,
        frame_buffer,
        frame_buffer_capacity,
        looping,
        is_eos,
        display_width_override: None,
        display_height_override: None,
    })));

    if (speed_value - 1.0).abs() > f64::EPSILON {
        video.set_speed(speed_value)?;
    }
    pipeline_guard.disarm();
    Ok(PreparedVideo {
        video,
        events: VideoEventReceiver {
            critical: critical_events,
            telemetry: telemetry_events,
        },
    })
}

struct PreparationPipelineGuard(Option<gst::Pipeline>);

impl PreparationPipelineGuard {
    fn new(pipeline: gst::Pipeline) -> Self {
        Self(Some(pipeline))
    }

    fn disarm(&mut self) {
        self.0 = None;
    }
}

impl Drop for PreparationPipelineGuard {
    fn drop(&mut self) {
        if let Some(pipeline) = self.0.take() {
            stop_pipeline(&pipeline);
        }
    }
}

#[allow(clippy::too_many_arguments)]
fn spawn_video_worker(
    pipeline: gst::Pipeline,
    appsink: gst_app::AppSink,
    alive: Arc<AtomicBool>,
    looping: Arc<AtomicBool>,
    speed: Arc<AtomicU64>,
    is_eos: Arc<AtomicBool>,
    frame: Arc<Mutex<Frame>>,
    upload_frame: Arc<AtomicBool>,
    refresh_preroll: Arc<AtomicBool>,
    frame_buffer: Arc<Mutex<VecDeque<Frame>>>,
    frame_buffer_capacity: Arc<AtomicUsize>,
    duration: Duration,
    critical_events: Sender<VideoEvent>,
    telemetry_events: Sender<VideoEvent>,
) -> Result<std::thread::JoinHandle<()>, Error> {
    let bus = pipeline.bus().ok_or(Error::Bus)?;
    Ok(std::thread::Builder::new()
        .name("gpui-video-runtime".into())
        .spawn(move || {
            let mut last_position_event = Instant::now() - POSITION_EVENT_INTERVAL;
            while alive.load(Ordering::Acquire) {
                while let Some(message) = bus.timed_pop(gst::ClockTime::ZERO) {
                    match message.view() {
                        MessageView::Eos(_) => {
                            if looping.load(Ordering::Acquire) {
                                if restart_loop(&pipeline, &speed).is_err() {
                                    is_eos.store(true, Ordering::Release);
                                    send_critical_event(
                                        &critical_events,
                                        VideoEvent::Error(VideoRuntimeProblem::LoopRestart),
                                    );
                                    alive.store(false, Ordering::Release);
                                } else {
                                    frame_buffer.lock().clear();
                                    upload_frame.store(false, Ordering::Release);
                                }
                            } else {
                                is_eos.store(true, Ordering::Release);
                                send_critical_event(&critical_events, VideoEvent::Ended);
                            }
                        }
                        MessageView::Error(_) => {
                            send_critical_event(
                                &critical_events,
                                VideoEvent::Error(VideoRuntimeProblem::Pipeline),
                            );
                            alive.store(false, Ordering::Release);
                        }
                        _ => {}
                    }
                }

                let playing = pipeline.state(gst::ClockTime::ZERO).1 == gst::State::Playing;
                if playing && !is_eos.load(Ordering::Acquire) {
                    if let Some(sample) = appsink.try_pull_sample(gst::ClockTime::from_mseconds(16))
                    {
                        install_sample(
                            sample,
                            &frame,
                            &upload_frame,
                            &frame_buffer,
                            &frame_buffer_capacity,
                            &critical_events,
                            &telemetry_events,
                        );
                    }
                } else if refresh_preroll.swap(false, Ordering::AcqRel)
                    && let Some(sample) =
                        appsink.try_pull_preroll(gst::ClockTime::from_mseconds(16))
                {
                    install_sample(
                        sample,
                        &frame,
                        &upload_frame,
                        &frame_buffer,
                        &frame_buffer_capacity,
                        &critical_events,
                        &telemetry_events,
                    );
                } else {
                    std::thread::sleep(WORKER_POLL_INTERVAL);
                }

                if last_position_event.elapsed() >= POSITION_EVENT_INTERVAL {
                    send_telemetry_event(
                        &telemetry_events,
                        VideoEvent::Position {
                            position: query_position(&pipeline),
                            duration,
                        },
                    );
                    last_position_event = Instant::now();
                }
            }

            if pipeline.set_state(gst::State::Null).is_err() {
                send_critical_event(
                    &critical_events,
                    VideoEvent::Error(VideoRuntimeProblem::Pipeline),
                );
            }
            send_critical_event(&critical_events, VideoEvent::Stopped);
        })?)
}

fn install_sample(
    sample: gst::Sample,
    frame: &Mutex<Frame>,
    upload_frame: &AtomicBool,
    frame_buffer: &Mutex<VecDeque<Frame>>,
    frame_buffer_capacity: &AtomicUsize,
    critical_events: &Sender<VideoEvent>,
    telemetry_events: &Sender<VideoEvent>,
) {
    let readable = sample
        .buffer()
        .and_then(|buffer| buffer.map_readable().ok());
    if readable.is_none() {
        send_critical_event(
            critical_events,
            VideoEvent::Error(VideoRuntimeProblem::Frame),
        );
        return;
    }
    drop(readable);
    *frame.lock() = Frame(sample.clone());
    let capacity = frame_buffer_capacity
        .load(Ordering::Acquire)
        .min(MAX_PRESENTATION_FRAMES);
    if capacity > 0 {
        let mut frames = frame_buffer.lock();
        frames.push_back(Frame(sample));
        while frames.len() > capacity {
            frames.pop_front();
        }
    }
    if !upload_frame.swap(true, Ordering::AcqRel) {
        send_telemetry_event(telemetry_events, VideoEvent::FrameAvailable);
    }
}

fn send_telemetry_event(sender: &Sender<VideoEvent>, event: VideoEvent) {
    match sender.try_send(event) {
        Ok(()) | Err(async_channel::TrySendError::Closed(_)) => {}
        Err(async_channel::TrySendError::Full(_)) => {}
    }
}

fn send_critical_event(sender: &Sender<VideoEvent>, event: VideoEvent) {
    // At most Error/EOS + Stopped can be emitted for one runtime. Keeping a
    // distinct bounded lane makes those events reliable without allowing
    // position/frame telemetry to grow or block shutdown.
    match sender.try_send(event) {
        Ok(()) | Err(async_channel::TrySendError::Closed(_)) => {}
        Err(async_channel::TrySendError::Full(_)) => {
            debug_assert!(false, "critical video event lane exhausted");
        }
    }
}

fn wait_for_preroll(pipeline: &gst::Pipeline, cancel: &AtomicBool) -> Result<(), Error> {
    let started = Instant::now();
    loop {
        if cancel.load(Ordering::Acquire) {
            stop_pipeline(pipeline);
            return Err(Error::Cancelled);
        }
        let (state_result, current, _) = pipeline.state(gst::ClockTime::from_mseconds(
            PREPARE_POLL_INTERVAL.as_millis() as u64,
        ));
        if state_result.is_err() {
            stop_pipeline(pipeline);
            return state_result.map(|_| ()).map_err(Error::from);
        }
        if current == gst::State::Paused || current == gst::State::Playing {
            return Ok(());
        }
        if started.elapsed() >= PREPARE_TIMEOUT {
            stop_pipeline(pipeline);
            return Err(Error::PreparationTimeout);
        }
    }
}

fn validate_video_layout(
    width: i32,
    height: i32,
    video_info: &gst_video::VideoInfo,
) -> Result<(), Error> {
    let (Ok(width), Ok(height)) = (usize::try_from(width), usize::try_from(height)) else {
        return Err(Error::Caps);
    };
    let y_size = width.checked_mul(height).ok_or(Error::Caps)?;
    let expected_size = y_size.checked_add(y_size / 2).ok_or(Error::Caps)?;
    if video_info.stride().first().copied() != Some(width as i32)
        || video_info.stride().get(1).copied() != Some(width as i32)
        || video_info.offset().first().copied() != Some(0)
        || video_info.offset().get(1).copied() != Some(y_size)
        || video_info.size() != expected_size
    {
        return Err(Error::Caps);
    }
    Ok(())
}

fn validate_resolution(width: i32, height: i32) -> Result<(), Error> {
    let (Ok(width), Ok(height)) = (u32::try_from(width), u32::try_from(height)) else {
        return Err(Error::Caps);
    };
    if width == 0 || height == 0 {
        return Err(Error::Caps);
    }
    let long_edge = width.max(height);
    let short_edge = width.min(height);
    if long_edge > MAX_VIDEO_LONG_EDGE || short_edge > MAX_VIDEO_SHORT_EDGE {
        Err(Error::ResolutionUnsupported { width, height })
    } else {
        Ok(())
    }
}

fn restart_loop(pipeline: &gst::Pipeline, speed: &AtomicU64) -> Result<(), Error> {
    let speed = f64::from_bits(speed.load(Ordering::Acquire));
    let mut flags = gst::SeekFlags::FLUSH | gst::SeekFlags::KEY_UNIT;
    flags |= if speed >= 0.0 {
        gst::SeekFlags::SNAP_AFTER
    } else {
        gst::SeekFlags::SNAP_BEFORE
    };
    pipeline.seek(
        speed,
        flags,
        gst::SeekType::Set,
        gst::GenericFormattedValue::from(gst::ClockTime::ZERO),
        gst::SeekType::None,
        gst::ClockTime::NONE,
    )?;
    Ok(())
}

fn query_position(pipeline: &gst::Pipeline) -> Duration {
    Duration::from_nanos(
        pipeline
            .query_position::<gst::ClockTime>()
            .map_or(0, |position| position.nseconds()),
    )
}

fn query_duration(pipeline: &gst::Pipeline) -> Duration {
    Duration::from_nanos(
        pipeline
            .query_duration::<gst::ClockTime>()
            .map_or(0, |duration| duration.nseconds()),
    )
}

fn stop_pipeline(pipeline: &gst::Pipeline) {
    if pipeline.set_state(gst::State::Null).is_err() {
        log::error!("failed to stop a video pipeline after preparation failure");
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::path::PathBuf;

    #[test]
    fn defaults_are_paused_safe_and_bounded() {
        let options = VideoOptions::default();
        assert_eq!(options.decoder_policy, DecoderPolicy::Auto);
        assert_eq!(options.frame_buffer_capacity, Some(2));
        assert_eq!(options.looping, Some(false));
    }

    #[test]
    fn software_policy_is_scoped_to_playbin_flags() {
        assert_eq!(DecoderPolicy::Auto.playbin_flags(), None);
        assert!(
            DecoderPolicy::SoftwareOnly
                .playbin_flags()
                .is_some_and(|flags| flags.contains("force-sw-decoders"))
        );
    }

    #[test]
    fn resolution_gate_accepts_horizontal_and_vertical_1080p_only() {
        assert!(validate_resolution(1920, 1080).is_ok());
        assert!(validate_resolution(1080, 1920).is_ok());
        assert!(matches!(
            validate_resolution(1921, 1080),
            Err(Error::ResolutionUnsupported {
                width: 1921,
                height: 1080
            })
        ));
        assert!(matches!(
            validate_resolution(1920, 1081),
            Err(Error::ResolutionUnsupported {
                width: 1920,
                height: 1081
            })
        ));
    }

    #[test]
    fn preparation_handle_cancels_on_drop() {
        let cancel = Arc::new(AtomicBool::new(false));
        let (_sender, receiver) = async_channel::bounded(1);
        drop(VideoPreparation {
            cancel: Arc::clone(&cancel),
            receiver,
        });
        assert!(cancel.load(Ordering::Acquire));
    }

    #[test]
    fn lifecycle_handles_are_send() {
        fn assert_send<T: Send>() {}
        assert_send::<VideoPreparation>();
        assert_send::<VideoStop>();
        assert_send::<PreparedVideo>();
    }

    #[test]
    #[ignore = "requires a configured native GStreamer plugin runtime"]
    fn fixture_policies_prepare_paused_and_stop_deterministically() -> Result<(), Error> {
        let path = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("assets/test1.mp4");
        let uri = url::Url::from_file_path(path).map_err(|_| Error::Uri)?;
        for decoder_policy in [DecoderPolicy::Auto, DecoderPolicy::SoftwareOnly] {
            let prepared = Video::prepare_with_options(
                &uri,
                VideoOptions {
                    decoder_policy,
                    ..VideoOptions::default()
                },
            )?
            .wait_blocking()?;

            assert!(prepared.video.paused());
            assert_eq!(prepared.video.frame_buffer_capacity(), 2);
            assert_eq!(prepared.video.decoder_policy(), decoder_policy);
            prepared.video.stop()?.wait_blocking()?;
        }
        Ok(())
    }
}
