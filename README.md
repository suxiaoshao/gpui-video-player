# `gpui-video-player`

A video player library for [gpui](https://github.com/zed-industries/zed/tree/main/crates/gpui) applications, built on top of GStreamer. This library provides efficient video playback with hardware-accelerated rendering on supported platforms.

![screenshot](./assets/screenshot.png)

## Installation

### GStreamer Dependencies

This library requires GStreamer and its plugins to be installed on your system. Please refer to the [GStreamer Rust bindings installation guide](https://github.com/sdroege/gstreamer-rs?tab=readme-ov-file#installation) for detailed instructions.

**Minimum Requirements:**
- GStreamer 1.20+
- gst-plugins-base 1.20+
- gst-plugins-good (recommended)
- gst-plugins-bad (recommended for additional codec support)

### Adding to Your Project

Add this to your `Cargo.toml`:

```toml
[dependencies]
gpui-video-player = { git = "https://github.com/suxiaoshao/gpui-video-player", rev = "<reviewed-fork-commit>" }
```

**Note:** Consumers should replace the example revision with the reviewed fork
commit and keep it exact. This fork is tested against Zed GPUI revision
`1a246efd7e1b83ab568ec5e3e6c1a43a42e1abba`.

## Usage

### Basic Video Playback

```rust
use gpui::{App, Context, Render, Window, WindowOptions, div, prelude::*};
use gpui_video_player::{PreparedVideo, Video, video};
use std::path::PathBuf;
use url::Url;

struct VideoPlayer {
    video: Video,
}

impl Render for VideoPlayer {
    fn render(&mut self, _window: &mut Window, _cx: &mut Context<Self>) -> impl IntoElement {
        div()
            .size_full()
            .flex()
            .items_center()
            .justify_center()
            .child(
                video(self.video.clone())
                    .id("main-video")
                    .buffer_capacity(2), // The presentation queue is capped at 2
            )
    }
}

fn main() {
    env_logger::init();
    let uri = Url::from_file_path(
        PathBuf::from("./path/to/your/video.mp4"),
    ).expect("invalid file path");
    // Production GPUI code should await this handle from an owner-bound async
    // task. This standalone example waits before GPUI starts.
    let PreparedVideo { video, events: _ } = Video::prepare(&uri)
        .expect("failed to spawn preparation")
        .wait_blocking()
        .expect("failed to prepare video");

    gpui_platform::application().run(move |cx: &mut App| {
        cx.open_window(
            WindowOptions {
                focus: true,
                ..Default::default()
            },
            move |_, cx| {
                cx.new(|_| VideoPlayer { video: video.clone() })
            },
        ).unwrap();
        cx.activate(true);
    });
}
```

### Video Controls

```rust
use gpui_video_player::Video;
use std::time::Duration;

// Playback control
video.set_paused(true)?;  // Pause
video.set_paused(false)?; // Resume

// Seeking
video.seek(Duration::from_secs(30), false)?; // Seek to 30 seconds

// Volume control
video.set_volume(0.5); // 50% volume
video.set_muted(true); // Mute

// Speed control
video.set_speed(2.0)?; // 2x speed

// Display size
video.set_display_width(Some(800)); // Override width
video.set_display_height(Some(600)); // Override height
```

### Advanced Configuration

```rust
use gpui_video_player::{DecoderPolicy, Video, VideoOptions, video};

let options = VideoOptions {
    frame_buffer_capacity: Some(2),  // Values above two are clamped
    looping: Some(true),            // Enable looping
    speed: Some(1.5),               // 1.5x speed
    decoder_policy: DecoderPolicy::Auto,
};

let prepared = Video::prepare_with_options(&uri, options)?.wait().await?;
let video = prepared.video; // Prepared pipelines always start paused.
```

### Looping Playback Example

```rust
use gpui_video_player::{Video, VideoOptions};

let looped_video = Video::prepare_with_options(
    &uri,
    VideoOptions {
        looping: Some(true),
        ..VideoOptions::default()
    },
)?.wait().await?.video;

looped_video.set_looping(true);
```

Call `set_looping(true)` at runtime whenever you want to ensure the current stream loops.

### Custom Video Element

```rust
use gpui_video_player::{VideoElement, video};

let video_element = video(my_video)
    .id("custom-video")
    .size(px(640.0), px(480.0))  // Set display size
    .buffer_capacity(2);         // The presentation queue is capped at 2
```

## API Reference

### Video

The main video player struct with methods for:

- **Lifecycle**: `prepare()`, `prepare_with_options()`, `VideoPreparation::wait()`, `stop()`
- **Playback Control**: `set_paused()`, `paused()` (prepared videos start paused)
- **Seeking**: `seek()`, `position()`, `duration()`
- **Audio**: `set_volume()`, `volume()`, `set_muted()`, `muted()`
- **Speed**: `set_speed()`, `speed()`
- **Display**: `display_size()`, `set_display_size()`
- **Frame Access**: `current_frame_data()`, `take_frame_ready()`

### Lifecycle and events

`Video::prepare*` starts GStreamer preparation on a dedicated thread and returns
a cancel-on-drop `VideoPreparation`; `cancel()` is also available explicitly.
Awaiting `wait()` never performs a pipeline state wait on the GPUI foreground
thread. `PreparedVideo::events` reports typed
position, frame, EOS, runtime problem, and stopped events.

Dropping the last `Video` requests shutdown and never joins the runtime worker.
For deterministic teardown, call `video.stop()?` and await the returned
`VideoStop` from a background task. `DecoderPolicy::SoftwareOnly` uses the
current playbin instance's `force-sw-decoders` flag; the crate never changes
GStreamer registry ranks or process environment variables.

### VideoElement

GPUI element for rendering video with:

- **Sizing**: `size()`, `width()`, `height()`
- **Buffering**: `buffer_capacity()`
- **Identification**: `id()`

### Position

Time or frame-based positioning:

```rust
use gpui_video_player::Position;
use std::time::Duration;

let time_pos = Position::Time(Duration::from_secs(10));
let frame_pos = Position::Frame(300);
```

## Examples

Run the included examples to see the library in action:

```bash
# Basic video player
cargo run --example video_player

# Video player with controls
cargo run --example with_controls

# Looping playback
cargo run --example looping
```

## Platform Notes

### macOS
- Uses `CVPixelBuffer` for hardware-accelerated rendering when possible
- Falls back to software rendering via GPUI sprite atlas

### Linux/Windows
- Uses optimized software rendering via GPUI sprite atlas
- Supports various GStreamer backends


## Contributing

Contributions are welcome! Please feel free to submit issues and pull requests.

## License

This project is licensed under the MIT License - see the [LICENSE](LICENSE) file for details.

## Credits

This project is inspired by and has referenced code from [iced_video_player](https://github.com/jazzfool/iced_video_player) by [@jazzfool](https://github.com/jazzfool).
