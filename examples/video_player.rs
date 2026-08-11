use gpui::{App, Context, Render, Window, WindowOptions, div, prelude::*};
use gpui_video_player::{Video, video};
use std::path::PathBuf;
use url::Url;

struct ElementPlayerExample {
    video: Video,
}

impl ElementPlayerExample {
    fn new(video: Video) -> Self {
        Self { video }
    }
}

impl Render for ElementPlayerExample {
    fn render(&mut self, _window: &mut Window, _cx: &mut Context<Self>) -> impl IntoElement {
        div()
            .size_full()
            .flex()
            .items_center()
            .justify_center()
            .child(
                video(self.video.clone())
                    .id("main-video")
                    .buffer_capacity(2),
            )
    }
}

fn main() {
    env_logger::init();
    let uri =
        Url::from_file_path(PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("./assets/test3.mp4"))
            .expect("invalid file path");
    let video = Video::prepare(&uri)
        .expect("failed to start video preparation")
        .wait_blocking()
        .expect("failed to prepare video")
        .video;
    video.set_paused(false).expect("failed to start video");

    gpui_platform::application().run(move |cx: &mut App| {
        cx.open_window(
            WindowOptions {
                focus: true,
                ..Default::default()
            },
            move |_, cx| cx.new(|_| ElementPlayerExample::new(video.clone())),
        )
        .unwrap();
        cx.activate(true);
    });
}
