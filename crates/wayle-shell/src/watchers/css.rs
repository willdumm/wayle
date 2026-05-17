//! CSS hot-reload watcher.

use futures::{
    StreamExt,
    stream::{self, BoxStream},
};
use relm4::ComponentSender;
use tokio_stream::wrappers::WatchStream;
use wayle_config::schemas::styling::ThemeProvider;
use wayle_styling::{STATIC_CSS, load_custom_css, theme_css};
use wayle_widgets::{watch, watchers::changes_stream};

use crate::shell::{Shell, ShellCmd, ShellInput, ShellServices};

/// Spawns the CSS hot-reload watcher.
///
/// Watches styling config properties, color extraction events, and the custom
/// CSS file on disk. Regenerates theme CSS when any of these change.
pub fn spawn(sender: &ComponentSender<Shell>, services: &ShellServices) {
    let config = services.config.config().clone();

    let css = build_css(&config);
    sender.input_sender().send(ShellInput::ReloadCss(css)).ok();

    let palette_stream = changes_stream(&config.styling.palette);
    let general_stream = changes_stream(&config.general);
    let bar_stream = changes_stream(&config.bar);
    let global_scale_stream = config.styling.scale.watch();
    let global_rounding_stream = config.styling.rounding.watch();
    let custom_css_stream = config.styling.custom_css.watch();

    let theme_provider_stream = config
        .styling
        .theme_provider
        .watch()
        .filter(|provider| std::future::ready(*provider == ThemeProvider::Wayle));

    let extraction_stream: BoxStream<'static, ()> = match &services.wallpaper {
        Some(ws) => ws.watch_extraction().boxed(),
        None => stream::pending().boxed(),
    };

    let css_file_stream: BoxStream<'static, ()> = match services.config.subscribe_css_reload() {
        Some(rx) => Box::pin(WatchStream::new(rx).skip(1)),
        None => stream::pending().boxed(),
    };

    let config_clone = config.clone();
    watch!(sender,
        [
            palette_stream,
            general_stream,
            bar_stream,
            global_scale_stream,
            global_rounding_stream,
            custom_css_stream,
            theme_provider_stream,
            extraction_stream,
            css_file_stream,
        ],
        move || Ok::<_, std::convert::Infallible>(build_css(&config_clone)) => ShellCmd::CssRecompiled
    );
}

fn build_css(config: &wayle_config::Config) -> String {
    let palette = config.styling.palette();
    let theme = theme_css(&palette, &config.general, &config.bar, &config.styling);
    let custom = load_custom_css(&config.styling.custom_css.get());

    format!("{STATIC_CSS}\n{theme}\n{custom}")
}
