mod ui;

use std::{
    cell::RefCell,
    rc::{Rc, Weak},
};

use adw::prelude::*;
use gtk::{gio, glib};

use ui::Window;

fn main() -> glib::ExitCode {
    let app = adw::Application::builder()
        .application_id("io.github.lechaosx.Ferry")
        .flags(gio::ApplicationFlags::HANDLES_OPEN)
        .build();
    app.set_accels_for_action("win.paste", &["<Ctrl>v"]);
    app.set_accels_for_action("window.close", &["<Ctrl>w", "<Ctrl>q"]);
    app.connect_startup(|_| ui::load_style());
    let current = Rc::new(RefCell::new(Weak::<Window>::new()));
    let opened = current.clone();
    app.connect_activate(move |app| {
        window(app, &opened);
    });
    app.connect_open(move |app, files, _| {
        if let Some(window) = window(app, &current) {
            window.add(files.iter().cloned());
        }
    });
    app.run()
}

/// The open window, or a new one. Nothing if Ferry cannot start.
fn window(app: &adw::Application, current: &RefCell<Weak<Window>>) -> Option<Rc<Window>> {
    if let Some(window) = current.borrow().upgrade().filter(|window| window.is_open()) {
        window.present();
        return Some(window);
    }
    // They only say why Ferry could not start before.
    for window in app.windows() {
        window.close();
    }
    match Window::open(app) {
        Ok(window) => {
            current.replace(Rc::downgrade(&window));
            Some(window)
        }
        Err(error) => {
            ui::cannot_start(app, &error);
            None
        }
    }
}
