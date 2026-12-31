use std::{
    cell::{Cell, RefCell},
    io, mem,
    path::PathBuf,
    rc::Rc,
};

use adw::prelude::*;
use ferry::{Command, Event, PORT, Peer, Reason, State, TransferId};
use gtk::{gdk, gio, glib};
use rustix::process::Signal;
use tokio::sync::mpsc;

use super::{
    pairing,
    transfers::{PAUSE, Section, Transfers, missing_files, short},
};

/// How many events are handled before a `PAUSE`.
const BATCH: usize = 1000;

pub struct Window {
    window: adw::ApplicationWindow,
    title: adw::WindowTitle,
    disconnect: gtk::Button,
    banner: adw::Banner,
    toasts: adw::ToastOverlay,
    /// The one that is shown, with its text.
    toast: RefCell<Option<(adw::Toast, gtk::Label)>>,
    /// What is received, or the other PCs before that.
    top: gtk::Stack,
    failure: adw::StatusPage,
    discovery_failed: Cell<bool>,
    peers: gio::ListStore,
    /// Shows `peers`.
    nearby: gtk::ListBox,
    folder: adw::ButtonContent,
    sending: gtk::Box,
    sending_heading: gtk::Label,
    transfers: Transfers,
    phase: RefCell<Phase>,
    pairing: RefCell<Option<Pairing>>,
    /// The only one that may be open.
    dialog: RefCell<Option<adw::AlertDialog>>,
    /// Nothing once the window is closed.
    commands: RefCell<Option<mpsc::UnboundedSender<Command>>>,
}

enum Phase {
    Nearby,
    /// Holds the name of the other PC.
    Connected(String),
    /// The user has disconnected, but the transfers have not ended yet.
    Leaving,
    /// Stays until the user has seen what was received.
    Ended,
}

struct Pairing {
    name: String,
    code_shown: bool,
    /// Nothing if the other PC has started.
    row: Option<adw::ActionRow>,
}

impl Window {
    /// Lives until the window is closed and the other PC has been told. Fails if another program uses
    /// Ferry's port.
    pub fn open(app: &adw::Application) -> io::Result<Rc<Self>> {
        let folder =
            glib::user_special_dir(glib::UserDirectory::Downloads).unwrap_or_else(glib::home_dir);
        let (sender, events) = mpsc::unbounded_channel();
        let commands = ferry::start(folder.clone(), sender)?;
        let window = Rc::new(Self::build(app, folder, commands));
        window.connect();
        window.update();
        window.window.present();
        glib::spawn_future_local(window.clone().run(app.hold(), events));
        Ok(window)
    }

    pub fn present(&self) {
        self.window.present();
    }

    pub fn is_open(&self) -> bool {
        self.commands.borrow().is_some()
    }

    pub fn add(self: &Rc<Self>, files: impl IntoIterator<Item = gio::File>) {
        let paths = files.into_iter().map(|file| file.path());
        let (here, elsewhere): (Vec<_>, Vec<_>) = paths.partition(Option::is_some);
        if !elsewhere.is_empty() {
            self.toast("Only files on this PC can be sent");
        }
        self.command(Command::Add(here.into_iter().flatten().collect()));
    }

    fn build(
        app: &adw::Application,
        folder: PathBuf,
        commands: mpsc::UnboundedSender<Command>,
    ) -> Self {
        let title = adw::WindowTitle::new("Ferry", "");
        let disconnect = gtk::Button::builder().label("Disconnect").build();
        let header = adw::HeaderBar::builder().title_widget(&title).build();
        header.pack_start(&disconnect);
        let banner = adw::Banner::builder().use_markup(false).build();

        let transfers = Transfers::new(folder.clone());
        let choose = adw::ButtonContent::builder()
            .icon_name("folder-symbolic")
            .label(short(&folder))
            .can_shrink(true)
            .build();
        let received = section(
            &heading("Received"),
            &gtk::Button::builder()
                .child(&choose)
                .tooltip_text("Choose Where Received Files Go")
                .action_name("win.choose-folder")
                .css_classes(["flat"])
                .build(),
            &transfers.received,
            "Files from the other PC will appear here and in the folder above",
        );
        let menu = gio::Menu::new();
        menu.append(Some("Send Folders…"), Some("win.send-folders"));
        let send = adw::SplitButton::builder()
            .label("Send Files")
            .action_name("win.send-files")
            .menu_model(&menu)
            .dropdown_tooltip("More Options")
            .build();
        let sending_heading = heading("Sent");
        let sending = section(
            &sending_heading,
            &send,
            &transfers.sent,
            "Drop files anywhere in this window to send them",
        );

        let peers = gio::ListStore::new::<glib::BoxedAnyObject>();
        let searching = adw::StatusPage::builder()
            .paintable(&adw::SpinnerPaintable::new(None::<&gtk::Widget>))
            .title("Looking for Other PCs")
            .description(
                "Open Ferry on another PC in the same network. If it does not appear, a firewall may \
                 block UDP port 5353.",
            )
            .build();
        let nearby = list_of(&peers);
        let group = adw::PreferencesGroup::builder()
            .title("Nearby PCs")
            .margin_top(12)
            .margin_bottom(6)
            .margin_start(18)
            .margin_end(18)
            .build();
        group.add(&nearby);
        let page = gtk::ScrolledWindow::builder()
            .hscrollbar_policy(gtk::PolicyType::Never)
            .child(
                &adw::Clamp::builder()
                    .child(&group)
                    .tightening_threshold(600)
                    .build(),
            )
            .build();
        let failure = adw::StatusPage::builder()
            .icon_name("network-offline-symbolic")
            .title("Cannot Look for Other PCs")
            .build();
        let top = gtk::Stack::builder()
            .transition_type(gtk::StackTransitionType::Crossfade)
            .vhomogeneous(false)
            .vexpand(true)
            .build();
        top.add_named(&searching, Some("searching"));
        top.add_named(&failure, Some("failure"));
        top.add_named(&page, Some("nearby"));
        top.add_named(&received, Some("received"));

        let sections = gtk::Box::builder()
            .orientation(gtk::Orientation::Vertical)
            .homogeneous(true)
            .margin_bottom(12)
            .build();
        sections.append(&top);
        sections.append(&sending);
        let toasts = adw::ToastOverlay::new();
        toasts.set_child(Some(&sections));
        let view = adw::ToolbarView::new();
        view.add_top_bar(&header);
        view.add_top_bar(&banner);
        view.set_content(Some(&toasts));
        let window = adw::ApplicationWindow::builder()
            .application(app)
            .title("Ferry")
            .default_width(520)
            .default_height(640)
            .width_request(360)
            .height_request(400)
            .content(&view)
            .build();
        let wide = adw::Breakpoint::new(adw::BreakpointCondition::new_length(
            adw::BreakpointConditionLengthType::MinWidth,
            800.0,
            adw::LengthUnit::Sp,
        ));
        wide.add_setter(
            &sections,
            "orientation",
            Some(&gtk::Orientation::Horizontal.to_value()),
        );
        window.add_breakpoint(wide);
        Self {
            window,
            title,
            disconnect,
            banner,
            toasts,
            toast: RefCell::default(),
            top,
            failure,
            discovery_failed: Cell::new(false),
            peers,
            nearby,
            folder: choose,
            sending,
            sending_heading,
            transfers,
            phase: RefCell::new(Phase::Nearby),
            pairing: RefCell::default(),
            dialog: RefCell::default(),
            commands: RefCell::new(Some(commands)),
        }
    }
}

/// Reactions to the user.
impl Window {
    fn connect(self: &Rc<Self>) {
        self.nearby.connect_row_activated(glib::clone!(
            #[weak(rename_to = window)]
            self,
            move |_, row| window.pair_with(row)
        ));
        self.disconnect.connect_clicked(glib::clone!(
            #[weak(rename_to = window)]
            self,
            move |_| window.leave()
        ));
        self.banner.connect_button_clicked(glib::clone!(
            #[weak(rename_to = window)]
            self,
            move |_| window.enter(Phase::Nearby)
        ));
        self.window.connect_close_request(glib::clone!(
            #[weak(rename_to = window)]
            self,
            #[upgrade_or]
            glib::Propagation::Proceed,
            move |_| window.close()
        ));
        // Ctrl+C after `nix run`, or the end of the user's session. A second signal ends Ferry at once.
        for signal in [Signal::INT, Signal::TERM] {
            glib_unix::unix_signal_add_local(
                signal.as_raw(),
                glib::clone!(
                    #[weak(rename_to = window)]
                    self,
                    #[upgrade_or]
                    glib::ControlFlow::Break,
                    move || {
                        window.quit();
                        glib::ControlFlow::Break
                    }
                ),
            );
        }
        self.transfers
            .sent
            .items
            .connect_items_changed(glib::clone!(
                #[weak(rename_to = window)]
                self,
                move |_, _, _, _| window.update()
            ));
        let files = gdk::FileList::static_type();
        let drop = gtk::DropTarget::new(files, gdk::DragAction::COPY);
        drop.connect_drop(glib::clone!(
            #[weak(rename_to = window)]
            self,
            #[upgrade_or]
            false,
            move |_, files, _, _| {
                let files = files.get::<gdk::FileList>();
                files.is_ok_and(|files| {
                    window.add(files.files());
                    true
                })
            }
        ));
        self.window.add_controller(drop);

        self.action("send-files", |window| {
            let dialog = gtk::FileDialog::builder()
                .title("Send Files")
                .accept_label("Send")
                .build();
            let parent = window.window.clone();
            dialog.open_multiple(Some(&parent), gio::Cancellable::NONE, move |files| {
                window.add_chosen(files);
            });
        });
        self.action("send-folders", |window| {
            let dialog = gtk::FileDialog::builder()
                .title("Send Folders")
                .accept_label("Send")
                .build();
            let parent = window.window.clone();
            dialog.select_multiple_folders(Some(&parent), gio::Cancellable::NONE, move |files| {
                window.add_chosen(files);
            });
        });
        self.action("paste", |window| {
            let clipboard = window.window.clipboard();
            let files =
                clipboard.read_value_future(gdk::FileList::static_type(), glib::Priority::DEFAULT);
            glib::spawn_future_local(async move {
                match files.await.map(|files| files.get::<gdk::FileList>()) {
                    Ok(Ok(files)) => window.add(files.files()),
                    _ => window.toast("There are no copied files to paste"),
                }
            });
        });
        self.action("choose-folder", |window| {
            let dialog = gtk::FileDialog::builder()
                .title("Receive Into")
                .initial_folder(&gio::File::for_path(window.transfers.folder()))
                .build();
            let parent = window.window.clone();
            dialog.select_folder(Some(&parent), gio::Cancellable::NONE, move |folder| {
                if let Some(folder) = folder.ok().and_then(|folder| folder.path()) {
                    window.folder.set_label(&short(&folder));
                    window.transfers.receive_into(folder.clone());
                    window.command(Command::ReceiveInto(folder));
                }
            });
        });
        self.row_action("cancel", |window, id| window.command(Command::Cancel(id)));
        self.row_action("show-in-files", |window, id| {
            let Some(transfer) = window.transfers.get(id) else {
                return;
            };
            let launcher = gtk::FileLauncher::new(Some(&gio::File::for_path(transfer.path)));
            let parent = window.window.clone();
            launcher.open_containing_folder(Some(&parent), gio::Cancellable::NONE, move |shown| {
                if shown.is_err() {
                    window.toast("The file could not be shown");
                }
            });
        });
        self.row_action("show-missing", |window, id| {
            if let Some(State::Done { missing, .. }) =
                window.transfers.get(id).map(|transfer| transfer.state)
            {
                missing_files(&missing).present(Some(&window.window));
            }
        });
    }

    fn action(self: &Rc<Self>, name: &str, act: impl Fn(Rc<Self>) + 'static) {
        let action = gio::ActionEntry::builder(name);
        let action = action.activate(glib::clone!(
            #[weak(rename_to = window)]
            self,
            move |_: &adw::ApplicationWindow, _, _| act(window)
        ));
        self.window.add_action_entries([action.build()]);
    }

    /// The action of a button in the row of a transfer.
    fn row_action(self: &Rc<Self>, name: &str, act: impl Fn(Rc<Self>, TransferId) + 'static) {
        let action = gio::ActionEntry::builder(name).parameter_type(Some(glib::VariantTy::UINT64));
        let action = action.activate(glib::clone!(
            #[weak(rename_to = window)]
            self,
            move |_: &adw::ApplicationWindow, _, id| {
                if let Some(id) = id.and_then(|id| id.get()) {
                    act(window, TransferId(id));
                }
            }
        ));
        self.window.add_action_entries([action.build()]);
    }

    fn add_chosen(self: &Rc<Self>, files: Result<gio::ListModel, glib::Error>) {
        // Fails when the user cancels.
        if let Ok(files) = files {
            self.add(files.iter::<gio::File>().flatten());
        }
    }

    fn pair_with(&self, row: &gtk::ListBoxRow) {
        let peer = self.peers.item(row.index() as u32);
        let Some(peer) = peer.and_downcast::<glib::BoxedAnyObject>() else {
            return;
        };
        let peer = peer.borrow::<Peer>();
        let row = row.clone().downcast::<adw::ActionRow>().ok();
        if let Some(row) = &row {
            row.set_subtitle("Connecting…");
        }
        self.nearby.set_sensitive(false);
        self.pairing.replace(Some(Pairing {
            name: peer.name.clone(),
            code_shown: false,
            row,
        }));
        self.command(Command::Connect(peer.id));
    }

    fn leave(self: &Rc<Self>) {
        self.ask_to_stop("Disconnect", |window| {
            window.command(Command::Disconnect);
            window.phase.replace(Phase::Leaving);
        });
    }

    fn close(self: &Rc<Self>) -> glib::Propagation {
        self.ask_to_stop("Close", Self::quit);
        glib::Propagation::Stop
    }

    fn quit(&self) {
        self.commands.take();
        self.window.destroy();
    }

    /// Asks first if this would stop a transfer.
    fn ask_to_stop(self: &Rc<Self>, label: &str, stop: impl Fn(&Self) + 'static) {
        let connected = matches!(*self.phase.borrow(), Phase::Connected(_));
        if !connected || !self.transfers.running() {
            return stop(self);
        }
        let question = adw::AlertDialog::new(
            Some("Stop Copying?"),
            Some("Files that have not arrived yet will not be copied."),
        );
        question.add_responses(&[("cancel", "Keep Copying"), ("stop", label)]);
        question.set_response_appearance("stop", adw::ResponseAppearance::Destructive);
        question.set_close_response("cancel");
        question.connect_response(
            Some("stop"),
            glib::clone!(
                #[weak(rename_to = window)]
                self,
                move |_, _| stop(&window)
            ),
        );
        self.show_dialog(question);
    }

    fn command(&self, command: Command) {
        if let Some(commands) = &*self.commands.borrow() {
            // Ferry runs as long as `commands` exists.
            let _ = commands.send(command);
        }
    }
}

/// Reactions to Ferry's events.
impl Window {
    async fn run(
        self: Rc<Self>,
        _running: gio::ApplicationHoldGuard,
        mut events: mpsc::UnboundedReceiver<Event>,
    ) {
        let mut batch = vec![];
        while events.recv_many(&mut batch, BATCH).await > 0 {
            let mut transfers = vec![];
            for event in batch.drain(..) {
                match event {
                    Event::Transfer(transfer) => transfers.push(transfer),
                    event => {
                        self.transfers.apply(mem::take(&mut transfers)).await;
                        self.event(event);
                    }
                }
            }
            self.transfers.apply(transfers).await;
            if let Phase::Nearby = *self.phase.borrow() {
                // The list only shows what is waiting.
                self.transfers.forget_ended();
            }
            glib::timeout_future(PAUSE).await;
        }
    }

    fn event(self: &Rc<Self>, event: Event) {
        match event {
            Event::Peers(peers) => {
                self.discovery_failed.set(false);
                self.show_peers(peers);
            }
            Event::DiscoveryFailed(reason) => {
                let reason = glib::markup_escape_text(&reason);
                let description =
                    format!("Something keeps Ferry from using the network.\n\n{reason}");
                self.failure.set_description(Some(&description));
                self.discovery_failed.set(true);
                self.show_peers(vec![]);
            }
            Event::Code(peer, code) => {
                let answer = glib::clone!(
                    #[weak(rename_to = window)]
                    self,
                    move |confirmed| window.answer(confirmed)
                );
                let dialog = pairing::dialog(&peer.name, code, answer);
                let row = self.pairing.take().and_then(|pairing| pairing.row);
                self.pairing.replace(Some(Pairing {
                    name: peer.name,
                    code_shown: true,
                    row,
                }));
                self.show_dialog(dialog);
            }
            Event::Connected(peer) => {
                if self.end_pairing().is_some() {
                    self.enter(Phase::Connected(peer.name));
                }
                self.banner.set_revealed(false);
            }
            Event::Reconnecting => {
                self.banner
                    .set_title("The connection is lost. Reconnecting…");
                self.banner.set_button_label(None);
                self.banner.set_revealed(true);
            }
            Event::Incompatible => {
                self.toast("Another PC could not connect. Update Ferry on both PCs.");
            }
            Event::Closed(reason) => self.closed(reason),
            Event::Transfer(_) => unreachable!("`run` handles these"),
        }
    }

    fn closed(self: &Rc<Self>, reason: Reason) {
        if let Some(Pairing {
            name, code_shown, ..
        }) = self.end_pairing()
        {
            return match reason {
                Reason::Declined if code_shown => {
                    self.toast(&format!("{name} did not confirm the code"))
                }
                // Perhaps to this PC, if Ferry could not say goodbye here.
                Reason::Declined => self.toast(&format!(
                    "{name} is already connected. Disconnect there first."
                )),
                Reason::Unreachable => self.explain(
                    &format!("{name} Cannot Be Reached"),
                    &format!(
                        "Check that Ferry is still open there and that both PCs are in the same \
                         network. If a firewall blocks Ferry, let TCP port {PORT} through on one of them."
                    ),
                ),
                Reason::Incompatible => self.explain(
                    "Update Ferry on Both PCs",
                    "The two PCs have versions of Ferry that cannot connect to each other.",
                ),
                Reason::Ended => {}
            };
        }
        let phase = self.phase.replace(Phase::Ended);
        match phase {
            Phase::Connected(name) => {
                self.close_dialog();
                self.banner.set_title(&format!("{name} has disconnected"));
                self.banner.set_button_label(Some("Show Nearby PCs"));
                self.banner.set_revealed(true);
                self.update();
            }
            Phase::Leaving => self.enter(Phase::Nearby),
            phase => drop(self.phase.replace(phase)),
        }
    }

    /// Returns what has ended, if anything.
    fn end_pairing(&self) -> Option<Pairing> {
        let pairing = self.pairing.take()?;
        self.nearby.set_sensitive(true);
        if let Some(row) = &pairing.row {
            row.set_subtitle("");
        }
        self.close_dialog();
        Some(pairing)
    }

    /// The answer to the code. Also called when the dialog is closed because the pairing has ended.
    fn answer(&self, confirmed: bool) {
        if self.pairing.borrow().is_none() {
            return;
        }
        self.command(if confirmed {
            Command::ConfirmCode(true)
        } else {
            Command::Disconnect
        });
    }

    fn show_peers(&self, found: Vec<Peer>) {
        let same = |known: &glib::Object, peer: &Peer| {
            let known = known.downcast_ref::<glib::BoxedAnyObject>();
            known.is_some_and(|known| {
                let known = known.borrow::<Peer>();
                known.id == peer.id && known.name == peer.name
            })
        };
        // The rows of the others stay, so that the user can select one at any moment.
        self.peers
            .retain(|known| found.iter().any(|peer| same(known, peer)));
        for peer in found {
            if !self
                .peers
                .iter::<glib::Object>()
                .flatten()
                .any(|known| same(&known, &peer))
            {
                self.peers.append(&glib::BoxedAnyObject::new(peer));
            }
        }
        self.update();
    }

    fn enter(&self, phase: Phase) {
        self.phase.replace(phase);
        self.transfers.forget_ended();
        self.banner.set_revealed(false);
        self.update();
    }

    fn update(&self) {
        let phase = self.phase.borrow();
        let nearby = matches!(*phase, Phase::Nearby);
        if let Phase::Connected(name) = &*phase {
            self.title.set_title(name);
        } else if nearby {
            self.title.set_title("Ferry");
        }
        self.disconnect
            .set_visible(matches!(*phase, Phase::Connected(_)));
        let top = if !nearby {
            "received"
        } else if self.discovery_failed.get() {
            "failure"
        } else if self.peers.n_items() == 0 {
            "searching"
        } else {
            "nearby"
        };
        if self.top.visible_child_name().as_deref() != Some(top) {
            self.top.set_visible_child_name(top);
            if top == "nearby" {
                // There is often only one PC, which Enter then selects.
                self.nearby.child_focus(gtk::DirectionType::TabForward);
            }
        }
        self.sending_heading
            .set_label(if nearby { "Waiting to Be Sent" } else { "Sent" });
        self.sending
            .set_visible(!nearby || self.transfers.sent.items.n_items() > 0);
    }

    fn show_dialog(&self, dialog: adw::AlertDialog) {
        self.close_dialog();
        dialog.present(Some(&self.window));
        self.dialog.replace(Some(dialog));
    }

    fn close_dialog(&self) {
        if let Some(dialog) = self.dialog.take() {
            dialog.force_close();
        }
    }

    fn explain(&self, heading: &str, text: &str) {
        let dialog = adw::AlertDialog::new(Some(heading), Some(text));
        dialog.add_response("close", "Close");
        self.show_dialog(dialog);
    }

    fn toast(self: &Rc<Self>, text: &str) {
        if let Some((toast, title)) = &*self.toast.borrow() {
            title.set_label(text);
            // Shows it for longer. Other PCs can cause more toasts than a window could show one by one.
            return self.toasts.add_toast(toast.clone());
        }
        // The title of a toast does not wrap in a narrow window. A label only gets the height that it needs
        // at its natural width, so that has to fit into the window.
        let title = gtk::Label::builder()
            .label(text)
            .wrap(true)
            .wrap_mode(gtk::pango::WrapMode::WordChar)
            .max_width_chars(25)
            .css_classes(["heading"])
            .build();
        let toast = adw::Toast::builder().custom_title(&title).build();
        toast.connect_dismissed(glib::clone!(
            #[weak(rename_to = window)]
            self,
            move |_| drop(window.toast.take())
        ));
        self.toast.replace(Some((toast.clone(), title)));
        self.toasts.add_toast(toast);
    }
}

fn heading(text: &str) -> gtk::Label {
    gtk::Label::builder()
        .label(text)
        .xalign(0.0)
        .hexpand(true)
        .css_classes(["heading"])
        .build()
}

fn section(
    heading: &gtk::Label,
    control: &impl IsA<gtk::Widget>,
    section: &Section,
    placeholder: &str,
) -> gtk::Box {
    let header = gtk::Box::builder().spacing(12).build();
    header.append(heading);
    header.append(control);
    let empty = gtk::Label::builder()
        .label(placeholder)
        .wrap(true)
        .justify(gtk::Justification::Center)
        .margin_start(12)
        .margin_end(12)
        .css_classes(["dimmed"])
        .build();
    let list = gtk::ScrolledWindow::builder()
        .hscrollbar_policy(gtk::PolicyType::Never)
        .child(&section.list)
        .build();
    let content = gtk::Stack::builder()
        .vexpand(true)
        .overflow(gtk::Overflow::Hidden)
        .css_classes(["card"])
        .build();
    content.add_child(&empty);
    content.add_child(&list);
    section.items.connect_items_changed(glib::clone!(
        #[weak]
        content,
        move |items, _, _, _| match items.n_items() {
            0 => content.set_visible_child(&empty),
            _ => content.set_visible_child(&list),
        }
    ));
    let section = gtk::Box::builder()
        .orientation(gtk::Orientation::Vertical)
        .spacing(6)
        .margin_top(12)
        .margin_bottom(6)
        .margin_start(18)
        .margin_end(18)
        .build();
    section.append(&header);
    section.append(&content);
    section
}

fn list_of(peers: &gio::ListStore) -> gtk::ListBox {
    let list = gtk::ListBox::builder()
        .selection_mode(gtk::SelectionMode::None)
        .css_classes(["boxed-list"])
        .build();
    list.bind_model(Some(peers), |peer| {
        let peer = peer.downcast_ref::<glib::BoxedAnyObject>();
        let peer = peer.expect("the list has only these");
        let row = adw::ActionRow::builder()
            .use_markup(false)
            .title(&peer.borrow::<Peer>().name)
            .activatable(true)
            .build();
        row.add_prefix(&gtk::Image::from_icon_name("computer-symbolic"));
        row.add_suffix(&gtk::Image::from_icon_name("go-next-symbolic"));
        row.upcast()
    });
    list
}

pub fn cannot_start(app: &adw::Application, error: &io::Error) {
    let (title, description) = match error.kind() {
        io::ErrorKind::AddrInUse => (
            "Ferry Is Already Running",
            format!(
                "Another user of this PC has it open, or another program uses its port, {PORT}."
            ),
        ),
        _ => ("Ferry Cannot Start", error.to_string()),
    };
    let page = adw::StatusPage::builder()
        .icon_name("dialog-error-symbolic")
        .title(title)
        .description(glib::markup_escape_text(&description))
        .build();
    let view = adw::ToolbarView::builder().content(&page).build();
    view.add_top_bar(&adw::HeaderBar::new());
    adw::ApplicationWindow::builder()
        .application(app)
        .title("Ferry")
        .default_width(520)
        .default_height(640)
        .content(&view)
        .build()
        .present();
}
