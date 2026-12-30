use std::{
    cell::{Ref, RefCell},
    collections::HashMap,
    ffi::OsString,
    path::{Path, PathBuf},
    rc::Rc,
    time::Duration,
};

use adw::prelude::*;
use ferry::{Direction, State, Transfer, TransferId};
use gtk::{gio, glib, pango};

/// GTK creates this many rows, however few are visible. It gets them `ROWS_AT_ONCE`, with a `PAUSE` after
/// each time, because all of them would block the window for too long.
const ROWS: usize = 200;
const ROWS_AT_ONCE: usize = 10;
/// Lets the window react to its user and be drawn.
pub const PAUSE: Duration = Duration::from_millis(16);

/// The lists of received and sent files.
pub struct Transfers {
    pub received: Section,
    pub sent: Section,
    folder: Rc<RefCell<PathBuf>>,
    items: RefCell<HashMap<TransferId, glib::BoxedAnyObject>>,
}

struct Item {
    /// What the other PC calls a received file, which may get another name here.
    name: OsString,
    transfer: Transfer,
}

impl Transfers {
    /// `folder` is where received files go.
    pub fn new(folder: PathBuf) -> Self {
        let folder = Rc::new(RefCell::new(folder));
        Self {
            received: Section::new(folder.clone()),
            sent: Section::new(folder.clone()),
            folder,
            items: RefCell::default(),
        }
    }

    pub async fn apply(&self, changed: Vec<Transfer>) {
        let (mut received, mut sent) = (vec![], vec![]);
        for transfer in changed {
            let mut items = self.items.borrow_mut();
            if let Some(item) = items.get(&transfer.id) {
                item.borrow_mut::<Item>().transfer = transfer;
                continue;
            }
            let (id, direction) = (transfer.id, transfer.direction);
            let name = transfer.path.file_name().unwrap_or_default().to_owned();
            let item = glib::BoxedAnyObject::new(Item { name, transfer });
            items.insert(id, item.clone());
            match direction {
                Direction::Receiving => received.push(item),
                Direction::Sending => sent.push(item),
            }
        }
        for (section, new) in [(&self.received, received), (&self.sent, sent)] {
            if new.is_empty() {
                continue;
            }
            let last = section.items.iter().next_back();
            let first_new = section.items.n_items();
            let rows = ROWS.saturating_sub(first_new as usize).min(new.len());
            let (with_rows, others) = new.split_at(rows);
            for items in with_rows.chunks(ROWS_AT_ONCE) {
                section.items.extend_from_slice(items);
                glib::timeout_future(PAUSE).await;
            }
            section.items.extend_from_slice(others);
            // Shows what is copied next.
            if let Some(Ok(last)) = last
                && ended(&last)
            {
                let list = &section.list;
                list.scroll_to(first_new, gtk::ListScrollFlags::NONE, None);
            }
        }
        self.refresh();
    }

    pub fn receive_into(&self, folder: PathBuf) {
        self.folder.replace(folder);
        self.refresh();
    }

    pub fn folder(&self) -> PathBuf {
        self.folder.borrow().clone()
    }

    pub fn get(&self, id: TransferId) -> Option<Transfer> {
        let items = self.items.borrow();
        Some(items.get(&id)?.borrow::<Item>().transfer.clone())
    }

    pub fn running(&self) -> bool {
        let items = self.items.borrow();
        items.values().any(|item| !ended(item))
    }

    pub fn forget_ended(&self) {
        self.items.borrow_mut().retain(|_, item| !ended(item));
        for section in [&self.received, &self.sent] {
            section
                .items
                .retain(|item| !item.downcast_ref().is_some_and(ended));
        }
    }

    fn refresh(&self) {
        for section in [&self.received, &self.sent] {
            for (list_item, row) in &*section.rows.borrow() {
                if let Some(item) = list_item.item().and_downcast::<glib::BoxedAnyObject>() {
                    row.show(&item.borrow(), &self.folder.borrow());
                }
            }
        }
    }
}

fn ended(item: &glib::BoxedAnyObject) -> bool {
    item.borrow::<Item>().transfer.state.ended()
}

pub struct Section {
    pub list: gtk::ListView,
    pub items: gio::ListStore,
    /// About as many as `ROWS`, whatever the number of items.
    rows: Rc<RefCell<Vec<(gtk::ListItem, Row)>>>,
}

impl Section {
    fn new(folder: Rc<RefCell<PathBuf>>) -> Self {
        let rows = Rc::new(RefCell::new(Vec::<(gtk::ListItem, Row)>::new()));
        let factory = gtk::SignalListItemFactory::new();
        factory.connect_setup(glib::clone!(
            #[strong]
            rows,
            move |_, list_item| {
                let list_item = list_item
                    .downcast_ref::<gtk::ListItem>()
                    .expect("lists have these");
                let row = Row::new();
                list_item.set_child(Some(&row.widget));
                list_item.set_activatable(false);
                rows.borrow_mut().push((list_item.clone(), row));
            }
        ));
        factory.connect_bind(glib::clone!(
            #[strong]
            rows,
            move |_, list_item| {
                let rows = rows.borrow();
                let row = rows.iter().find(|(known, _)| known == list_item);
                let (list_item, row) = row.expect("it was set up");
                let item = list_item.item().and_downcast::<glib::BoxedAnyObject>();
                let item = item.expect("the list has only these");
                let item: Ref<Item> = item.borrow();
                row.offer(item.transfer.id);
                row.show(&item, &folder.borrow());
            }
        ));
        factory.connect_teardown(glib::clone!(
            #[strong]
            rows,
            move |_, list_item| rows.borrow_mut().retain(|(known, _)| known != list_item)
        ));
        let items = gio::ListStore::new::<glib::BoxedAnyObject>();
        let list = gtk::ListView::builder()
            .model(&gtk::NoSelection::new(Some(items.clone())))
            .factory(&factory)
            .show_separators(true)
            .build();
        list.add_css_class("rich-list");
        Self { list, items, rows }
    }
}

struct Row {
    widget: gtk::Box,
    name: gtk::Label,
    details: gtk::Label,
    problem: gtk::Label,
    progress: gtk::ProgressBar,
    cancel: gtk::Button,
    show_in_files: gtk::Button,
    show_missing: gtk::Button,
    sent: gtk::Image,
}

impl Row {
    fn new() -> Self {
        let line = || {
            gtk::Label::builder()
                .xalign(0.0)
                .ellipsize(pango::EllipsizeMode::Middle)
                .single_line_mode(true)
        };
        let name = line().build();
        let details = line().css_classes(["caption", "dimmed", "numeric"]).build();
        let problem = gtk::Label::builder()
            .xalign(0.0)
            .wrap(true)
            .wrap_mode(pango::WrapMode::WordChar)
            .lines(3)
            .ellipsize(pango::EllipsizeMode::End)
            .css_classes(["caption"])
            .build();
        let progress = gtk::ProgressBar::builder().margin_top(6).build();
        let texts = gtk::Box::builder()
            .orientation(gtk::Orientation::Vertical)
            .valign(gtk::Align::Center)
            .hexpand(true)
            .spacing(3)
            .build();
        texts.append(&name);
        texts.append(&details);
        texts.append(&problem);
        texts.append(&progress);
        let button = |icon: &str, tooltip: &str, action: &str| {
            gtk::Button::builder()
                .icon_name(icon)
                .tooltip_text(tooltip)
                .action_name(action)
                .valign(gtk::Align::Center)
                .css_classes(["flat", "circular"])
                .build()
        };
        let cancel = button("window-close-symbolic", "Cancel", "win.cancel");
        let show_missing = button(
            "dialog-warning-symbolic",
            "Show What Was Not Copied",
            "win.show-missing",
        );
        let show_in_files = gtk::Button::builder()
            .label("Show in Files")
            .action_name("win.show-in-files")
            .valign(gtk::Align::Center)
            .css_classes(["flat"])
            .build();
        let sent = gtk::Image::builder()
            .icon_name("object-select-symbolic")
            .tooltip_text("Sent")
            .css_classes(["success"])
            .margin_end(9)
            .build();
        let widget = gtk::Box::builder().spacing(6).build();
        widget.append(&texts);
        widget.append(&show_missing);
        widget.append(&cancel);
        widget.append(&show_in_files);
        widget.append(&sent);
        Self {
            widget,
            name,
            details,
            problem,
            progress,
            cancel,
            show_in_files,
            show_missing,
            sent,
        }
    }

    fn offer(&self, TransferId(id): TransferId) {
        for button in [&self.cancel, &self.show_in_files, &self.show_missing] {
            button.set_action_target_value(Some(&id.to_variant()));
        }
    }

    fn show(&self, Item { name, transfer }: &Item, folder: &Path) {
        let state = &transfer.state;
        self.name.set_text(&name.to_string_lossy());
        self.details
            .set_text(&details(transfer, Path::new(name), folder));
        let problem = problem(state);
        self.problem.set_visible(problem.is_some());
        self.problem.set_text(&problem.unwrap_or_default());
        // Also while waiting, so that a row does not grow out of sight when its turn comes.
        self.progress.set_visible(!state.ended());
        self.progress.set_fraction(match state {
            State::Running { done, total } => *done as f64 / (*total).max(1) as f64,
            _ => 0.0,
        });
        let (complete, all) = match state {
            State::Done { missing, .. } => (true, missing.is_empty()),
            _ => (false, true),
        };
        let received = transfer.direction == Direction::Receiving;
        self.cancel.set_visible(!state.ended());
        self.show_missing.set_visible(!all);
        self.show_in_files.set_visible(complete && received);
        self.sent.set_visible(complete && all && !received);
    }
}

/// Lists what is missing from a transfer that is otherwise complete.
pub fn missing_files(missing: &[OsString]) -> adw::Dialog {
    let names: Vec<_> = missing.iter().map(|path| path.to_string_lossy()).collect();
    let names: Vec<_> = names.iter().map(|name| &**name).collect();
    let factory = gtk::SignalListItemFactory::new();
    factory.connect_setup(|_, list_item| {
        let list_item = list_item
            .downcast_ref::<gtk::ListItem>()
            .expect("lists have these");
        let name = gtk::Label::builder()
            .xalign(0.0)
            .ellipsize(pango::EllipsizeMode::Middle)
            .single_line_mode(true)
            .margin_start(18)
            .margin_end(18)
            .build();
        list_item
            .property_expression("item")
            .chain_property::<gtk::StringObject>("string")
            .bind(&name, "label", gtk::Widget::NONE);
        list_item.set_child(Some(&name));
    });
    let list = gtk::ListView::builder()
        .model(&gtk::NoSelection::new(Some(gtk::StringList::new(&names))))
        .factory(&factory)
        .build();
    let explanation = gtk::Label::builder()
        .label(
            "These changed while they were copied, could not be read, or have names that the disk \
             of the receiving PC does not allow.",
        )
        .wrap(true)
        .xalign(0.0)
        .margin_start(18)
        .margin_end(18)
        .margin_bottom(12)
        .build();
    let view = adw::ToolbarView::new();
    view.add_top_bar(&adw::HeaderBar::new());
    view.add_top_bar(&explanation);
    view.set_content(Some(&gtk::ScrolledWindow::builder().child(&list).build()));
    adw::Dialog::builder()
        .title("Not Copied")
        .content_width(420)
        .content_height(420)
        .child(&view)
        .build()
}

/// What a row says below the name: the size, and the path unless the headings tell it. `name` is what
/// the other PC calls a received file.
fn details(transfer: &Transfer, name: &Path, folder: &Path) -> String {
    let size = match &transfer.state {
        State::Queued => "Waiting".into(),
        State::Running { done, total } => {
            let [done, total] = [*done, *total].map(glib::format_size);
            format!("{done} of {total}")
        }
        State::Refused(_) | State::Failed(_) => "Not copied".into(),
        State::Cancelled => "Cancelled".into(),
        State::Done { total, .. } => glib::format_size(*total).into(),
    };
    if transfer.direction == Direction::Receiving && transfer.path == folder.join(name) {
        size
    } else {
        format!("{size} · {}", short(&transfer.path))
    }
}

/// Why something was not copied.
fn problem(state: &State) -> Option<String> {
    let (missing, skipped) = match state {
        State::Refused(reason) | State::Failed(reason) => {
            // Rust adds this to every error of the system.
            let (reason, _) = reason.split_once(" (os error").unwrap_or((reason, ""));
            return Some(reason.into());
        }
        State::Done {
            missing, skipped, ..
        } => (missing.len(), *skipped),
        _ => return None,
    };
    let missing = match missing {
        0 => None,
        1 => Some("1 file was not copied".into()),
        _ => Some(format!("{missing} files were not copied")),
    };
    let skipped = match skipped {
        0 => None,
        1 => Some("1 link or special file was left out".into()),
        _ => Some(format!("{skipped} links or special files were left out")),
    };
    let parts: Vec<_> = missing.into_iter().chain(skipped).collect();
    (!parts.is_empty()).then(|| parts.join(", "))
}

/// The path, with `~` for the home folder.
pub fn short(path: &Path) -> String {
    match path.strip_prefix(glib::home_dir()) {
        Ok(inside) => Path::new("~").join(inside).display().to_string(),
        Err(_) => path.display().to_string(),
    }
}

#[cfg(test)]
mod tests {
    use std::path::PathBuf;

    use ferry::TransferId;

    use super::*;

    fn copied(direction: Direction, path: PathBuf) -> Transfer {
        let state = State::Done {
            total: 340_000,
            missing: vec![],
            skipped: 0,
        };
        Transfer {
            id: TransferId(1),
            path,
            direction,
            state,
        }
    }

    #[test]
    fn received_file_tells_its_path_only_if_the_headings_do_not() {
        let home = glib::home_dir();
        let details = |path, folder| {
            let transfer = copied(Direction::Receiving, home.join(path));
            details(&transfer, Path::new("a.pdf"), &home.join(folder))
        };
        let size = glib::format_size(340_000);

        assert_eq!(details("Downloads/a.pdf", "Downloads"), size);
        assert_eq!(
            details("Downloads/a.pdf", "Documents"),
            format!("{size} · ~/Downloads/a.pdf")
        );
        assert_eq!(
            details("Downloads/a (2).pdf", "Downloads"),
            format!("{size} · ~/Downloads/a (2).pdf")
        );
    }

    #[test]
    fn sent_file_tells_the_path_of_the_original() {
        let transfer = copied(Direction::Sending, "/srv/a.pdf".into());

        let details = details(&transfer, Path::new("a.pdf"), Path::new("/srv"));

        assert!(details.ends_with(" · /srv/a.pdf"), "{details}");
    }

    #[test]
    fn reason_of_a_failure_has_no_error_number() {
        let error = std::io::Error::from_raw_os_error(2).to_string();

        let problem = problem(&State::Failed(error)).unwrap();

        assert_eq!(problem, "No such file or directory");
    }

    #[test]
    fn files_that_were_not_copied_are_counted() {
        let problem = |missing: usize, skipped| {
            problem(&State::Done {
                total: 0,
                missing: vec!["a".into(); missing],
                skipped,
            })
        };

        assert_eq!(problem(0, 0), None);
        assert_eq!(problem(1, 0).unwrap(), "1 file was not copied");
        assert_eq!(
            problem(2, 1).unwrap(),
            "2 files were not copied, 1 link or special file was left out"
        );
        assert_eq!(
            problem(0, 3).unwrap(),
            "3 links or special files were left out"
        );
    }
}
