use adw::prelude::*;
use gtk::glib;

/// Asks whether the other PC shows the same code. `answer` gets `true` when the user confirms it, and
/// `false` when the user cancels, even after that.
pub fn dialog(name: &str, code: u32, answer: impl Fn(bool) + Clone + 'static) -> adw::AlertDialog {
    let digits = gtk::Label::builder()
        .label(digits(code))
        .css_classes(["title-1", "numeric"])
        .build();
    let confirm = gtk::Button::builder()
        .label("Codes Match")
        .halign(gtk::Align::Center)
        .css_classes(["pill", "suggested-action"])
        .build();
    let content = gtk::Box::builder()
        .orientation(gtk::Orientation::Vertical)
        .spacing(24)
        .build();
    content.append(&digits);
    content.append(&confirm);
    let dialog = adw::AlertDialog::builder()
        .heading(format!("Connect to {name}?"))
        .body("Check that both PCs show the same code.")
        .extra_child(&content)
        .build();
    dialog.add_response("cancel", "Cancel");
    dialog.set_close_response("cancel");
    let confirmed = answer.clone();
    confirm.connect_clicked(glib::clone!(
        #[weak]
        dialog,
        move |confirm| {
            confirm.set_sensitive(false);
            confirm.set_label("Waiting for the Other PC…");
            // To "Cancel". Without a focus, the dialog would not react to Escape.
            dialog.child_focus(gtk::DirectionType::TabForward);
            confirmed(true);
        }
    ));
    dialog.connect_response(None, move |_, _| answer(false));
    dialog
}

/// In two groups, which are easier to compare.
fn digits(code: u32) -> String {
    format!("{:03} {:03}", code / 1000, code % 1000)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn code_keeps_its_zeros() {
        assert_eq!(digits(1_002), "001 002");
    }
}
