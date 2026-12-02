//! Native OS menu bar construction using `muda`.

use anyhow::Result;
use muda::{Menu, MenuItem, PredefinedMenuItem, Submenu};

use crate::channels::DesktopChannel;

pub struct DesktopMenuHandles {
    pub menu: Menu,
    pub reload_id: muda::MenuId,
    pub devtools_id: muda::MenuId,
    pub new_session_id: muda::MenuId,
}

pub fn build_app_menu(channel: DesktopChannel) -> Result<DesktopMenuHandles> {
    let menu = Menu::new();
    let title = channel.window_title();

    let app_sub = Submenu::new(&title, true);
    let reload = MenuItem::new("Reload UI", true, None);
    let devtools = MenuItem::new("Toggle Inspector", true, None);
    let reload_id = reload.id().clone();
    let devtools_id = devtools.id().clone();
    app_sub.append_items(&[
        &PredefinedMenuItem::about(Some(&format!("About {title}")), None),
        &PredefinedMenuItem::separator(),
        &PredefinedMenuItem::hide(None),
        &PredefinedMenuItem::quit(Some("Quit (Detach Daemon)")),
    ])?;

    let file_sub = Submenu::new("File", true);
    let new_session = MenuItem::new("New Workspace Session", true, None);
    let new_session_id = new_session.id().clone();
    file_sub.append_items(&[&new_session, &PredefinedMenuItem::close_window(None)])?;

    let edit_sub = Submenu::new("Edit", true);
    edit_sub.append_items(&[
        &PredefinedMenuItem::undo(None),
        &PredefinedMenuItem::redo(None),
        &PredefinedMenuItem::separator(),
        &PredefinedMenuItem::cut(None),
        &PredefinedMenuItem::copy(None),
        &PredefinedMenuItem::paste(None),
        &PredefinedMenuItem::select_all(None),
    ])?;

    let view_sub = Submenu::new("View", true);
    view_sub.append_items(&[&reload, &devtools])?;

    menu.append_items(&[&app_sub, &file_sub, &edit_sub, &view_sub])?;
    Ok(DesktopMenuHandles {
        menu,
        reload_id,
        devtools_id,
        new_session_id,
    })
}
