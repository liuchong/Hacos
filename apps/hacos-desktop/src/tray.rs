//! System tray menu and icon wrapper via `tray-icon` + `muda`.

use anyhow::Result;
use muda::{Menu, MenuItem, PredefinedMenuItem};
use tray_icon::{Icon, TrayIcon, TrayIconBuilder};

use crate::channels::DesktopChannel;

pub struct TrayHandles {
    pub tray: TrayIcon,
    pub show_id: muda::MenuId,
    pub quit_id: muda::MenuId,
}

pub fn default_channel_tray_icon(channel: DesktopChannel) -> Result<Icon> {
    let (r, g, b) = match channel {
        DesktopChannel::Nightly => (223u8, 113u8, 52u8),
        DesktopChannel::Stable | DesktopChannel::Beta => (2u8, 52u8, 192u8),
    };
    let size = 16usize;
    let mut rgba = Vec::with_capacity(size * size * 4);
    for y in 0..size {
        for x in 0..size {
            let border = x < 2 || x >= size - 2 || y < 2 || y >= size - 2;
            if border {
                rgba.extend_from_slice(&[r, g, b, 255]);
            } else {
                rgba.extend_from_slice(&[250, 250, 250, 255]);
            }
        }
    }
    Ok(Icon::from_rgba(rgba, size as u32, size as u32)?)
}

pub fn build_tray(channel: DesktopChannel) -> Result<TrayHandles> {
    let menu = Menu::new();
    let show = MenuItem::new(format!("Show {}", channel.window_title()), true, None);
    let badge = MenuItem::new(format!("Channel: {}", channel.id()), false, None);
    let quit = MenuItem::new("Close Desktop (Keep hacosd running)", true, None);
    let show_id = show.id().clone();
    let quit_id = quit.id().clone();
    menu.append_items(&[&show, &badge, &PredefinedMenuItem::separator(), &quit])?;

    let icon = default_channel_tray_icon(channel)?;
    let tray = TrayIconBuilder::new()
        .with_menu(Box::new(menu))
        .with_tooltip(channel.window_title())
        .with_icon(icon)
        .build()?;
    Ok(TrayHandles {
        tray,
        show_id,
        quit_id,
    })
}
