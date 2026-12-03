//! Pure-Rust `tao` + `wry` window, WebView, notification overlay, and IPC event loop.

use std::sync::{Arc, Mutex};

use anyhow::Result;
use muda::{MenuEvent, MenuId};
use serde_json::json;
use tao::event::{Event, WindowEvent};
use tao::event_loop::{ControlFlow, EventLoopBuilder};
use tao::window::WindowBuilder;
use wry::WebViewBuilder;

use crate::channels::DesktopChannel;
use crate::ipc::{BRIDGE_INIT_SCRIPT, DesktopBridgeRouter};
use crate::menu::build_app_menu;
use crate::notify::{FloatingNotification, NotificationStack};
use crate::tray::build_tray;

pub struct DesktopWindowConfig {
    pub channel: DesktopChannel,
    pub ui_url: String,
    pub bridge: Arc<DesktopBridgeRouter>,
    pub runtime: tokio::runtime::Handle,
}

#[derive(Debug, Clone)]
enum DesktopUserEvent {
    IpcReply { id: u64, ok: bool, payload: serde_json::Value },
    RefreshNotifications,
    MenuAction(MenuId),
}

pub fn run_desktop_gui(cfg: DesktopWindowConfig) -> Result<()> {
    let event_loop = EventLoopBuilder::<DesktopUserEvent>::with_user_event().build();
    let proxy = event_loop.create_proxy();

    let main_win = WindowBuilder::new()
        .with_title(cfg.channel.window_title())
        .with_inner_size(tao::dpi::LogicalSize::new(1360.0, 860.0))
        .build(&event_loop)?;

    let menu_handles = build_app_menu(cfg.channel)?;
    #[cfg(target_os = "macos")]
    menu_handles.menu.init_for_nsapp();

    let tray_handles = build_tray(cfg.channel).ok();
    let tray_show_id = tray_handles.as_ref().map(|t| t.show_id.clone());
    let tray_quit_id = tray_handles.as_ref().map(|t| t.quit_id.clone());
    let menu_reload_id = menu_handles.reload_id.clone();
    let menu_devtools_id = menu_handles.devtools_id.clone();
    let menu_new_session_id = menu_handles.new_session_id.clone();

    let menu_proxy = proxy.clone();
    std::thread::spawn(move || {
        while let Ok(ev) = MenuEvent::receiver().recv() {
            if menu_proxy.send_event(DesktopUserEvent::MenuAction(ev.id)).is_err() {
                break;
            }
        }
    });

    let notify_stack = Arc::new(Mutex::new(NotificationStack::default()));

    let bridge = Arc::clone(&cfg.bridge);
    let rt = cfg.runtime.clone();
    let ipc_proxy = proxy.clone();
    let notify_ref = Arc::clone(&notify_stack);

    let main_webview = WebViewBuilder::new()
        .with_url(&cfg.ui_url)
        .with_devtools(true)
        .with_initialization_script(BRIDGE_INIT_SCRIPT)
        .with_ipc_handler(move |msg| {
            let body = msg.body().to_string();
            let b = Arc::clone(&bridge);
            let p = ipc_proxy.clone();
            let nr = Arc::clone(&notify_ref);
            rt.spawn(async move {
                let val: serde_json::Value =
                    serde_json::from_str(&body).unwrap_or_else(|_| json!({}));
                let kind = val["kind"].as_str().unwrap_or("");
                if kind == "notify" {
                    let id = val["id"].as_u64().unwrap_or(0);
                    if let Ok(mut guard) = nr.lock() {
                        guard.push(FloatingNotification {
                            id: uuid::Uuid::new_v4().to_string(),
                            tag: val["args"]["tag"].as_str().map(ToString::to_string),
                            source: val["args"]["source"]
                                .as_str()
                                .unwrap_or("system")
                                .to_string(),
                            title: val["args"]["title"]
                                .as_str()
                                .unwrap_or("Notification")
                                .to_string(),
                            body: val["args"]["body"].as_str().unwrap_or("").to_string(),
                            route: val["args"]["route"].as_str().map(ToString::to_string),
                            unread_delta: 1,
                        });
                    }
                    let _ = p.send_event(DesktopUserEvent::RefreshNotifications);
                    let _ = p.send_event(DesktopUserEvent::IpcReply {
                        id,
                        ok: true,
                        payload: json!({ "shown": true }),
                    });
                    return;
                }

                let res = b.handle_ipc_message(&body).await;
                let id = res["id"].as_u64().unwrap_or(0);
                let ok = res["ok"].as_bool().unwrap_or(false);
                let payload = if ok {
                    res["data"].clone()
                } else {
                    res["error"].clone()
                };
                let _ = p.send_event(DesktopUserEvent::IpcReply { id, ok, payload });
            });
        })
        .build(&main_win)?;

    // Lightweight floating notification overlay window, hidden until a notification arrives.
    let notify_win = WindowBuilder::new()
        .with_title("Hacos Notifications")
        .with_decorations(false)
        .with_transparent(true)
        .with_always_on_top(true)
        .with_visible(false)
        .with_inner_size(tao::dpi::LogicalSize::new(340.0, 220.0))
        .build(&event_loop)?;
    let initial_html = notify_stack
        .lock()
        .map(|s| s.render_overlay_html())
        .unwrap_or_default();
    let notify_webview = WebViewBuilder::new()
        .with_html(initial_html)
        .build(&notify_win)?;

    event_loop.run(move |event, _, control_flow| {
        let _keep_menu = &menu_handles;
        let _keep_tray = &tray_handles;
        *control_flow = ControlFlow::Wait;
        match event {
            Event::WindowEvent {
                event: WindowEvent::CloseRequested,
                window_id,
                ..
            } if window_id == main_win.id() => {
                // Deliberately detach: `hacosd` keeps running in background.
                *control_flow = ControlFlow::Exit;
            }
            Event::UserEvent(DesktopUserEvent::MenuAction(id)) => {
                if id == menu_reload_id {
                    let _ = main_webview.evaluate_script("window.location.reload();");
                } else if id == menu_devtools_id {
                    #[cfg(debug_assertions)]
                    if main_webview.is_devtools_open() {
                        main_webview.close_devtools();
                    } else {
                        main_webview.open_devtools();
                    }
                } else if id == menu_new_session_id {
                    let _ = main_webview.evaluate_script(
                        "const btn = document.querySelector('[data-action=\"sidebar-new-session\"], [data-action=\"home-new-session\"]'); if (btn) btn.click();",
                    );
                } else if tray_show_id.as_ref() == Some(&id) {
                    main_win.set_visible(true);
                    main_win.set_focus();
                } else if tray_quit_id.as_ref() == Some(&id) {
                    *control_flow = ControlFlow::Exit;
                }
            }
            Event::UserEvent(DesktopUserEvent::IpcReply { id, ok, payload }) => {
                if let Ok(json_str) = serde_json::to_string(&payload) {
                    let script = format!("window.__HACOS_BRIDGE_RESOLVE__({id}, {ok}, {json_str});");
                    let _ = main_webview.evaluate_script(&script);
                }
            }
            Event::UserEvent(DesktopUserEvent::RefreshNotifications) => {
                if let Ok(guard) = notify_stack.lock() {
                    let visible = !guard.visible().is_empty();
                    notify_win.set_visible(visible);
                    let _ = notify_webview.load_html(&guard.render_overlay_html());
                }
            }
            _ => {}
        }
    });
}
