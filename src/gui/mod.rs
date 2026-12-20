//! Native WebView2 GUI shell powered by `tao`, `wry`, and `tray-icon`.

pub mod bridge;
pub mod tray;

use crate::constants::{APP_NAME, APP_VERSION};
use crate::io_tuning::build_io_runtime;
use crate::setup_manager::load_settings;
use bridge::{AppBridge, DialogKind, UiCommand};
use serde::Deserialize;
use serde_json::Value;
use std::sync::Arc;
use tao::dpi::LogicalSize;
use tao::event::{Event, WindowEvent};
use tao::event_loop::{ControlFlow, EventLoopBuilder};
use tao::window::WindowBuilder;
use tray::{load_embedded_window_icon, TrayAction, TrayController};
use wry::WebViewBuilder;

pub static EMBEDDED_UI_HTML: &str = include_str!("../../ui/index.html");

const BRIDGE_INIT_SCRIPT: &str = r#"
(function() {
  if (window.__hlBridgeInitialized) return;
  window.__hlBridgeInitialized = true;
  const pending = new Map();
  let seq = 0;
  window.__hlRpcResolve = function(id, ok, payload) {
    const entry = pending.get(id);
    if (!entry) return;
    pending.delete(id);
    if (ok) {
      entry.resolve(payload);
    } else {
      const msg = typeof payload === 'string' ? payload : (payload && payload.message) || String(payload);
      entry.reject(new Error(msg));
    }
  };
  const apiProxy = new Proxy({}, {
    get(_target, prop) {
      return (...args) => new Promise((resolve, reject) => {
        const id = ++seq;
        pending.set(id, { resolve, reject });
        window.ipc.postMessage(JSON.stringify({ id, method: String(prop), args }));
      });
    }
  });
  window.pywebview = { api: apiProxy };
  const fireReady = () => window.dispatchEvent(new Event('pywebviewready'));
  if (document.readyState === 'loading') {
    window.addEventListener('DOMContentLoaded', fireReady, { once: true });
  } else {
    setTimeout(fireReady, 0);
  }
})();
"#;

#[derive(Deserialize)]
struct IpcCall {
    id: u64,
    method: String,
    #[serde(default)]
    args: Vec<Value>,
}

fn check_single_instance_mutex() -> bool {
    #[cfg(windows)]
    {
        use std::os::windows::ffi::OsStrExt;
        use windows_sys::Win32::Foundation::{GetLastError, ERROR_ALREADY_EXISTS};
        use windows_sys::Win32::System::Threading::CreateMutexW;
        use windows_sys::Win32::UI::WindowsAndMessaging::{MessageBoxW, MB_ICONINFORMATION, MB_OK};

        let name: Vec<u16> = "Local\\HLDirectExtractApp\0".encode_utf16().collect();
        // SAFETY: Valid NUL-terminated UTF-16 mutex name.
        unsafe {
            let _h = CreateMutexW(std::ptr::null(), 0, name.as_ptr());
            if GetLastError() == ERROR_ALREADY_EXISTS {
                let text: Vec<u16> = "HL DirectExtract Archive Tool is already running in the system tray.\0"
                    .encode_utf16()
                    .collect();
                let cap: Vec<u16> = std::ffi::OsStr::new(APP_NAME)
                    .encode_wide()
                    .chain(std::iter::once(0))
                    .collect();
                MessageBoxW(std::ptr::null_mut(), text.as_ptr(), cap.as_ptr(), MB_OK | MB_ICONINFORMATION);
                return false;
            }
        }
    }
    true
}

pub fn launch_gui(start_hidden: bool) -> Result<(), String> {
    if !check_single_instance_mutex() {
        return Ok(());
    }

    let rt = build_io_runtime().map_err(|e| format!("Failed creating Tokio I/O runtime: {e}"))?;
    let event_loop = EventLoopBuilder::<UiCommand>::with_user_event().build();
    let proxy = event_loop.create_proxy();

    let ui_sender: Arc<dyn Fn(UiCommand) + Send + Sync> = Arc::new(move |cmd| {
        let _ = proxy.send_event(cmd);
    });
    let bridge = AppBridge::new(Some(ui_sender));
    bridge.open_first_launch_links_if_needed(start_hidden);

    let settings = load_settings(None);
    let initially_hidden = start_hidden && settings.minimize_to_tray_on_close;

    let mut wb = WindowBuilder::new()
        .with_title(format!("{APP_NAME} v{APP_VERSION}"))
        .with_inner_size(LogicalSize::new(1200.0, 880.0))
        .with_min_inner_size(LogicalSize::new(820.0, 640.0))
        .with_visible(!initially_hidden);
    if let Some(icon) = load_embedded_window_icon() {
        wb = wb.with_window_icon(Some(icon));
    }
    let window = wb
        .build(&event_loop)
        .map_err(|e| format!("Failed creating desktop window: {e}"))?;

    let ipc_bridge = bridge.clone();
    let ipc_proxy = event_loop.create_proxy();
    let rt_handle = rt.handle().clone();

    let webview = WebViewBuilder::new()
        .with_html(EMBEDDED_UI_HTML)
        .with_initialization_script(BRIDGE_INIT_SCRIPT)
        .with_ipc_handler(move |req| {
            let body = req.body().to_string();
            let Ok(call) = serde_json::from_str::<IpcCall>(&body) else {
                return;
            };
            let b = ipc_bridge.clone();
            let p = ipc_proxy.clone();
            rt_handle.spawn(async move {
                match b.handle_rpc(&call.method, call.args).await {
                    Ok(val) => {
                        let _ = p.send_event(UiCommand::RpcReply {
                            id: call.id,
                            ok: true,
                            payload: val,
                        });
                    }
                    Err(err) => {
                        let _ = p.send_event(UiCommand::RpcReply {
                            id: call.id,
                            ok: false,
                            payload: Value::String(err),
                        });
                    }
                }
            });
        })
        .build(&window)
        .map_err(|e| format!("Failed initializing WebView2 control: {e}"))?;

    let tray = TrayController::start().ok();

    event_loop.run(move |event, _, control_flow| {
        *control_flow = ControlFlow::Wait;

        if let Some(ref tr) = tray {
            while let Some(action) = tr.poll_action() {
                match action {
                    TrayAction::Show => {
                        window.set_visible(true);
                        window.set_focus();
                    }
                    TrayAction::Hide => {
                        window.set_visible(false);
                    }
                    TrayAction::PauseOrResume => {
                        if bridge.is_running() {
                            bridge.toggle_pause();
                        } else {
                            window.set_visible(true);
                            window.set_focus();
                        }
                    }
                    TrayAction::Exit => {
                        bridge.quit_app();
                    }
                }
            }
        }

        match event {
            Event::WindowEvent {
                event: WindowEvent::CloseRequested,
                ..
            } => {
                if !bridge.is_closing() && bridge.minimize_to_tray_on_close() && tray.is_some() {
                    window.set_visible(false);
                } else {
                    bridge.quit_app();
                }
            }
            Event::UserEvent(cmd) => match cmd {
                UiCommand::RpcReply { id, ok, payload } => {
                    if let Ok(json_payload) = serde_json::to_string(&payload) {
                        let js = format!("window.__hlRpcResolve({id}, {ok}, {json_payload});");
                        let _ = webview.evaluate_script(&js);
                    }
                }
                UiCommand::OpenDialog {
                    kind,
                    reply,
                    notify,
                } => {
                    let chosen = match kind {
                        DialogKind::PickFolder => rfd::FileDialog::new()
                            .set_parent(&window)
                            .pick_folder()
                            .map(|p| p.to_string_lossy().into_owned()),
                        DialogKind::PickExe => rfd::FileDialog::new()
                            .set_parent(&window)
                            .add_filter("Executables", &["exe"])
                            .add_filter("All files", &["*"])
                            .pick_file()
                            .map(|p| p.to_string_lossy().into_owned()),
                        DialogKind::PickImage => rfd::FileDialog::new()
                            .set_parent(&window)
                            .add_filter("Images", &["png", "jpg", "jpeg", "webp", "bmp"])
                            .add_filter("All files", &["*"])
                            .pick_file()
                            .map(|p| p.to_string_lossy().into_owned()),
                        DialogKind::PickSaveSettings => rfd::FileDialog::new()
                            .set_parent(&window)
                            .set_file_name("HL-DirectExtract-settings.json")
                            .add_filter("Settings", &["json"])
                            .save_file()
                            .map(|p| p.to_string_lossy().into_owned()),
                        DialogKind::PickLoadSettings => rfd::FileDialog::new()
                            .set_parent(&window)
                            .add_filter("Settings", &["json"])
                            .pick_file()
                            .map(|p| p.to_string_lossy().into_owned()),
                        DialogKind::PickArchive => rfd::FileDialog::new()
                            .set_parent(&window)
                            .add_filter("Archives", &["rar", "zip"])
                            .add_filter("All files", &["*"])
                            .pick_file()
                            .map(|p| p.to_string_lossy().into_owned()),
                    };
                    *reply.lock().unwrap() = Some(chosen);
                    notify.notify_one();
                }
                UiCommand::HideWindow => {
                    window.set_visible(false);
                }
                UiCommand::ShowWindow => {
                    window.set_visible(true);
                    window.set_focus();
                }
                UiCommand::UpdateTrayTooltip(tip) => {
                    if let Some(ref tr) = tray {
                        tr.update_tooltip(&tip);
                    }
                }
                UiCommand::Beep { success } => {
                    #[cfg(windows)]
                    {
                        use windows_sys::Win32::UI::WindowsAndMessaging::{MB_ICONHAND, MB_OK};
                        #[link(name = "user32")]
                        extern "system" {
                            fn MessageBeep(uType: u32) -> i32;
                        }
                        unsafe {
                            let _ = MessageBeep(if success { MB_OK } else { MB_ICONHAND });
                        }
                    }
                    #[cfg(not(windows))]
                    let _ = success;
                }
                UiCommand::QuitApp => {
                    *control_flow = ControlFlow::Exit;
                }
            },
            _ => {}
        }
    });
}
