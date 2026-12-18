//! System tray integration using `tray-icon` and `muda` menu items.

use crate::constants::APP_NAME;
use tray_icon::menu::{Menu, MenuEvent, MenuId, MenuItem, PredefinedMenuItem};
use tray_icon::{Icon, MouseButton, TrayIcon, TrayIconBuilder, TrayIconEvent};

pub static EMBEDDED_ICON_PNG: &[u8] = include_bytes!("../../assets/icon.png");

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TrayAction {
    Show,
    Hide,
    PauseOrResume,
    Exit,
}

pub struct TrayController {
    _tray: TrayIcon,
    id_show: MenuId,
    id_toggle: MenuId,
    id_hide: MenuId,
    id_exit: MenuId,
}

pub fn load_embedded_tray_icon() -> Result<Icon, String> {
    let img = image::load_from_memory(EMBEDDED_ICON_PNG)
        .map_err(|e| format!("Failed decoding tray icon: {e}"))?
        .into_rgba8();
    let (w, h) = img.dimensions();
    Icon::from_rgba(img.into_raw(), w, h).map_err(|e| format!("Failed creating tray icon: {e}"))
}

pub fn load_embedded_window_icon() -> Option<tao::window::Icon> {
    let img = image::load_from_memory(EMBEDDED_ICON_PNG).ok()?.into_rgba8();
    let (w, h) = img.dimensions();
    tao::window::Icon::from_rgba(img.into_raw(), w, h).ok()
}

impl TrayController {
    pub fn start() -> Result<Self, String> {
        let icon = load_embedded_tray_icon()?;
        let menu = Menu::new();
        let show_item = MenuItem::new("Open HL DirectExtract", true, None);
        let toggle_item = MenuItem::new("Pause / Resume Extraction", true, None);
        let hide_item = MenuItem::new("Minimize to Tray", true, None);
        let exit_item = MenuItem::new("Exit", true, None);

        let id_show = show_item.id().clone();
        let id_toggle = toggle_item.id().clone();
        let id_hide = hide_item.id().clone();
        let id_exit = exit_item.id().clone();

        let _ = menu.append(&show_item);
        let _ = menu.append(&toggle_item);
        let _ = menu.append(&hide_item);
        let _ = menu.append(&PredefinedMenuItem::separator());
        let _ = menu.append(&exit_item);

        let tray = TrayIconBuilder::new()
            .with_menu(Box::new(menu))
            .with_tooltip(APP_NAME)
            .with_icon(icon)
            .build()
            .map_err(|e| format!("Failed building tray icon: {e}"))?;

        Ok(Self {
            _tray: tray,
            id_show,
            id_toggle,
            id_hide,
            id_exit,
        })
    }

    pub fn update_tooltip(&self, text: &str) {
        let clipped: String = text.chars().take(127).collect();
        let _ = self._tray.set_tooltip(Some(clipped));
    }

    pub fn poll_action(&self) -> Option<TrayAction> {
        if let Ok(ev) = MenuEvent::receiver().try_recv() {
            if ev.id == self.id_show {
                return Some(TrayAction::Show);
            }
            if ev.id == self.id_toggle {
                return Some(TrayAction::PauseOrResume);
            }
            if ev.id == self.id_hide {
                return Some(TrayAction::Hide);
            }
            if ev.id == self.id_exit {
                return Some(TrayAction::Exit);
            }
        }
        if let Ok(ev) = TrayIconEvent::receiver().try_recv() {
            match ev {
                TrayIconEvent::DoubleClick {
                    button: MouseButton::Left,
                    ..
                }
                | TrayIconEvent::Click {
                    button: MouseButton::Left,
                    ..
                } => return Some(TrayAction::Show),
                _ => {}
            }
        }
        None
    }
}
