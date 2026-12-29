//! The icons of the window: those the components use, and the few of the same set (Lucide) that only we do.

use crate::kind::Kind;
use gpui_kit::assets::{icon_assets, Assets, IconName};
use gpui_kit::{AssetSource, SharedString};
use std::borrow::Cow;

// an icon that is not listed here nor in the component set is drawn as nothing
icon_assets!(Ours, [LayoutGrid, Film, Music, BookOpen, Image, AppWindow, Archive, File, Settings]);

pub struct Icons;

impl AssetSource for Icons {
    fn load(&self, path: &str) -> gpui_kit::Result<Option<Cow<'static, [u8]>>> {
        match Ours.load(path)? { Some(x) => Ok(Some(x)), None => Assets.load(path) }
    }
    fn list(&self, path: &str) -> gpui_kit::Result<Vec<SharedString>> {
        let mut all = Ours.list(path)?;
        all.extend(Assets.list(path)?);
        all.sort();
        all.dedup();
        Ok(all)
    }
}

pub fn of(k: Kind) -> IconName {
    match k {
        Kind::All => IconName::LayoutGrid, Kind::Video => IconName::Film, Kind::Audio => IconName::Music, Kind::Book => IconName::BookOpen,
        Kind::Image => IconName::Image, Kind::App => IconName::AppWindow, Kind::Archive => IconName::Archive, Kind::Other => IconName::File,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn every_kind_has_its_picture() {
        for (k, name) in crate::kind::KINDS { assert!(Icons.load(&of(k).path()).unwrap().is_some(), "{name}"); }
    }
}
