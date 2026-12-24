//! What a file is, by its extension.

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum Kind { All, Video, Audio, Book, Image, App, Archive, Other }

pub const KINDS: [(Kind, &str); 8] = [(Kind::All, "all"), (Kind::Video, "video"), (Kind::Audio, "audio"), (Kind::Book, "books"),
    (Kind::Image, "images"), (Kind::App, "apps"), (Kind::Archive, "archives"), (Kind::Other, "other")];

impl Kind {
    pub fn of(name: &str) -> Kind {
        let ext = match name.rsplit_once('.') { Some((_, e)) if e.len() <= 8 => e.to_ascii_lowercase(), _ => return Kind::Other };
        match ext.as_str() {
            "mkv" | "mp4" | "avi" | "mov" | "wmv" | "m4v" | "ts" | "m2ts" | "mts" | "webm" | "mpg" | "mpeg" | "vob" | "flv" | "ogv" | "3gp" | "rmvb" | "divx" => Kind::Video,
            "mp3" | "flac" | "m4a" | "m4b" | "ogg" | "opus" | "wav" | "aac" | "ape" | "wv" | "wma" | "alac" | "aiff" | "aif" | "dsf" | "dff" | "mka" | "ac3" | "dts" => Kind::Audio,
            "pdf" | "epub" | "fb2" | "mobi" | "azw" | "azw3" | "djvu" | "djv" | "cbr" | "cbz" | "doc" | "docx" | "txt" | "rtf" | "chm" | "odt" | "xls" | "xlsx" | "ppt" | "pptx" | "md" => Kind::Book,
            "jpg" | "jpeg" | "png" | "gif" | "webp" | "tif" | "tiff" | "bmp" | "psd" | "svg" | "heic" | "raw" | "cr2" | "nef" => Kind::Image,
            "exe" | "msi" | "iso" | "img" | "dmg" | "pkg" | "apk" | "xapk" | "ipa" | "deb" | "rpm" | "appimage" | "nsp" | "xci" | "vhd" | "vmdk" | "qcow2" | "jar" => Kind::App,
            "zip" | "rar" | "7z" | "tar" | "gz" | "xz" | "bz2" | "zst" | "tgz" | "cab" | "lzh" => Kind::Archive,
            // parts of split archives: .r00, .001
            e if e.len() == 3 && (e.starts_with('r') && e[1..].bytes().all(|c| c.is_ascii_digit()) || e.bytes().all(|c| c.is_ascii_digit())) => Kind::Archive,
            _ => Kind::Other,
        }
    }

    pub fn parse(s: &str) -> Option<Kind> { KINDS.iter().find(|k| k.1 == s || k.1.trim_end_matches('s') == s).map(|k| k.0) }
    pub fn playable(self) -> bool { matches!(self, Kind::Video | Kind::Audio) }
}

#[cfg(test)]
mod tests {
    use super::Kind::{self, *};
    #[test]
    fn kinds() {
        for (n, k) in [("a.MKV", Video), ("b.flac", Audio), ("c.fb2", Book), ("d.r07", Archive), ("e.001", Archive), ("ubuntu.iso", App), ("README", Other), ("x.jpeg", Image)] {
            assert_eq!(Kind::of(n), k, "{n}");
        }
        assert_eq!(Kind::parse("book"), Some(Book));
    }
}
