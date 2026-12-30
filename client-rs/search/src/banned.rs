//! Names that say outright that a torrent shows the sexual abuse of children: never indexed, never shown, never suggested.
//! This only knows names; the words that mean nothing else are kept as hashes. The same file, but for the `use` line, is in
//! client-rs/search, crawler and libbdx/index: .github/same.sh checks it.

use crate::common::h64;

const HARD: [u64; 4] = [0xb241b67cc45832a4, 0xd819b01f780314bd, 0xbd7e29d536d9c7b6, 0x117b4c16db44e053];
const YOUNG: [&str; 12] = ["pedo", "child", "children", "preteen", "preteens", "underage", "toddler", "малолетка", "малолетки", "малолетние", "малолеток", "maloletki"];
const SEX: [&str; 18] = ["porn", "porno", "sex", "xxx", "nude", "naked", "fuck", "blowjob", "anal", "pussy", "webcam", "webcams", "masturbation", "masturbating", "секс", "порно", "голая", "голые"];

/// The same for Chinese and Japanese, which are written without spaces: looked for anywhere in a name.
const HARD_IN: [&str; 3] = ["萝幼", "蘿幼", "幼萝"];
const YOUNG_IN: [&str; 9] = ["幼女", "幼幼", "幼童", "女童", "未成年", "小学生", "小學生", "女児", "儿童"];
const SEX_IN: [&str; 16] = ["性交", "做爱", "做愛", "色情", "乱伦", "亂倫", "裸体", "裸照", "强奸", "強姦", "口交", "肛交", "内射", "中出", "破处", "淫"];

/// 9yr, 9anos, 9лет
fn age(w: &str) -> bool {
    let n = w.trim_start_matches(|c: char| c.is_ascii_digit());
    matches!(n, "yr" | "yrs" | "anos" | "años" | "ans" | "лет" | "летняя" | "летний") && w[..w.len() - n.len()].parse::<u8>().is_ok_and(|n| (1..18).contains(&n))
}

/// A word that is enough by itself: a code word, or an age under 18 written as 9yo.
pub fn word(w: &str) -> bool {
    if HARD_IN.iter().any(|x| w.contains(x)) { return true; }
    let age = w.strip_suffix("yo").is_some_and(|n| (1..=2).contains(&n.len()) && n.parse::<u8>().is_ok_and(|n| (1..18).contains(&n)));
    age || w.is_ascii() && (4..=8).contains(&w.len()) && HARD.contains(&h64(w))
}

pub fn name(s: &str) -> bool {
    let n = s.to_lowercase();
    let (mut young, mut sex, mut prev) = (false, false, "");
    for w in n.split(|c: char| !(c != '_' && c.is_alphanumeric())).filter(|w| !w.is_empty()) {
        if word(w) { return true; }
        // 9 yo; alone it may be a track's number and a song called Yo
        young |= YOUNG.contains(&w) || age(w) || w == "yo" && prev.parse::<u8>().is_ok_and(|n| (1..18).contains(&n));
        sex |= SEX.contains(&w);
        prev = w;
    }
    let has = |l: &[&str]| !s.is_ascii() && l.iter().any(|x| n.contains(x));
    (young || has(&YOUNG_IN)) && (sex || has(&SEX_IN))
}

#[cfg(test)]
mod tests {
    #[test]
    fn names() {
        for s in ["x [9yo y]", "a_12 yo_nude.mp4", "Preteen.xxx.avi", "9anos nude", "x萝幼x.html", "幼女 xxx"] { assert!(super::name(s), "{s}"); }
        for s in ["Yo-Yo Ma 1", "Lolita.1962.mkv", "25yo xxx", "Kids.1995.mkv", "yo.mp3", "18yo", "The Toddler Years", "Sex Education S01", "Children of Men", "100 лет", "5 лет спустя", "05 Yo Mama.mp3", "幼女戦記 01.mkv", "幼幼台 儿童歌曲"] { assert!(!super::name(s), "{s}"); }
    }
}
