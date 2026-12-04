//! Who does a message go to? Plain rule matching on names and aliases, no model
//! involved, so routing never spends tokens.
//!
//! - A message that starts with one or more names goes to those agents:
//!   "小克，看一下磁盘" / "小克和小科，各出一个方案" / "@小克 ...".
//! - "大家" / "所有人" addresses every online agent.
//! - "换小科" / "切换到小科" only switches the current conversation partner.
//! - A message that names nobody goes to the current partners (`sticky`),
//!   and if there are none it stays in the room and is dispatched to nobody.

use protocol::Member;

#[derive(Debug, PartialEq)]
pub enum Parsed {
    Switch(Vec<String>),
    Targets {
        names: Vec<String>,
        explicit: bool,
        body: String,
    },
}

const SWITCH_PREFIXES: [&str; 5] = ["切换到", "切换成", "换成", "切到", "换"];
const EVERYONE: [&str; 2] = ["大家", "所有人"];
/// Joiners allowed between two names ("小克和小科").
const JOINERS: [char; 6] = ['和', '跟', '及', '与', '、', '&'];

fn is_space_or_punct(c: char) -> bool {
    c.is_whitespace()
        || matches!(
            c,
            ',' | '，' | ':' | '：' | '、' | '.' | '。' | '!' | '！' | ';' | '；'
        )
}

/// Match a name at the very start of `text`. Returns the names and the byte
/// length consumed.
fn match_name(text: &str, members: &[Member]) -> Option<(Vec<String>, usize)> {
    let (rest, at_len) = match text.chars().next() {
        Some(c @ ('@' | '＠')) => (&text[c.len_utf8()..], c.len_utf8()),
        _ => (text, 0),
    };
    for word in EVERYONE {
        if rest.starts_with(word) {
            let names = members
                .iter()
                .filter(|m| m.online)
                .map(|m| m.name.clone())
                .collect();
            return Some((names, at_len + word.len()));
        }
    }
    // Longest alias wins, so "小克克" is not cut to "小克".
    let mut best: Option<(&str, usize)> = None;
    for m in members {
        for alias in std::iter::once(&m.name).chain(m.aliases.iter()) {
            if !alias.is_empty()
                && rest.starts_with(alias.as_str())
                && best.is_none_or(|(_, l)| alias.len() > l)
            {
                best = Some((m.name.as_str(), alias.len()));
            }
        }
    }
    best.map(|(name, len)| (vec![name.to_string()], at_len + len))
}

/// Consume a run of names at the start of `text`.
fn take_names<'a>(mut text: &'a str, members: &[Member]) -> (Vec<String>, &'a str) {
    let mut names: Vec<String> = Vec::new();
    while let Some((found, len)) = match_name(text, members) {
        for n in found {
            if !names.contains(&n) {
                names.push(n);
            }
        }
        text = &text[len..];
        // Only treat joiners as separators when another name follows.
        let after = text.trim_start_matches(|c: char| {
            c.is_whitespace() || JOINERS.contains(&c) || c == ',' || c == '，'
        });
        if match_name(after, members).is_some() {
            text = after;
        } else {
            break;
        }
    }
    (names, text)
}

pub fn parse(text: &str, members: &[Member], sticky: &[String]) -> Parsed {
    let text = text.trim();

    for prefix in SWITCH_PREFIXES {
        if let Some(rest) = text.strip_prefix(prefix) {
            let rest = rest.trim().trim_end_matches(is_space_or_punct);
            let (names, left) = take_names(rest, members);
            if !names.is_empty() && left.trim_matches(is_space_or_punct).is_empty() {
                return Parsed::Switch(names);
            }
        }
    }

    let (names, rest) = take_names(text, members);
    if !names.is_empty() {
        let body = rest.trim_start_matches(is_space_or_punct).to_string();
        return Parsed::Targets {
            names,
            explicit: true,
            body,
        };
    }

    let names = sticky
        .iter()
        .filter(|s| members.iter().any(|m| &m.name == *s))
        .cloned()
        .collect();
    Parsed::Targets {
        names,
        explicit: false,
        body: text.to_string(),
    }
}

/// First other member named in an agent's reply, offered as "suggest next round".
pub fn suggest(reply: &str, own: &str, members: &[Member]) -> Option<String> {
    members
        .iter()
        .filter(|m| m.name != own)
        .filter_map(|m| reply.find(m.name.as_str()).map(|pos| (pos, m.name.clone())))
        .min_by_key(|(pos, _)| *pos)
        .map(|(_, n)| n)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn m(name: &str, aliases: &[&str], online: bool) -> Member {
        Member {
            name: name.into(),
            aliases: aliases.iter().map(|s| s.to_string()).collect(),
            kind: "echo".into(),
            node: "n".into(),
            online,
            busy: false,
        }
    }

    fn room() -> Vec<Member> {
        vec![
            m("小克", &["小可", "小课"], true),
            m("小科", &["小柯"], true),
            m("老三", &[], false),
        ]
    }

    fn targets(p: Parsed) -> (Vec<String>, bool, String) {
        match p {
            Parsed::Targets {
                names,
                explicit,
                body,
            } => (names, explicit, body),
            other => panic!("expected targets, got {other:?}"),
        }
    }

    #[test]
    fn leading_name() {
        let (n, e, b) = targets(parse("小克，看一下磁盘", &room(), &[]));
        assert_eq!(n, ["小克"]);
        assert!(e);
        assert_eq!(b, "看一下磁盘");
    }

    #[test]
    fn misheard_alias() {
        let (n, _, b) = targets(parse("小可 帮我写个脚本", &room(), &[]));
        assert_eq!(n, ["小克"]);
        assert_eq!(b, "帮我写个脚本");
    }

    #[test]
    fn two_names_with_joiner() {
        let (n, _, b) = targets(parse("小克和小科，各自出个方案", &room(), &[]));
        assert_eq!(n, ["小克", "小科"]);
        assert_eq!(b, "各自出个方案");
    }

    #[test]
    fn joiner_without_second_name_stays_in_body() {
        let (n, _, b) = targets(parse("小克和我说说情况", &room(), &[]));
        assert_eq!(n, ["小克"]);
        assert_eq!(b, "和我说说情况");
    }

    #[test]
    fn at_sign() {
        let (n, _, _) = targets(parse("@小科 跑一下测试", &room(), &[]));
        assert_eq!(n, ["小科"]);
    }

    #[test]
    fn everyone_means_online_only() {
        let (n, _, _) = targets(parse("大家，各自报个状态", &room(), &[]));
        assert_eq!(n, ["小克", "小科"]);
    }

    #[test]
    fn sticky_when_no_name() {
        let (n, e, b) = targets(parse("再检查一遍", &room(), &["小科".into()]));
        assert_eq!(n, ["小科"]);
        assert!(!e);
        assert_eq!(b, "再检查一遍");
    }

    #[test]
    fn nobody_when_no_name_and_no_sticky() {
        let (n, _, _) = targets(parse("今天天气不错", &room(), &[]));
        assert!(n.is_empty());
    }

    #[test]
    fn switch_command() {
        assert_eq!(
            parse("换小科", &room(), &[]),
            Parsed::Switch(vec!["小科".into()])
        );
        assert_eq!(
            parse("切换到小克和小科。", &room(), &[]),
            Parsed::Switch(vec!["小克".into(), "小科".into()])
        );
    }

    #[test]
    fn switch_word_inside_a_task_is_not_a_switch() {
        // "换" followed by more than names is an ordinary message.
        let (n, _, _) = targets(parse("换小科的方案试试", &room(), &["小克".into()]));
        assert_eq!(n, ["小克"]);
    }

    #[test]
    fn suggest_finds_first_other_member() {
        assert_eq!(
            suggest("建议让小科检查，再让老三部署", "小克", &room()),
            Some("小科".into())
        );
        assert_eq!(suggest("我是小克，已完成", "小克", &room()), None);
    }
}
