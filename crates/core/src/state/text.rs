//! The text of a devalue payload: its items, and
//! strings and numbers written the way devalue and `JSON.stringify` write
//! them.
//!
//! Strings are kept as UTF-16 code units, so
//! lengths and escapes come out as the Workflow SDK computes them, unpaired
//! surrogates included.

use std::sync::Arc;

use super::StateError;
use crate::ordered::sort_by_number;

/// A string as UTF-16 code units.
pub(crate) type Str = Arc<[u16]>;

/// devalue's constants: what an index below zero stands for.
pub(crate) const UNDEFINED: i64 = -1;
pub(crate) const HOLE: i64 = -2;
pub(crate) const NAN: i64 = -3;
pub(crate) const POSITIVE_INFINITY: i64 = -4;
pub(crate) const NEGATIVE_INFINITY: i64 = -5;
pub(crate) const NEGATIVE_ZERO: i64 = -6;
pub(crate) const SPARSE: i64 = -7;

/// The deepest nesting of JSON arrays and objects the parser reads.
const MAX_NESTING: usize = 512;

/// A JSON value.
#[derive(Clone, Debug)]
pub(crate) enum Json {
    Null,
    Bool(bool),
    Number(f64),
    String(Str),
    Array(Vec<Json>),
    /// An object's entries as the text holds them, repeated keys included:
    /// [`js_order`] gives those `JSON.parse` keeps.
    Object(Vec<(Str, Json)>),
}

/// One item of a flattened devalue value, as `devalue.parse` reads it.
#[derive(Clone, Debug)]
pub(crate) enum Item {
    /// A string, number, boolean or null.
    Primitive(Primitive),
    /// An array: its length and its populated slots, by position.
    Array { len: u32, slots: Vec<(u32, i64)> },
    /// An object, its array-index keys first; `null_proto` for one
    /// devalue writes as `["null", ...]`.
    Object {
        null_proto: bool,
        entries: Vec<(Str, i64)>,
    },
    /// A typed value: devalue's own (`Date`, `Map`, ...) or a reducer's.
    Tagged { tag: Str, parts: Vec<Part> },
}

/// A primitive value.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub(crate) enum Primitive {
    Null,
    Bool(bool),
    /// A number's bits; `NaN` and `-0` are devalue constants, never items.
    Number(u64),
    String(Str),
    /// A `BigInt`, by its decimal digits.
    BigInt(Str),
}

/// One part of a typed item after its tag.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub(crate) enum Part {
    /// An index of another item, or a constant.
    Ref(i64),
    /// A string written in place.
    String(Str),
    /// A number written in place, such as a typed array's offset.
    Number(u64),
}

/// The items of a devalue payload; a payload of one constant has none.
pub(crate) struct Items {
    /// The root: index 0, or a constant.
    pub(crate) root: i64,
    pub(crate) items: Vec<Item>,
}

/// Reads devalue text into its items.
pub(crate) fn parse_items(text: &[u8]) -> Result<Items, StateError> {
    let text =
        std::str::from_utf8(text).map_err(|_| StateError::invalid("payload is not UTF-8"))?;
    let json = parse_json(text)?;
    match json {
        Json::Number(n) if n < 0.0 && n.fract() == 0.0 && n >= SPARSE as f64 => Ok(Items {
            root: n as i64,
            items: Vec::new(),
        }),
        Json::Array(values) if !values.is_empty() => {
            let mut items = Vec::with_capacity(values.len());
            for value in values {
                items.push(item(value)?);
            }
            // The Workflow SDK's reducer writes a `BigInt`'s digits as an item
            // of their own.
            for at in 0..items.len() {
                if let Item::Tagged { tag, parts } = &items[at]
                    && utf16_eq(tag, "BigInt")
                {
                    let digits = match parts.first() {
                        Some(Part::Ref(digits)) => {
                            match usize::try_from(*digits).ok().and_then(|d| items.get(d)) {
                                Some(Item::Primitive(Primitive::String(digits))) => digits.clone(),
                                _ => return Err(StateError::invalid("a BigInt without digits")),
                            }
                        }
                        _ => return Err(StateError::invalid("a BigInt without digits")),
                    };
                    items[at] = Item::Primitive(Primitive::BigInt(digits));
                }
            }
            Ok(Items { root: 0, items })
        }
        _ => Err(StateError::invalid("not a devalue value")),
    }
}

fn item(value: Json) -> Result<Item, StateError> {
    Ok(match value {
        Json::Null => Item::Primitive(Primitive::Null),
        Json::Bool(b) => Item::Primitive(Primitive::Bool(b)),
        Json::Number(n) => Item::Primitive(Primitive::Number(number_bits(n))),
        Json::String(s) => Item::Primitive(Primitive::String(s)),
        Json::Object(entries) => {
            // A repeated key's earlier values are dropped before any is read
            // as an index: `JSON.parse` never returns them.
            let entries = js_order(entries);
            let mut object = Vec::with_capacity(entries.len());
            for (key, value) in entries {
                object.push((key, as_ref(&value)?));
            }
            Item::Object {
                null_proto: false,
                entries: object,
            }
        }
        Json::Array(values) => match values.first() {
            Some(Json::String(tag)) => {
                let tag = tag.clone();
                if utf16_eq(&tag, "null") {
                    let mut object = Vec::new();
                    let mut rest = values.into_iter().skip(1);
                    while let Some(key) = rest.next() {
                        let Json::String(key) = key else {
                            return Err(StateError::invalid("a non-string key"));
                        };
                        let value = rest
                            .next()
                            .ok_or_else(|| StateError::invalid("a key without a value"))?;
                        object.push((key, as_ref(&value)?));
                    }
                    return Ok(Item::Object {
                        null_proto: true,
                        entries: js_order(object),
                    });
                }
                if utf16_eq(&tag, "BigInt")
                    && let Some(Json::String(digits)) = values.get(1)
                {
                    return Ok(Item::Primitive(Primitive::BigInt(digits.clone())));
                }
                let parts = values
                    .into_iter()
                    .skip(1)
                    .map(|part| match part {
                        Json::Number(n) => Ok(Part::Number(number_bits(n))),
                        Json::String(s) => Ok(Part::String(s)),
                        _ => Err(StateError::invalid("a typed value's part")),
                    })
                    .collect::<Result<Vec<_>, _>>()?;
                // Which parts are indices depends on the type.
                let parts = typed_parts(&tag, parts);
                Item::Tagged { tag, parts }
            }
            Some(Json::Number(n)) if *n == SPARSE as f64 => {
                let len = match values.get(1) {
                    Some(Json::Number(len)) if valid_len(*len) => *len as u32,
                    _ => return Err(StateError::invalid("a sparse array's length")),
                };
                let mut slots = Vec::new();
                let mut rest = values.into_iter().skip(2);
                while let Some(index) = rest.next() {
                    let Json::Number(index) = index else {
                        return Err(StateError::invalid("a sparse array's index"));
                    };
                    if !valid_len(index) || index >= len as f64 {
                        return Err(StateError::invalid("a sparse array's index"));
                    }
                    let value = rest
                        .next()
                        .ok_or_else(|| StateError::invalid("a sparse array's value"))?;
                    slots.push((index as u32, as_ref(&value)?));
                }
                sort_by_number(&mut slots, |(index, _)| u64::from(*index));
                slots.dedup_by_key(|(index, _)| *index);
                Item::Array { len, slots }
            }
            _ => {
                let len = u32::try_from(values.len())
                    .map_err(|_| StateError::invalid("an array too long"))?;
                let mut slots = Vec::with_capacity(values.len());
                for (index, value) in values.iter().enumerate() {
                    let value = as_ref(value)?;
                    if value != HOLE {
                        slots.push((index as u32, value));
                    }
                }
                Item::Array { len, slots }
            }
        },
    })
}

/// A typed item's parts, with those that are indices marked as such: a
/// number first part always is (a reviver's value, or the buffer of a typed
/// array devalue wrote itself), and every part of devalue's own `Map` and
/// `Set`. Devalue's own other types hold strings and offsets.
fn typed_parts(tag: &[u16], parts: Vec<Part>) -> Vec<Part> {
    let all_refs = utf16_eq(tag, "Map") || utf16_eq(tag, "Set");
    parts
        .into_iter()
        .enumerate()
        .map(|(position, part)| match part {
            Part::Number(bits) if all_refs || position == 0 => {
                Part::Ref(f64::from_bits(bits) as i64)
            }
            part => part,
        })
        .collect()
}

fn valid_len(n: f64) -> bool {
    n >= 0.0 && n.fract() == 0.0 && n < 4_294_967_295.0
}

fn as_ref(value: &Json) -> Result<i64, StateError> {
    match value {
        Json::Number(n) if n.fract() == 0.0 && *n >= SPARSE as f64 && *n < 4_294_967_295.0 => {
            Ok(*n as i64)
        }
        _ => Err(StateError::invalid("an index")),
    }
}

/// A number's bits, with `-0` as the constant devalue writes for it never
/// reaching here.
pub(crate) fn number_bits(n: f64) -> u64 {
    if n.is_nan() {
        f64::NAN.to_bits()
    } else {
        n.to_bits()
    }
}

/// Sets a key on an object held in devalue's key order: array-index keys
/// first, ascending, then the others in the order they were added.
pub(crate) fn set_key<V>(entries: &mut Vec<(Str, V)>, key: Str, value: V) {
    if let Some(entry) = entries.iter_mut().find(|(k, _)| **k == *key) {
        entry.1 = value;
        return;
    }
    match array_index(&key) {
        Some(index) => {
            let at = entries
                .iter()
                .position(|(k, _)| array_index(k).is_none_or(|other| other > index))
                .unwrap_or(entries.len());
            entries.insert(at, (key, value));
        }
        None => entries.push((key, value)),
    }
}

/// An object's entries in devalue's key order, as setting them one by one
/// leaves them: a repeated key keeps its first place and its last value.
pub(crate) fn js_order<V>(entries: Vec<(Str, V)>) -> Vec<(Str, V)> {
    let mut seen: std::collections::HashMap<Str, usize> = std::collections::HashMap::new();
    let mut unique: Vec<(Str, V)> = Vec::with_capacity(entries.len());
    for (key, value) in entries {
        match seen.get(&key) {
            Some(&at) => unique[at].1 = value,
            None => {
                seen.insert(key.clone(), unique.len());
                unique.push((key, value));
            }
        }
    }
    if unique.iter().any(|(k, _)| array_index(k).is_some()) {
        // Stable: the other keys keep the order they were set in.
        sort_by_number(&mut unique, |(k, _)| {
            array_index(k).map_or(u64::MAX, u64::from)
        });
    }
    unique
}

/// The array index a key names, when it is one: a canonical decimal below
/// 2^32 - 1.
pub(crate) fn array_index(key: &[u16]) -> Option<u32> {
    if key.is_empty() || key.len() > 10 || (key.len() > 1 && key[0] == u16::from(b'0')) {
        return None;
    }
    let mut value: u64 = 0;
    for &unit in key {
        if !(u16::from(b'0')..=u16::from(b'9')).contains(&unit) {
            return None;
        }
        value = value * 10 + u64::from(unit - u16::from(b'0'));
    }
    (value < 4_294_967_295).then_some(value as u32)
}

pub(crate) fn utf16(s: &str) -> Str {
    s.encode_utf16().collect::<Vec<_>>().into()
}

pub(crate) fn utf16_eq(s: &[u16], other: &str) -> bool {
    s.iter().copied().eq(other.encode_utf16())
}

/// Reads JSON text.
pub(crate) fn parse_json(text: &str) -> Result<Json, StateError> {
    let mut parser = Parser {
        bytes: text.as_bytes(),
        text,
        at: 0,
        depth: 0,
    };
    parser.space();
    let value = parser.value()?;
    parser.space();
    if parser.at != parser.bytes.len() {
        return Err(StateError::invalid("trailing text"));
    }
    Ok(value)
}

struct Parser<'a> {
    bytes: &'a [u8],
    text: &'a str,
    at: usize,
    depth: usize,
}

impl Parser<'_> {
    fn peek(&self) -> Option<u8> {
        self.bytes.get(self.at).copied()
    }

    fn space(&mut self) {
        while matches!(self.peek(), Some(b' ' | b'\t' | b'\n' | b'\r')) {
            self.at += 1;
        }
    }

    fn expect(&mut self, byte: u8) -> Result<(), StateError> {
        if self.peek() == Some(byte) {
            self.at += 1;
            Ok(())
        } else {
            Err(StateError::invalid("malformed JSON"))
        }
    }

    fn value(&mut self) -> Result<Json, StateError> {
        match self.peek() {
            Some(b'[') => {
                self.enter()?;
                self.at += 1;
                let mut values = Vec::new();
                self.space();
                if self.peek() == Some(b']') {
                    self.at += 1;
                } else {
                    loop {
                        self.space();
                        values.push(self.value()?);
                        self.space();
                        match self.peek() {
                            Some(b',') => self.at += 1,
                            Some(b']') => {
                                self.at += 1;
                                break;
                            }
                            _ => return Err(StateError::invalid("malformed JSON array")),
                        }
                    }
                }
                self.depth -= 1;
                Ok(Json::Array(values))
            }
            Some(b'{') => {
                self.enter()?;
                self.at += 1;
                let mut entries: Vec<(Str, Json)> = Vec::new();
                self.space();
                if self.peek() == Some(b'}') {
                    self.at += 1;
                } else {
                    loop {
                        self.space();
                        let key = self.string()?;
                        self.space();
                        self.expect(b':')?;
                        self.space();
                        let value = self.value()?;
                        entries.push((key, value));
                        self.space();
                        match self.peek() {
                            Some(b',') => self.at += 1,
                            Some(b'}') => {
                                self.at += 1;
                                break;
                            }
                            _ => return Err(StateError::invalid("malformed JSON object")),
                        }
                    }
                }
                self.depth -= 1;
                Ok(Json::Object(entries))
            }
            Some(b'"') => Ok(Json::String(self.string()?)),
            Some(b'-' | b'0'..=b'9') => self.number(),
            _ => {
                for (literal, value) in [
                    ("true", Json::Bool(true)),
                    ("false", Json::Bool(false)),
                    ("null", Json::Null),
                ] {
                    if self.text[self.at..].starts_with(literal) {
                        self.at += literal.len();
                        return Ok(value);
                    }
                }
                Err(StateError::invalid("malformed JSON value"))
            }
        }
    }

    fn enter(&mut self) -> Result<(), StateError> {
        if self.depth == MAX_NESTING {
            return Err(StateError::invalid("JSON nested too deeply"));
        }
        self.depth += 1;
        Ok(())
    }

    fn number(&mut self) -> Result<Json, StateError> {
        let start = self.at;
        if self.peek() == Some(b'-') {
            self.at += 1;
        }
        while matches!(
            self.peek(),
            Some(b'0'..=b'9' | b'.' | b'e' | b'E' | b'+' | b'-')
        ) {
            self.at += 1;
        }
        self.text[start..self.at]
            .parse::<f64>()
            .map(Json::Number)
            .map_err(|_| StateError::invalid("malformed JSON number"))
    }

    fn string(&mut self) -> Result<Str, StateError> {
        self.expect(b'"')?;
        let mut out: Vec<u16> = Vec::new();
        loop {
            let start = self.at;
            while let Some(byte) = self.peek() {
                if byte == b'"' || byte == b'\\' || byte < 0x20 {
                    break;
                }
                self.at += 1;
            }
            out.extend(self.text[start..self.at].encode_utf16());
            match self.peek() {
                Some(b'"') => {
                    self.at += 1;
                    return Ok(out.into());
                }
                Some(b'\\') => {
                    self.at += 1;
                    let escape = self
                        .peek()
                        .ok_or_else(|| StateError::invalid("malformed escape"))?;
                    self.at += 1;
                    let unit = match escape {
                        b'"' => 0x22,
                        b'\\' => 0x5c,
                        b'/' => 0x2f,
                        b'b' => 0x08,
                        b'f' => 0x0c,
                        b'n' => 0x0a,
                        b'r' => 0x0d,
                        b't' => 0x09,
                        b'u' => {
                            let hex = self
                                .text
                                .get(self.at..self.at + 4)
                                .ok_or_else(|| StateError::invalid("malformed escape"))?;
                            self.at += 4;
                            u16::from_str_radix(hex, 16)
                                .map_err(|_| StateError::invalid("malformed escape"))?
                        }
                        _ => return Err(StateError::invalid("malformed escape")),
                    };
                    out.push(unit);
                }
                _ => return Err(StateError::invalid("malformed JSON string")),
            }
        }
    }
}

/// A string as devalue's `stringify_string` writes it: JSON's escapes, and
/// `<`, U+2028 and U+2029 escaped too.
pub(crate) fn write_string(s: &[u16], out: &mut String) {
    out.push('"');
    let mut at = 0;
    while at < s.len() {
        let unit = s[at];
        match unit {
            0x22 => out.push_str("\\\""),
            0x5c => out.push_str("\\\\"),
            0x08 => out.push_str("\\b"),
            0x0c => out.push_str("\\f"),
            0x0a => out.push_str("\\n"),
            0x0d => out.push_str("\\r"),
            0x09 => out.push_str("\\t"),
            0x3c => out.push_str("\\u003C"),
            0x2028 => out.push_str("\\u2028"),
            0x2029 => out.push_str("\\u2029"),
            0..0x20 => {
                out.push_str(&format!("\\u{unit:04x}"));
            }
            0xd800..0xdc00
                if s.get(at + 1)
                    .is_some_and(|next| (0xdc00..0xe000).contains(next)) =>
            {
                let high = u32::from(unit - 0xd800);
                let low = u32::from(s[at + 1] - 0xdc00);
                out.push(char::from_u32(0x10000 + (high << 10) + low).expect("a surrogate pair"));
                at += 1;
            }
            0xd800..0xe000 => out.push_str(&format!("\\u{unit:04x}")),
            _ => out.push(char::from_u32(u32::from(unit)).expect("not a surrogate")),
        }
        at += 1;
    }
    out.push('"');
}

/// How long `JSON.stringify` writes a string, in UTF-16 code units.
pub(crate) fn json_string_len(s: &[u16]) -> u64 {
    let mut len = 2;
    let mut at = 0;
    while at < s.len() {
        let unit = s[at];
        len += match unit {
            0x22 | 0x5c | 0x08 | 0x0c | 0x0a | 0x0d | 0x09 => 2,
            0..0x20 => 6,
            0xd800..0xdc00
                if s.get(at + 1)
                    .is_some_and(|next| (0xdc00..0xe000).contains(next)) =>
            {
                at += 1;
                2
            }
            0xd800..0xe000 => 6,
            _ => 1,
        };
        at += 1;
    }
    len
}

/// A finite number as devalue writes it.
pub(crate) fn js_number(n: f64) -> String {
    if n.is_nan() {
        return "NaN".into();
    }
    if n.is_infinite() {
        return if n > 0.0 { "Infinity" } else { "-Infinity" }.into();
    }
    if n == 0.0 {
        return "0".into();
    }
    // Rust writes the shortest digits that read back as the same number,
    // as devalue does; only the layout differs.
    let sci = format!("{:e}", n.abs());
    let (mantissa, exponent) = sci.split_once('e').expect("exponent notation");
    let digits: String = mantissa.chars().filter(|c| *c != '.').collect();
    let exponent: i64 = exponent.parse().expect("an exponent");
    let k = digits.len() as i64;
    let point = exponent + 1;
    let mut out = String::new();
    if n < 0.0 {
        out.push('-');
    }
    if k <= point && point <= 21 {
        out.push_str(&digits);
        out.extend(std::iter::repeat_n('0', (point - k) as usize));
    } else if 0 < point && point <= 21 {
        out.push_str(&digits[..point as usize]);
        out.push('.');
        out.push_str(&digits[point as usize..]);
    } else if -6 < point && point <= 0 {
        out.push_str("0.");
        out.extend(std::iter::repeat_n('0', (-point) as usize));
        out.push_str(&digits);
    } else {
        out.push_str(&digits[..1]);
        if k > 1 {
            out.push('.');
            out.push_str(&digits[1..]);
        }
        out.push('e');
        out.push(if point > 0 { '+' } else { '-' });
        out.push_str(&(point - 1).abs().to_string());
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn numbers_read_as_javascript_writes_them() {
        for (n, text) in [
            (1.0, "1"),
            (0.1, "0.1"),
            (-1.5, "-1.5"),
            (1e21, "1e+21"),
            (1e20, "100000000000000000000"),
            (1e-7, "1e-7"),
            (0.000001, "0.000001"),
            (123456789.125, "123456789.125"),
            (1.2345e-10, "1.2345e-10"),
            (f64::MAX, "1.7976931348623157e+308"),
            (5e-324, "5e-324"),
        ] {
            assert_eq!(js_number(n), text);
        }
    }

    #[test]
    fn strings_escape_as_devalue_and_json() {
        let mut out = String::new();
        write_string(&utf16("a<\"\u{1}\u{2028}é😀"), &mut out);
        assert_eq!(out, "\"a\\u003C\\\"\\u0001\\u2028é😀\"");
        assert_eq!(
            json_string_len(&utf16("a<\"\u{1}😀")),
            2 + 1 + 1 + 2 + 6 + 2
        );
        let lone: Str = vec![0xd800u16].into();
        let mut out = String::new();
        write_string(&lone, &mut out);
        assert_eq!(out, "\"\\ud800\"");
        assert_eq!(json_string_len(&lone), 8);
    }

    /// The entries of the object a payload's first item is, or `None` when
    /// the payload is refused.
    fn entries(text: &str) -> Option<Vec<(Str, i64)>> {
        match parse_items(text.as_bytes()).ok()?.items.swap_remove(0) {
            Item::Object { entries, .. } => Some(entries),
            item => panic!("not an object: {item:?}"),
        }
    }

    #[test]
    fn objects_keep_the_entries_json_parse_does() {
        // Each expectation is `Object.entries(JSON.parse(text)[0])`.
        for (text, want) in [
            (r#"[{}]"#, &[][..]),
            (r#"[{"a":1,"b":2,"a":3}]"#, &[("a", 3), ("b", 2)]),
            // Integer keys come first, ascending, wherever they were written.
            (
                r#"[{"b":1,"10":2,"9":3,"01":4,"10":5,"-1":6,"4294967294":7,"4294967295":8}]"#,
                &[
                    ("9", 3),
                    ("10", 5),
                    ("4294967294", 7),
                    ("b", 1),
                    ("01", 4),
                    ("-1", 6),
                    ("4294967295", 8),
                ],
            ),
            // An escaped key is the key it spells.
            (
                r#"[{"é":1,"x":2,"\u00e9":3,"\ud83d\ude00":4,"😀":5,"\u0031":6,"1":7}]"#,
                &[("1", 7), ("é", 3), ("x", 2), ("😀", 5)],
            ),
            // `é` composed and decomposed are two keys.
            (
                "[{\"\u{e9}\":1,\"e\u{301}\":2}]",
                &[("\u{e9}", 1), ("e\u{301}", 2)],
            ),
            (
                r#"[{"":1,"__proto__":2,"":3,"__proto__":4}]"#,
                &[("", 3), ("__proto__", 4)],
            ),
            // A repeated key's earlier value is never read, whatever it is.
            (r#"[{"a":"x","b":2,"a":1}]"#, &[("a", 1), ("b", 2)]),
            (r#"[{"a":{"n":[1.5]},"a":[],"a":1}]"#, &[("a", 1)]),
        ] {
            let want: Vec<(Str, i64)> = want.iter().map(|(k, v)| (utf16(k), *v)).collect();
            assert_eq!(entries(text), Some(want), "{text}");
        }
        // Lone surrogates are keys of their own.
        let lone = entries(r#"[{"\ud800":1,"\udc00":2,"\ud800":3}]"#).expect("an object");
        assert_eq!(lone, [(vec![0xd800].into(), 3), (vec![0xdc00].into(), 2)]);
        for text in [
            r#"[{"a":1,"a":"x"}]"#,
            r#"[{"a":"x"}]"#,
            // A dropped value is still JSON.
            r#"[{"a":tru,"a":1}]"#,
        ] {
            assert_eq!(entries(text), None, "{text}");
        }
    }

    /// Setting an object's keys one by one, each looked for among those
    /// before it, is what `js_order` stands for.
    #[test]
    fn objects_read_as_keys_set_one_by_one() {
        let keys = [
            "a",
            "b",
            "0",
            "1",
            "2",
            "10",
            "01",
            "-1",
            "",
            "é",
            "e\u{301}",
            "😀",
            "__proto__",
            "length",
            "4294967294",
            "4294967295",
            "1.0",
            "A",
        ];
        let values = [
            "1",
            "2",
            "-1",
            "-7",
            "1.5",
            "\"x\"",
            "null",
            "[1]",
            "{\"a\":1}",
        ];
        let mut state = 7u64;
        let mut next = |below: usize| {
            state = state
                .wrapping_mul(6_364_136_223_846_793_005)
                .wrapping_add(1_442_695_040_888_963_407);
            (state >> 33) as usize % below
        };
        let (mut read, mut refused) = (0, 0);
        for round in 0..4_000 {
            let mut text = String::from("[{");
            let mut set: Vec<(Str, &str)> = Vec::new();
            for at in 0..next(12) {
                let key = keys[next(keys.len())];
                // Few values are not indices, so that most objects are read.
                let value = values[next(if round % 2 == 0 { 4 } else { values.len() })];
                if at > 0 {
                    text.push(',');
                }
                if next(2) == 0 {
                    write_string(&utf16(key), &mut text);
                } else {
                    text.push('"');
                    for unit in key.encode_utf16() {
                        text.push_str(&format!("\\u{unit:04x}"));
                    }
                    text.push('"');
                }
                text.push(':');
                text.push_str(value);
                set_key(&mut set, utf16(key), value);
            }
            text.push_str("}]");
            let want = set
                .into_iter()
                .map(|(key, value)| Some((key, value.parse().ok()?)))
                .collect::<Option<Vec<(Str, i64)>>>();
            match want {
                Some(_) => read += 1,
                None => refused += 1,
            }
            assert_eq!(entries(&text), want, "{text}");
        }
        assert!(
            read > 1_000 && refused > 1_000,
            "{read} read, {refused} refused"
        );
    }

    #[test]
    fn object_keys_take_javascript_order() {
        let mut entries: Vec<(Str, i64)> = Vec::new();
        for key in ["b", "2", "a", "1", "01"] {
            set_key(&mut entries, utf16(key), 0);
        }
        let keys: Vec<String> = entries
            .iter()
            .map(|(k, _)| String::from_utf16_lossy(k))
            .collect();
        assert_eq!(keys, ["1", "2", "b", "a", "01"]);
    }
}
