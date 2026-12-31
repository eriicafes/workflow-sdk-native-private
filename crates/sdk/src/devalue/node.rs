//! devalue's flat format, parsed into a tree of [`Node`]s and written back.

use std::collections::HashMap;
use std::fmt::Write;

use super::Error;

/// The devalue type a frozen value is wrapped in for the native core.
const FROZEN_TAG: &str = workflow_sdk_rs_core::protocol::worker::FROZEN_TAG;

/// devalue's indexes of values that are not stored.
const UNDEFINED: i64 = -1;
const HOLE: i64 = -2;
const NAN: i64 = -3;
const POSITIVE_INFINITY: i64 = -4;
const NEGATIVE_INFINITY: i64 = -5;
const NEGATIVE_ZERO: i64 = -6;
const SPARSE: i64 = -7;

/// A devalue value.
#[derive(Clone, Debug, PartialEq)]
pub(crate) enum Node {
    Undefined,
    Null,
    Bool(bool),
    /// A number as its JSON text.
    Number(String),
    /// NaN, an infinity or -0, by devalue's index.
    Special(i64),
    String(String),
    Array(Vec<Node>),
    Object(Vec<(String, Node)>),
    /// A reduced type, `["Type", value]`, such as a Date or an Error.
    Typed(String, Box<Node>),
    /// A value the workflow froze, `["Frozen", value]`, or
    /// `["Frozen", value, token]` for an object the native core handed the
    /// SDK with that token. Each frozen value is written once wherever it
    /// recurs: those with the same `identity` (a [`super::Frozen`]'s and
    /// its clones') or the same token are one object.
    Frozen {
        identity: Option<u64>,
        token: Option<String>,
        value: Box<Node>,
    },
}

impl Node {
    /// Describes the node's kind in an error.
    pub(crate) fn kind(&self) -> String {
        match self {
            Node::Undefined => "undefined".into(),
            Node::Null => "null".into(),
            Node::Bool(_) => "a boolean".into(),
            Node::Number(_) | Node::Special(_) => "a number".into(),
            Node::String(_) => "a string".into(),
            Node::Array(_) => "an array".into(),
            Node::Object(_) => "an object".into(),
            Node::Typed(name, _) => format!("a {name}"),
            Node::Frozen { value, .. } => value.kind(),
        }
    }

    /// Returns the number the node holds as a float.
    pub(crate) fn float(&self) -> Option<f64> {
        match self {
            Node::Number(text) => text.parse().ok(),
            Node::Special(NAN) => Some(f64::NAN),
            Node::Special(POSITIVE_INFINITY) => Some(f64::INFINITY),
            Node::Special(NEGATIVE_INFINITY) => Some(f64::NEG_INFINITY),
            Node::Special(NEGATIVE_ZERO) => Some(-0.0),
            Node::Typed(name, value) if name == "BigInt" => match value.as_ref() {
                Node::String(text) => text.parse().ok(),
                _ => None,
            },
            _ => None,
        }
    }

    /// Returns the integer text the node holds: a number or a BigInt.
    pub(crate) fn integer_text(&self) -> Option<&str> {
        match self {
            Node::Number(text) => Some(text),
            Node::Typed(name, value) if name == "BigInt" => match value.as_ref() {
                Node::String(text) => Some(text),
                _ => None,
            },
            _ => None,
        }
    }

    /// Returns the node for a float, devalue's special indexes included.
    pub(crate) fn from_float(value: f64) -> Node {
        if value.is_nan() {
            Node::Special(NAN)
        } else if value == f64::INFINITY {
            Node::Special(POSITIVE_INFINITY)
        } else if value == f64::NEG_INFINITY {
            Node::Special(NEGATIVE_INFINITY)
        } else if value == 0.0 && value.is_sign_negative() {
            Node::Special(NEGATIVE_ZERO)
        } else {
            Node::Number(js_number(value))
        }
    }
}

/// Writes a node as devalue text, as devalue's `stringify` lays it out:
/// each value gets the next index, children follow their parent depth
/// first, and equal primitives share one index.
pub(crate) fn write(node: &Node) -> String {
    write_with(node, true)
}

/// Writes a node as devalue text with its frozen values written as the
/// values themselves, each still written once wherever it recurs.
pub(crate) fn write_plain(node: &Node) -> String {
    write_with(node, false)
}

fn write_with(node: &Node, marks: bool) -> String {
    let mut writer = Writer {
        marks,
        ..Writer::default()
    };
    let root = writer.add(node);
    if root < 0 {
        return root.to_string();
    }
    let mut out = String::from("[");
    for (index, item) in writer.items.iter().enumerate() {
        if index > 0 {
            out.push(',');
        }
        out.push_str(item);
    }
    out.push(']');
    out
}

/// Parses devalue text into its root node.
pub(crate) fn parse(text: &str) -> Result<Node, Error> {
    let raw = Json::parse(text)?;
    let values = match raw {
        Json::Number(text) => {
            let index: i64 = text
                .parse()
                .map_err(|_| Error::invalid(format!("devalue root {text}")))?;
            if index >= 0 {
                return Err(Error::invalid(format!("devalue root {index}")));
            }
            return special(index);
        }
        Json::Array(values) if !values.is_empty() => values,
        _ => return Err(Error::invalid("devalue text is not an array")),
    };
    let mut hydrator = Hydrator {
        hydrated: vec![None; values.len()],
        active: vec![false; values.len()],
        values,
    };
    hydrator.hydrate(0)
}

#[derive(Default)]
struct Writer {
    /// Whether frozen values are written wrapped in their type.
    marks: bool,
    items: Vec<String>,
    primitives: HashMap<String, i64>,
    /// The index of each frozen value written, by its identity.
    frozen: HashMap<u64, i64>,
    /// The index of each frozen value written, by its token.
    tokens: HashMap<String, i64>,
}

impl Writer {
    fn add(&mut self, node: &Node) -> i64 {
        let literal = match node {
            Node::Undefined => return UNDEFINED,
            Node::Special(index) => return *index,
            Node::Null => "null".to_owned(),
            Node::Bool(value) => value.to_string(),
            Node::Number(text) => text.clone(),
            Node::String(value) => string_literal(value),
            Node::Array(items) => {
                let index = self.reserve();
                let mut out = String::from("[");
                for (position, item) in items.iter().enumerate() {
                    if position > 0 {
                        out.push(',');
                    }
                    let _ = write!(out, "{}", self.add(item));
                }
                out.push(']');
                self.items[index as usize] = out;
                return index;
            }
            Node::Object(entries) => {
                let index = self.reserve();
                let mut out = String::from("{");
                for (position, (key, value)) in entries.iter().enumerate() {
                    if position > 0 {
                        out.push(',');
                    }
                    let _ = write!(out, "{}:{}", string_literal(key), self.add(value));
                }
                out.push('}');
                self.items[index as usize] = out;
                return index;
            }
            Node::Typed(name, value) => {
                let index = self.reserve();
                let out = format!("[{},{}]", string_literal(name), self.add(value));
                self.items[index as usize] = out;
                return index;
            }
            Node::Frozen {
                identity,
                token,
                value,
            } => {
                let known = identity
                    .and_then(|identity| self.frozen.get(&identity))
                    .or_else(|| token.as_ref().and_then(|token| self.tokens.get(token)));
                if let Some(&index) = known {
                    return index;
                }
                if !self.marks {
                    let index = self.add(value);
                    if let Some(identity) = identity {
                        self.frozen.insert(*identity, index);
                    }
                    if let Some(token) = token {
                        self.tokens.insert(token.clone(), index);
                    }
                    return index;
                }
                let index = self.reserve();
                if let Some(identity) = identity {
                    self.frozen.insert(*identity, index);
                }
                if let Some(token) = token {
                    self.tokens.insert(token.clone(), index);
                }
                let mut out = format!("[{},{}", string_literal(FROZEN_TAG), self.add(value));
                if let Some(token) = token {
                    out.push(',');
                    out.push_str(&string_literal(token));
                }
                out.push(']');
                self.items[index as usize] = out;
                return index;
            }
        };
        if let Some(&index) = self.primitives.get(&literal) {
            return index;
        }
        let index = self.reserve();
        self.items[index as usize] = literal.clone();
        self.primitives.insert(literal, index);
        index
    }

    fn reserve(&mut self) -> i64 {
        self.items.push(String::new());
        (self.items.len() - 1) as i64
    }
}

struct Hydrator {
    values: Vec<Json>,
    hydrated: Vec<Option<Node>>,
    active: Vec<bool>,
}

impl Hydrator {
    fn hydrate(&mut self, index: i64) -> Result<Node, Error> {
        if index < 0 {
            return special(index);
        }
        let position = index as usize;
        if position >= self.values.len() {
            return Err(Error::invalid(format!(
                "devalue index {index} out of range"
            )));
        }
        if let Some(node) = &self.hydrated[position] {
            return Ok(node.clone());
        }
        if self.active[position] {
            return Err(Error::invalid("circular devalue reference"));
        }
        self.active[position] = true;
        let raw = std::mem::replace(&mut self.values[position], Json::Null);
        let node = self.build(&raw);
        self.values[position] = raw;
        self.active[position] = false;
        let node = node?;
        self.hydrated[position] = Some(node.clone());
        Ok(node)
    }

    fn reference(&mut self, raw: &Json) -> Result<Node, Error> {
        let index = reference_index(raw)?;
        self.hydrate(index)
    }

    fn build(&mut self, raw: &Json) -> Result<Node, Error> {
        Ok(match raw {
            Json::Null => Node::Null,
            Json::Bool(value) => Node::Bool(*value),
            Json::Number(text) => Node::Number(text.clone()),
            Json::String(value) => Node::String(value.clone()),
            Json::Array(items) => {
                if let Some(Json::String(name)) = items.first() {
                    return self.build_typed(name, &items[1..]);
                }
                if let Some(first) = items.first()
                    && reference_index(first) == Ok(SPARSE)
                {
                    return self.build_sparse(&items[1..]);
                }
                Node::Array(
                    items
                        .iter()
                        .map(|item| self.reference(item))
                        .collect::<Result<_, _>>()?,
                )
            }
            Json::Object(entries) => Node::Object(
                entries
                    .iter()
                    .map(|(key, value)| Ok((key.clone(), self.reference(value)?)))
                    .collect::<Result<_, Error>>()?,
            ),
        })
    }

    fn build_sparse(&mut self, rest: &[Json]) -> Result<Node, Error> {
        let length = rest
            .first()
            .and_then(|raw| reference_index(raw).ok())
            .filter(|length| (0..1 << 24).contains(length))
            .ok_or_else(|| Error::invalid("sparse array length"))?;
        let mut items = vec![Node::Undefined; length as usize];
        for pair in rest[1..].chunks(2) {
            let [at, value] = pair else { break };
            let at = reference_index(at)
                .ok()
                .filter(|at| (0..length).contains(at))
                .ok_or_else(|| Error::invalid("sparse array index"))?;
            items[at as usize] = self.reference(value)?;
        }
        Ok(Node::Array(items))
    }

    /// Builds `["Type", ...]`. Except for devalue's own null-prototype
    /// objects, boxed primitives, Sets and Maps, the second entry is the
    /// reduced value's index, or the value itself when it is not a number.
    fn build_typed(&mut self, name: &str, rest: &[Json]) -> Result<Node, Error> {
        match name {
            "null" => {
                let mut entries = Vec::new();
                for pair in rest.chunks(2) {
                    let [Json::String(key), value] = pair else {
                        return Err(Error::invalid("object key is not a string"));
                    };
                    entries.push((key.clone(), self.reference(value)?));
                }
                return Ok(Node::Object(entries));
            }
            "Object" => {
                let first = rest
                    .first()
                    .ok_or_else(|| Error::invalid("empty boxed value"))?;
                return self.reference(first);
            }
            "Set" if rest.len() != 1 => {
                let items = rest
                    .iter()
                    .map(|item| self.reference(item))
                    .collect::<Result<_, _>>()?;
                return Ok(Node::Typed("Set".into(), Box::new(Node::Array(items))));
            }
            FROZEN_TAG => {
                let value = match rest.first() {
                    Some(raw) => self.reference(raw)?,
                    None => Node::Undefined,
                };
                let token = match rest.get(1) {
                    Some(Json::String(token)) => Some(token.clone()),
                    _ => None,
                };
                return Ok(Node::Frozen {
                    identity: None,
                    token,
                    value: Box::new(value),
                });
            }
            "Map" if rest.len() > 1 => {
                let mut pairs = Vec::new();
                for pair in rest.chunks(2) {
                    let [key, value] = pair else { break };
                    pairs.push(Node::Array(vec![
                        self.reference(key)?,
                        self.reference(value)?,
                    ]));
                }
                return Ok(Node::Typed("Map".into(), Box::new(Node::Array(pairs))));
            }
            _ => {}
        }
        let value = match rest.first() {
            None => Node::Undefined,
            Some(raw @ Json::Number(_)) => self.reference(raw)?,
            Some(Json::String(text)) => Node::String(text.clone()),
            Some(other) => self.build(other)?,
        };
        // devalue's own typed arrays reference an ArrayBuffer.
        let value = match value {
            Node::Typed(inner, value) if inner == "ArrayBuffer" && name != "ArrayBuffer" => *value,
            value => value,
        };
        Ok(Node::Typed(name.to_owned(), Box::new(value)))
    }
}

fn special(index: i64) -> Result<Node, Error> {
    match index {
        UNDEFINED | HOLE => Ok(Node::Undefined),
        NAN | POSITIVE_INFINITY | NEGATIVE_INFINITY | NEGATIVE_ZERO => Ok(Node::Special(index)),
        _ => Err(Error::invalid(format!("devalue index {index}"))),
    }
}

fn reference_index(raw: &Json) -> Result<i64, Error> {
    match raw {
        Json::Number(text) => text
            .parse()
            .map_err(|_| Error::invalid(format!("devalue reference {text}"))),
        _ => Err(Error::invalid("devalue reference is not a number")),
    }
}

/// Writes a number as devalue does.
fn js_number(value: f64) -> String {
    let magnitude = value.abs();
    if magnitude != 0.0 && !(1e-6..1e21).contains(&magnitude) {
        let text = format!("{value:e}");
        return match text.split_once('e') {
            Some((mantissa, exponent)) if !exponent.starts_with('-') => {
                format!("{mantissa}e+{exponent}")
            }
            _ => text,
        };
    }
    format!("{value}")
}

/// Writes a string as devalue does: `JSON.stringify`, with `<`, U+2028 and
/// U+2029 escaped.
pub(crate) fn string_literal(value: &str) -> String {
    let mut out = String::with_capacity(value.len() + 2);
    out.push('"');
    for c in value.chars() {
        match c {
            '"' => out.push_str("\\\""),
            '\\' => out.push_str("\\\\"),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            '\t' => out.push_str("\\t"),
            '\u{8}' => out.push_str("\\b"),
            '\u{c}' => out.push_str("\\f"),
            '<' => out.push_str("\\u003C"),
            '\u{2028}' => out.push_str("\\u2028"),
            '\u{2029}' => out.push_str("\\u2029"),
            c if (c as u32) < 0x20 => {
                let _ = write!(out, "\\u{:04x}", c as u32);
            }
            c => out.push(c),
        }
    }
    out.push('"');
    out
}

/// JSON as devalue text holds it: numbers keep their text and objects
/// their key order.
enum Json {
    Null,
    Bool(bool),
    Number(String),
    String(String),
    Array(Vec<Json>),
    Object(Vec<(String, Json)>),
}

impl Json {
    fn parse(text: &str) -> Result<Json, Error> {
        let mut parser = JsonParser {
            bytes: text.as_bytes(),
            at: 0,
            depth: 0,
        };
        let value = parser.value()?;
        parser.whitespace();
        if parser.at != parser.bytes.len() {
            return Err(parser.error("trailing characters"));
        }
        Ok(value)
    }
}

struct JsonParser<'a> {
    bytes: &'a [u8],
    at: usize,
    depth: usize,
}

impl JsonParser<'_> {
    fn value(&mut self) -> Result<Json, Error> {
        self.whitespace();
        match self.peek() {
            Some(b'n') => self.literal("null", Json::Null),
            Some(b't') => self.literal("true", Json::Bool(true)),
            Some(b'f') => self.literal("false", Json::Bool(false)),
            Some(b'"') => Ok(Json::String(self.string()?)),
            Some(b'[') => {
                self.nest()?;
                self.at += 1;
                let mut items = Vec::new();
                self.whitespace();
                if self.peek() == Some(b']') {
                    self.at += 1;
                } else {
                    loop {
                        items.push(self.value()?);
                        self.whitespace();
                        match self.next() {
                            Some(b',') => continue,
                            Some(b']') => break,
                            _ => return Err(self.error("expected , or ]")),
                        }
                    }
                }
                self.depth -= 1;
                Ok(Json::Array(items))
            }
            Some(b'{') => {
                self.nest()?;
                self.at += 1;
                let mut entries = Vec::new();
                self.whitespace();
                if self.peek() == Some(b'}') {
                    self.at += 1;
                } else {
                    loop {
                        self.whitespace();
                        if self.peek() != Some(b'"') {
                            return Err(self.error("expected a key"));
                        }
                        let key = self.string()?;
                        self.whitespace();
                        if self.next() != Some(b':') {
                            return Err(self.error("expected :"));
                        }
                        entries.push((key, self.value()?));
                        self.whitespace();
                        match self.next() {
                            Some(b',') => continue,
                            Some(b'}') => break,
                            _ => return Err(self.error("expected , or }")),
                        }
                    }
                }
                self.depth -= 1;
                Ok(Json::Object(entries))
            }
            Some(b'-' | b'0'..=b'9') => self.number(),
            _ => Err(self.error("expected a value")),
        }
    }

    fn nest(&mut self) -> Result<(), Error> {
        self.depth += 1;
        if self.depth > 512 {
            return Err(self.error("nested too deeply"));
        }
        Ok(())
    }

    fn literal(&mut self, word: &str, value: Json) -> Result<Json, Error> {
        if self.bytes[self.at..].starts_with(word.as_bytes()) {
            self.at += word.len();
            Ok(value)
        } else {
            Err(self.error("expected a value"))
        }
    }

    fn number(&mut self) -> Result<Json, Error> {
        let start = self.at;
        while let Some(b'-' | b'+' | b'.' | b'e' | b'E' | b'0'..=b'9') = self.peek() {
            self.at += 1;
        }
        let text = std::str::from_utf8(&self.bytes[start..self.at]).unwrap_or_default();
        if text.parse::<f64>().is_err() {
            return Err(self.error("invalid number"));
        }
        Ok(Json::Number(text.to_owned()))
    }

    fn string(&mut self) -> Result<String, Error> {
        self.at += 1;
        let mut out = String::new();
        loop {
            let start = self.at;
            while let Some(byte) = self.peek() {
                if byte == b'"' || byte == b'\\' || byte < 0x20 {
                    break;
                }
                self.at += 1;
            }
            out.push_str(
                std::str::from_utf8(&self.bytes[start..self.at])
                    .map_err(|_| self.error("invalid UTF-8"))?,
            );
            match self.next() {
                Some(b'"') => return Ok(out),
                Some(b'\\') => match self.next() {
                    Some(b'"') => out.push('"'),
                    Some(b'\\') => out.push('\\'),
                    Some(b'/') => out.push('/'),
                    Some(b'b') => out.push('\u{8}'),
                    Some(b'f') => out.push('\u{c}'),
                    Some(b'n') => out.push('\n'),
                    Some(b'r') => out.push('\r'),
                    Some(b't') => out.push('\t'),
                    Some(b'u') => {
                        let unit = self.hex4()?;
                        let c = if (0xD800..0xDC00).contains(&unit) {
                            self.low_surrogate().and_then(|low| {
                                char::from_u32(0x10000 + ((unit - 0xD800) << 10) + (low - 0xDC00))
                            })
                        } else {
                            char::from_u32(unit)
                        };
                        // A lone surrogate, which Rust strings cannot hold.
                        out.push(c.unwrap_or('\u{FFFD}'));
                    }
                    _ => return Err(self.error("invalid escape")),
                },
                _ => return Err(self.error("unterminated string")),
            }
        }
    }

    /// Takes the escape that follows when it is a low surrogate, and leaves
    /// any other to be read on its own.
    fn low_surrogate(&mut self) -> Option<u32> {
        let start = self.at;
        if self.bytes[start..].starts_with(b"\\u") {
            self.at += 2;
            if let Ok(low) = self.hex4()
                && (0xDC00..0xE000).contains(&low)
            {
                return Some(low);
            }
            self.at = start;
        }
        None
    }

    fn hex4(&mut self) -> Result<u32, Error> {
        let digits = self
            .bytes
            .get(self.at..self.at + 4)
            .filter(|digits| digits.iter().all(u8::is_ascii_hexdigit))
            .and_then(|digits| std::str::from_utf8(digits).ok())
            .and_then(|digits| u32::from_str_radix(digits, 16).ok())
            .ok_or_else(|| self.error("invalid \\u escape"))?;
        self.at += 4;
        Ok(digits)
    }

    fn whitespace(&mut self) {
        while let Some(b' ' | b'\n' | b'\r' | b'\t') = self.peek() {
            self.at += 1;
        }
    }

    fn peek(&self) -> Option<u8> {
        self.bytes.get(self.at).copied()
    }

    fn next(&mut self) -> Option<u8> {
        let byte = self.peek();
        self.at += 1;
        byte
    }

    fn error(&self, message: &str) -> Error {
        Error::invalid(format!("{message} at byte {}", self.at))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn numbers_are_written_as_javascript_writes_them() {
        assert_eq!(js_number(3.0), "3");
        assert_eq!(js_number(0.5), "0.5");
        assert_eq!(js_number(1e21), "1e+21");
        assert_eq!(js_number(1.5e-7), "1.5e-7");
        assert_eq!(js_number(123456789.0), "123456789");
    }

    #[test]
    fn equal_primitives_share_an_index() {
        let node = Node::Array(vec![
            Node::String("a".into()),
            Node::String("a".into()),
            Node::Undefined,
        ]);
        assert_eq!(write(&node), r#"[[1,1,-1],"a"]"#);
        assert_eq!(parse(&write(&node)).unwrap(), node);
    }

    #[test]
    fn devalue_own_forms_parse() {
        let node = parse(r#"[["Map",1,2],"k",["Set",3],5]"#).unwrap();
        assert_eq!(
            node,
            Node::Typed(
                "Map".into(),
                Box::new(Node::Array(vec![Node::Array(vec![
                    Node::String("k".into()),
                    Node::Typed("Set".into(), Box::new(Node::Number("5".into()))),
                ])]))
            )
        );
        assert_eq!(parse("-1").unwrap(), Node::Undefined);
        assert!(parse("[[0]]").is_err());
    }

    /// Escapes pair up as `JSON.parse` pairs them; each lone surrogate reads
    /// as U+FFFD, and the escape after it on its own.
    #[test]
    fn surrogate_escapes_pair_as_json_parse_pairs_them() {
        for (escaped, read) in [
            (r"\ud83d\ude00", "\u{1F600}"),
            (r"\ud800\udc00", "\u{10000}"),
            (r"\udbff\udfff", "\u{10FFFF}"),
            (r"\ud800", "\u{FFFD}"),
            (r"\udc00", "\u{FFFD}"),
            (r"\ud800A", "\u{FFFD}A"),
            (r"\ud800\n", "\u{FFFD}\n"),
            (r"\ud800\u0041", "\u{FFFD}A"),
            (r"\ud800\ue000", "\u{FFFD}\u{E000}"),
            (r"\ud800\ud83d\ude00", "\u{FFFD}\u{1F600}"),
            (r"\ude00\ud83d", "\u{FFFD}\u{FFFD}"),
        ] {
            let node = parse(&format!("[\"{escaped}\"]")).unwrap();
            assert_eq!(node, Node::String(read.into()), "{escaped}");
        }
        for malformed in [r"\ud800\u00", r"\u+041", r"\ud800\u+c00"] {
            assert!(parse(&format!("[\"{malformed}\"]")).is_err(), "{malformed}");
        }
    }
}
