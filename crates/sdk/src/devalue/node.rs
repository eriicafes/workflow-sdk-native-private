//! devalue's flat format, parsed into a tree of [`Node`]s and written back.

use std::borrow::Cow;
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

    /// Whether writing the node with [`write_plain`] and parsing it gives the
    /// same node. It doesn't with a frozen value, an ArrayBuffer under another
    /// type, or a type that devalue reads as something else.
    pub(crate) fn reads_as_written(&self) -> bool {
        match self {
            Node::Array(items) => items.iter().all(Node::reads_as_written),
            Node::Object(entries) => entries.iter().all(|(_, value)| value.reads_as_written()),
            Node::Typed(name, value) => {
                !matches!(name.as_str(), "null" | "Object" | FROZEN_TAG)
                    && !matches!(value.as_ref(), Node::Typed(inner, _) if inner == "ArrayBuffer")
                    && value.reads_as_written()
            }
            Node::Frozen { .. } => false,
            _ => true,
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
    let uses = uses(&values);
    Hydrator::new(values, uses).hydrate(0)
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

/// Builds the tree of devalue's items. An item's last use takes its node,
/// and an earlier one copies it, so a value used once is never copied.
struct Hydrator<'a> {
    slots: Vec<Slot<'a>>,
    /// The uses of each item still to come, or more.
    uses: Vec<usize>,
}

/// An item of the text: as it was read, while its node is built, and built,
/// until its last use takes the node.
enum Slot<'a> {
    Raw(Json<'a>),
    Building,
    Built(Node),
}

impl<'a> Hydrator<'a> {
    fn new(values: Vec<Json<'a>>, uses: Vec<usize>) -> Self {
        Hydrator {
            slots: values.into_iter().map(Slot::Raw).collect(),
            uses,
        }
    }

    fn hydrate(&mut self, index: i64) -> Result<Node, Error> {
        if index < 0 {
            return special(index);
        }
        let position = index as usize;
        if position >= self.slots.len() {
            return Err(Error::invalid(format!(
                "devalue index {index} out of range"
            )));
        }
        let node = match std::mem::replace(&mut self.slots[position], Slot::Building) {
            Slot::Raw(raw) => self.build(&raw)?,
            Slot::Built(node) => node,
            Slot::Building => return Err(Error::invalid("circular devalue reference")),
        };
        self.uses[position] = self.uses[position].saturating_sub(1);
        if self.uses[position] > 0 {
            self.slots[position] = Slot::Built(node.clone());
        }
        Ok(node)
    }

    fn reference(&mut self, raw: &Json<'_>) -> Result<Node, Error> {
        let index = reference_index(raw)?;
        self.hydrate(index)
    }

    fn build(&mut self, raw: &Json<'_>) -> Result<Node, Error> {
        Ok(match raw {
            Json::Null => Node::Null,
            Json::Bool(value) => Node::Bool(*value),
            Json::Number(text) => Node::Number((*text).to_owned()),
            Json::String(value) => Node::String(value.to_string()),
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
                    .map(|(key, value)| Ok((key.to_string(), self.reference(value)?)))
                    .collect::<Result<_, Error>>()?,
            ),
        })
    }

    fn build_sparse(&mut self, rest: &[Json<'_>]) -> Result<Node, Error> {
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
    fn build_typed(&mut self, name: &str, rest: &[Json<'_>]) -> Result<Node, Error> {
        match name {
            "null" => {
                let mut entries = Vec::new();
                for pair in rest.chunks(2) {
                    let [Json::String(key), value] = pair else {
                        return Err(Error::invalid("object key is not a string"));
                    };
                    entries.push((key.to_string(), self.reference(value)?));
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
                    Some(Json::String(token)) => Some(token.to_string()),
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
            Some(Json::String(text)) => Node::String(text.to_string()),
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

/// Counts the uses of each item: the numbers in the others that are its
/// index. Some are not references, such as a typed array's offset, so an item
/// can have fewer uses than its count, and never more.
fn uses(values: &[Json<'_>]) -> Vec<usize> {
    fn count(value: &Json<'_>, uses: &mut [usize]) {
        match value {
            Json::Number(_) => {
                if let Ok(index) = reference_index(value)
                    && let Ok(position) = usize::try_from(index)
                    && let Some(uses) = uses.get_mut(position)
                {
                    *uses += 1;
                }
            }
            Json::Array(items) => items.iter().for_each(|item| count(item, uses)),
            Json::Object(entries) => entries.iter().for_each(|(_, item)| count(item, uses)),
            Json::Null | Json::Bool(_) | Json::String(_) => {}
        }
    }
    let mut uses = vec![0; values.len()];
    for value in values {
        // A number that is an item itself is a value.
        if !matches!(value, Json::Number(_)) {
            count(value, &mut uses);
        }
    }
    uses
}

fn special(index: i64) -> Result<Node, Error> {
    match index {
        UNDEFINED | HOLE => Ok(Node::Undefined),
        NAN | POSITIVE_INFINITY | NEGATIVE_INFINITY | NEGATIVE_ZERO => Ok(Node::Special(index)),
        _ => Err(Error::invalid(format!("devalue index {index}"))),
    }
}

fn reference_index(raw: &Json<'_>) -> Result<i64, Error> {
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
/// their key order. Text without escapes is borrowed.
enum Json<'a> {
    Null,
    Bool(bool),
    Number(&'a str),
    String(Cow<'a, str>),
    Array(Vec<Json<'a>>),
    Object(Vec<(Cow<'a, str>, Json<'a>)>),
}

impl<'a> Json<'a> {
    fn parse(text: &'a str) -> Result<Json<'a>, Error> {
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

impl<'a> JsonParser<'a> {
    fn value(&mut self) -> Result<Json<'a>, Error> {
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

    fn literal(&mut self, word: &str, value: Json<'a>) -> Result<Json<'a>, Error> {
        if self.bytes[self.at..].starts_with(word.as_bytes()) {
            self.at += word.len();
            Ok(value)
        } else {
            Err(self.error("expected a value"))
        }
    }

    fn number(&mut self) -> Result<Json<'a>, Error> {
        let start = self.at;
        while let Some(b'-' | b'+' | b'.' | b'e' | b'E' | b'0'..=b'9') = self.peek() {
            self.at += 1;
        }
        let text = std::str::from_utf8(&self.bytes[start..self.at]).unwrap_or_default();
        if text.parse::<f64>().is_err() {
            return Err(self.error("invalid number"));
        }
        Ok(Json::Number(text))
    }

    fn string(&mut self) -> Result<Cow<'a, str>, Error> {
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
            let text = std::str::from_utf8(&self.bytes[start..self.at])
                .map_err(|_| self.error("invalid UTF-8"))?;
            // Every escape adds a character, so none came before this text.
            if out.is_empty() && self.peek() == Some(b'"') {
                self.at += 1;
                return Ok(Cow::Borrowed(text));
            }
            out.push_str(text);
            match self.next() {
                Some(b'"') => return Ok(Cow::Owned(out)),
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
                            if self.bytes[self.at..].starts_with(b"\\u") {
                                self.at += 2;
                                let low = self.hex4()?;
                                char::from_u32(
                                    0x10000 + ((unit - 0xD800) << 10) + (low.wrapping_sub(0xDC00)),
                                )
                            } else {
                                None
                            }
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

    fn hex4(&mut self) -> Result<u32, Error> {
        let digits = self
            .bytes
            .get(self.at..self.at + 4)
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

    #[test]
    fn a_recurring_item_reads_whole_in_each_place() {
        let shared = Node::Object(vec![(
            "k".into(),
            Node::Array(vec![
                Node::String("a\nb".into()),
                Node::Special(NEGATIVE_ZERO),
            ]),
        )]);
        assert_eq!(
            parse(r#"[[1,1,4,2],{"k":2},[3,-6],"a\nb",["Set",5],[1]]"#).unwrap(),
            Node::Array(vec![
                shared.clone(),
                shared.clone(),
                Node::Typed("Set".into(), Box::new(Node::Array(vec![shared.clone()]))),
                Node::Array(vec![
                    Node::String("a\nb".into()),
                    Node::Special(NEGATIVE_ZERO),
                ]),
            ])
        );
        // The numbers of a typed array and a sparse array count as uses of
        // the items they are the indexes of.
        assert_eq!(
            parse(
                r#"[[1,3,3],["Uint8Array",2,1,3],["ArrayBuffer","AQID"],[-7,4,3,4],["Date","d"]]"#
            )
            .unwrap(),
            Node::Array(vec![
                Node::Typed("Uint8Array".into(), Box::new(Node::String("AQID".into()))),
                sparse(
                    4,
                    3,
                    Node::Typed("Date".into(), Box::new(Node::String("d".into())))
                ),
                sparse(
                    4,
                    3,
                    Node::Typed("Date".into(), Box::new(Node::String("d".into())))
                ),
            ])
        );
    }

    #[test]
    fn malformed_references_are_refused() {
        for (text, message) in [
            ("[[1],[0]]", "circular devalue reference"),
            ("[[1],[-0]]", "circular devalue reference"),
            ("[[1,1],[2],[1]]", "circular devalue reference"),
            (r#"[["Custom",0]]"#, "circular devalue reference"),
            (r#"[["Object",0]]"#, "circular devalue reference"),
            ("[[1,1,2],3]", "devalue index 2 out of range"),
            ("[[-8]]", "devalue index -8"),
            ("[[1.5]]", "devalue reference 1.5"),
            (r#"[{"a":"b"}]"#, "devalue reference is not a number"),
            ("[[-7,2,2,1],3]", "sparse array index"),
            ("[[-7,-1]]", "sparse array length"),
            (r#"[["null",1],2]"#, "object key is not a string"),
            (r#"["a\x"]"#, "invalid escape at byte 5"),
            (r#"["a"#, "unterminated string at byte 4"),
        ] {
            assert_eq!(parse(text), Err(Error::invalid(message)), "{text}");
        }
    }

    #[test]
    fn items_read_the_same_moved_or_copied() {
        let mut read = 0;
        for seed in 0..5_000 {
            let text = random_text(seed);
            let Ok(Json::Array(values)) = Json::parse(&text) else {
                panic!("{text} is not an array");
            };
            // A use never the last copies the node each time.
            let uses = vec![usize::MAX; values.len()];
            let copied = Hydrator::new(values, uses).hydrate(0);
            assert_eq!(parse(&text), copied, "{text}");
            read += usize::from(copied.is_ok());
        }
        assert!((2_000..5_000).contains(&read), "{read} texts read");
    }

    #[test]
    fn a_value_reads_a_node_as_its_text() {
        let mut texts: Vec<String> = (0..5_000).map(random_text).collect();
        texts.extend(
            [
                // One token is one object, the first that is written.
                r#"[[1,2],["Frozen",3,"t"],["Frozen",4,"t"],"a","b"]"#,
                // Its text shows the buffer that the frozen value held.
                r#"[["Uint8Array",1],["Frozen",2],["ArrayBuffer","AQ=="]]"#,
                r#"[["X",1],["ArrayBuffer",2],["ArrayBuffer","AQ=="]]"#,
            ]
            .map(String::from),
        );
        for text in texts {
            if let Ok(node) = parse(&text) {
                assert_value_reads_as_text(node);
            }
        }
        for tag in [
            "Object",
            "null",
            FROZEN_TAG,
            "Set",
            "Map",
            "ArrayBuffer",
            "X",
        ] {
            for inner in ["Object", "null", FROZEN_TAG, "ArrayBuffer", "Y"] {
                let node = |tag: &str, value| Node::Typed(tag.into(), Box::new(value));
                assert_value_reads_as_text(node(tag, Node::Array(vec![Node::Null])));
                assert_value_reads_as_text(node(tag, node(inner, Node::String("AQ==".into()))));
                assert_value_reads_as_text(node(tag, node("Object", node(inner, Node::Null))));
            }
        }
    }

    /// Asserts that a `Value` reads the node as the devalue text it writes.
    fn assert_value_reads_as_text(node: Node) {
        use crate::devalue::{Value, from_node};
        let text = write_plain(&node);
        let expected = parse(&text).map(Value::from_node);
        // NaN isn't equal to itself, so the values compare as text.
        assert_eq!(
            format!("{:?}", from_node::<Value>(node)),
            format!("{expected:?}"),
            "{text}"
        );
    }

    /// Writes devalue text of a few items that refer to each other, mostly to
    /// later ones, now and then in a cycle or out of range.
    fn random_text(seed: u64) -> String {
        let mut state = seed;
        let mut next = |below: usize| {
            // SplitMix64.
            state = state.wrapping_add(0x9E37_79B9_7F4A_7C15);
            let mut z = state;
            z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
            z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
            (z ^ (z >> 31)) as usize % below
        };
        let length = 1 + next(12);
        let mut items = Vec::new();
        for index in 0..length {
            let later = length - index - 1;
            let mut refs = [0i64; 3].map(|_| match next(40) {
                0 => next(length + 1) as i64,
                1..=4 => -1 - next(6) as i64,
                _ if later == 0 => UNDEFINED,
                _ => (index + 1 + next(later.min(4))) as i64,
            });
            // A sparse array starts with its own marker.
            refs[0] = refs[0].max(NEGATIVE_ZERO);
            let [a, b, c] = refs;
            items.push(match next(if later == 0 { 4 } else { 18 }) {
                0 => "\"plain\"".into(),
                1 => r#""a\u003C\n\ud83d\ude00""#.into(),
                2 => "\"AQID\"".into(),
                3 => next(length).to_string(),
                4..=6 => format!("[{a},{b},{c}]"),
                7 | 8 => format!(r#"{{"a":{a},"b\t":{b},"a":{c}}}"#),
                9 => format!("[-7,{length},{index},{a}]"),
                10 => format!(r#"["Map",{a},{b}]"#),
                11 => format!(r#"["Set",{a},{b},{c}]"#),
                12 => format!(r#"["null","a",{a}]"#),
                13 => format!(r#"["Frozen",{a},"token {}"]"#, next(2)),
                14 => format!(r#"["ArrayBuffer",{a}]"#),
                15 => format!(r#"["Uint8Array",{a},{index},2]"#),
                16 => format!(r#"["Custom",{{"in":{a},"list":{b}}}]"#),
                _ => format!(r#"["Object",{a}]"#),
            });
        }
        format!("[{}]", items.join(","))
    }

    /// An array of undefined but for one item.
    fn sparse(length: usize, at: usize, item: Node) -> Node {
        let mut items = vec![Node::Undefined; length];
        items[at] = item;
        Node::Array(items)
    }
}
