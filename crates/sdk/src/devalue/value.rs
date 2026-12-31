//! [`Value`], any value devalue holds, reduced types included.

use std::cell::RefCell;
use std::fmt;

use serde::de::{self, Deserialize, Deserializer, MapAccess, SeqAccess, Visitor};
use serde::ser::{Serialize, SerializeMap, SerializeSeq, Serializer};

use super::Error;
use super::node::{self, Node};

/// Any value devalue holds: primitives, arrays and objects,
/// and reduced types such as a `Date`, an `Error` or a class instance,
/// with their type.
///
/// A `Value` reads whatever a workflow or step wrote, keeping
/// each reduced value's type, and writes back exactly what it holds. A
/// Map is [`Value::Typed`] `"Map"` of an array of `[key, value]` arrays,
/// a Set `"Set"` of an array, a BigInt `"BigInt"` of its digits, and
/// typed arrays the base64 of their bytes, as the Workflow SDK reduces
/// them. Use it for values a typed field cannot describe, or to inspect a
/// payload; [`to_value`] and [`from_value`] convert typed values.
#[derive(Clone, Debug, Default, PartialEq)]
pub enum Value {
    /// `undefined`.
    #[default]
    Undefined,
    /// `null`.
    Null,
    /// A boolean.
    Bool(bool),
    /// A number, `NaN`, the infinities and `-0` included.
    Number(f64),
    /// A string.
    String(String),
    /// An array.
    Array(Vec<Value>),
    /// A plain object, its keys in order.
    Object(Vec<(String, Value)>),
    /// A reduced value: its type, such as `"Date"` or `"Instance"`, and
    /// the value it was reduced to.
    Typed(String, Box<Value>),
}

impl Value {
    /// Returns a reduced value of a type.
    pub fn typed(tag: impl Into<String>, value: Value) -> Value {
        Value::Typed(tag.into(), Box::new(value))
    }

    /// Returns the string the value holds.
    pub fn as_str(&self) -> Option<&str> {
        match self {
            Value::String(text) => Some(text),
            _ => None,
        }
    }

    /// Returns the number the value holds.
    pub fn as_f64(&self) -> Option<f64> {
        match self {
            Value::Number(value) => Some(*value),
            _ => None,
        }
    }

    /// Returns the boolean the value holds.
    pub fn as_bool(&self) -> Option<bool> {
        match self {
            Value::Bool(value) => Some(*value),
            _ => None,
        }
    }

    /// Returns the items of an array.
    pub fn as_array(&self) -> Option<&[Value]> {
        match self {
            Value::Array(items) => Some(items),
            _ => None,
        }
    }

    /// Returns the entries of a plain object.
    pub fn as_object(&self) -> Option<&[(String, Value)]> {
        match self {
            Value::Object(entries) => Some(entries),
            _ => None,
        }
    }

    /// Returns a reduced value's type and the value it was reduced to.
    pub fn as_typed(&self) -> Option<(&str, &Value)> {
        match self {
            Value::Typed(tag, value) => Some((tag, value)),
            _ => None,
        }
    }

    /// Returns the value of a plain object's key, or of the object a
    /// reduced value holds, such as an Error's.
    pub fn get(&self, key: &str) -> Option<&Value> {
        match self {
            Value::Object(entries) => entries
                .iter()
                .find(|(name, _)| name == key)
                .map(|(_, value)| value),
            Value::Typed(_, value) => value.get(key),
            _ => None,
        }
    }

    /// Reports whether the value is undefined or null.
    pub fn is_nullish(&self) -> bool {
        matches!(self, Value::Undefined | Value::Null)
    }

    /// Reads a node as its devalue text would be read, which is written and
    /// parsed only for a node that reads as another one.
    fn from_whole_node(node: Node) -> Result<Value, Error> {
        if node.reads_as_written() {
            return Ok(Value::from_node(node));
        }
        node::parse(&node::write_plain(&node)).map(Value::from_node)
    }

    pub(crate) fn from_node(node: Node) -> Value {
        match node {
            Node::Undefined => Value::Undefined,
            Node::Null => Value::Null,
            Node::Bool(value) => Value::Bool(value),
            node @ (Node::Number(_) | Node::Special(_)) => {
                Value::Number(node.float().unwrap_or(f64::NAN))
            }
            Node::String(text) => Value::String(text),
            Node::Array(items) => Value::Array(items.into_iter().map(Value::from_node).collect()),
            Node::Object(entries) => Value::Object(
                entries
                    .into_iter()
                    .map(|(key, value)| (key, Value::from_node(value)))
                    .collect(),
            ),
            Node::Typed(tag, value) => Value::Typed(tag, Box::new(Value::from_node(*value))),
            Node::Frozen { value, .. } => Value::from_node(*value),
        }
    }

    pub(crate) fn into_node(self) -> Node {
        match self {
            Value::Undefined => Node::Undefined,
            Value::Null => Node::Null,
            Value::Bool(value) => Node::Bool(value),
            Value::Number(value) => Node::from_float(value),
            Value::String(text) => Node::String(text),
            Value::Array(items) => Node::Array(items.into_iter().map(Value::into_node).collect()),
            Value::Object(entries) => Node::Object(
                entries
                    .into_iter()
                    .map(|(key, value)| (key, value.into_node()))
                    .collect(),
            ),
            Value::Typed(tag, value) => Node::Typed(tag, Box::new(value.into_node())),
        }
    }
}

impl fmt::Display for Value {
    /// Writes the value as devalue text.
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&node::write(&self.clone().into_node()))
    }
}

impl From<bool> for Value {
    fn from(value: bool) -> Self {
        Value::Bool(value)
    }
}

impl From<f64> for Value {
    fn from(value: f64) -> Self {
        Value::Number(value)
    }
}

impl From<i32> for Value {
    fn from(value: i32) -> Self {
        Value::Number(value.into())
    }
}

impl From<u32> for Value {
    fn from(value: u32) -> Self {
        Value::Number(value.into())
    }
}

impl From<&str> for Value {
    fn from(value: &str) -> Self {
        Value::String(value.to_owned())
    }
}

impl From<String> for Value {
    fn from(value: String) -> Self {
        Value::String(value)
    }
}

impl From<Vec<Value>> for Value {
    fn from(items: Vec<Value>) -> Self {
        Value::Array(items)
    }
}

impl<T: Into<Value>> From<Option<T>> for Value {
    fn from(value: Option<T>) -> Self {
        value.map_or(Value::Null, Into::into)
    }
}

/// Converts a value to a [`Value`], as it would be serialized.
pub fn to_value<T: ?Sized + Serialize>(value: &T) -> Result<Value, Error> {
    Ok(Value::from_node(super::to_node(value)?))
}

/// Converts a [`Value`] to a typed value, as it would be deserialized.
pub fn from_value<T: serde::de::DeserializeOwned>(value: Value) -> Result<T, Error> {
    super::from_node(value.into_node())
}

impl Serialize for Value {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        match self {
            Value::Undefined => super::Undefined.serialize(serializer),
            Value::Null => serializer.serialize_none(),
            Value::Bool(value) => serializer.serialize_bool(*value),
            Value::Number(value) => serializer.serialize_f64(*value),
            Value::String(text) => serializer.serialize_str(text),
            Value::Array(items) => {
                let mut seq = serializer.serialize_seq(Some(items.len()))?;
                for item in items {
                    seq.serialize_element(item)?;
                }
                seq.end()
            }
            Value::Object(entries) => {
                let mut map = serializer.serialize_map(Some(entries.len()))?;
                for (key, value) in entries {
                    map.serialize_entry(key, value)?;
                }
                map.end()
            }
            Value::Typed(tag, value) => {
                serializer.serialize_newtype_struct(super::TYPED_TOKEN, &(tag, value))
            }
        }
    }
}

impl<'de> Deserialize<'de> for Value {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        deserializer.deserialize_newtype_struct(super::VALUE_TOKEN, ValueVisitor)
    }
}

struct ValueVisitor;

impl<'de> Visitor<'de> for ValueVisitor {
    type Value = Value;

    fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("any value")
    }

    fn visit_bool<E>(self, value: bool) -> Result<Value, E> {
        Ok(Value::Bool(value))
    }

    fn visit_i64<E>(self, value: i64) -> Result<Value, E> {
        Ok(Value::Number(value as f64))
    }

    fn visit_u64<E>(self, value: u64) -> Result<Value, E> {
        Ok(Value::Number(value as f64))
    }

    fn visit_i128<E>(self, value: i128) -> Result<Value, E> {
        Ok(Value::typed("BigInt", Value::String(value.to_string())))
    }

    fn visit_u128<E>(self, value: u128) -> Result<Value, E> {
        Ok(Value::typed("BigInt", Value::String(value.to_string())))
    }

    fn visit_f64<E>(self, value: f64) -> Result<Value, E> {
        Ok(Value::Number(value))
    }

    fn visit_str<E>(self, value: &str) -> Result<Value, E> {
        Ok(Value::String(value.to_owned()))
    }

    fn visit_string<E>(self, value: String) -> Result<Value, E> {
        Ok(Value::String(value))
    }

    fn visit_bytes<E>(self, value: &[u8]) -> Result<Value, E> {
        Ok(Value::typed(
            "Uint8Array",
            Value::String(super::ser::encode_base64(value)),
        ))
    }

    // devalue hands a Value its node whole, so only other formats get
    // here, where unit is their null.
    fn visit_unit<E>(self) -> Result<Value, E> {
        Ok(Value::Null)
    }

    fn visit_none<E>(self) -> Result<Value, E> {
        Ok(Value::Null)
    }

    fn visit_some<D: Deserializer<'de>>(self, deserializer: D) -> Result<Value, D::Error> {
        Value::deserialize(deserializer)
    }

    fn visit_newtype_struct<D: Deserializer<'de>>(
        self,
        deserializer: D,
    ) -> Result<Value, D::Error> {
        deserializer.deserialize_any(self)
    }

    fn visit_seq<A: SeqAccess<'de>>(self, mut seq: A) -> Result<Value, A::Error> {
        let mut items = Vec::with_capacity(seq.size_hint().unwrap_or(0));
        while let Some(item) = seq.next_element()? {
            items.push(item);
        }
        Ok(Value::Array(items))
    }

    fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<Value, A::Error> {
        let mut entries = Vec::new();
        let mut first = true;
        while let Some(key) = map.next_key::<String>()? {
            if first && key == super::VALUE_TOKEN {
                let Handed(node) = map.next_value()?;
                return Value::from_whole_node(node).map_err(de::Error::custom);
            }
            first = false;
            entries.push((key, map.next_value()?));
        }
        Ok(Value::Object(entries))
    }
}

thread_local! {
    /// The node the devalue deserializer hands a [`Value`], since serde has
    /// no call that carries one.
    static HANDED: RefCell<Option<Node>> = const { RefCell::new(None) };
}

/// Hands a node to the [`Handed`] that `read` deserializes.
pub(super) fn hand<T>(node: Node, read: impl FnOnce() -> T) -> T {
    HANDED.with(|handed| *handed.borrow_mut() = Some(node));
    let value = read();
    HANDED.with(|handed| handed.borrow_mut().take());
    value
}

/// The node [`hand`] was given.
struct Handed(Node);

impl<'de> Deserialize<'de> for Handed {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        if let Some(node) = HANDED.with(|handed| handed.borrow_mut().take()) {
            return Ok(Handed(node));
        }
        // Another format's map with the token as its key holds devalue text.
        let text = String::deserialize(deserializer)?;
        node::parse(&text).map(Handed).map_err(de::Error::custom)
    }
}
