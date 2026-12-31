//! A serde deserializer from devalue nodes.

use base64::Engine;
use serde::de::{self, DeserializeSeed, IntoDeserializer, Visitor};

use super::Error;
use super::node::Node;

impl<'de> de::Deserializer<'de> for Node {
    type Error = Error;

    fn deserialize_any<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, Error> {
        match self {
            Node::Frozen { value, .. } => value.deserialize_any(visitor),
            Node::Undefined => visitor.visit_unit(),
            Node::Null => visitor.visit_none(),
            Node::Bool(value) => visitor.visit_bool(value),
            Node::Number(text) => {
                if let Ok(value) = text.parse::<u64>() {
                    visitor.visit_u64(value)
                } else if let Ok(value) = text.parse::<i64>() {
                    visitor.visit_i64(value)
                } else {
                    visitor.visit_f64(text.parse().map_err(|_| invalid_number(&text))?)
                }
            }
            node @ Node::Special(_) => visitor.visit_f64(node.float().unwrap_or(f64::NAN)),
            Node::String(value) => visitor.visit_string(value),
            Node::Array(items) => visitor.visit_seq(SeqAccess::new(items, None)),
            Node::Object(entries) => visitor.visit_map(MapAccess::object(entries)),
            Node::Typed(name, value) => match (name.as_str(), *value) {
                ("BigInt", Node::String(digits)) => {
                    if let Ok(value) = digits.parse::<u64>() {
                        visitor.visit_u64(value)
                    } else if let Ok(value) = digits.parse::<i64>() {
                        visitor.visit_i64(value)
                    } else if let Ok(value) = digits.parse::<i128>() {
                        visitor.visit_i128(value)
                    } else {
                        visitor.visit_string(digits)
                    }
                }
                (
                    "Uint8Array" | "ArrayBuffer" | "Uint8ClampedArray" | "Int8Array",
                    Node::String(text),
                ) => visitor.visit_byte_buf(decode_base64(&text)?),
                ("Map", Node::Array(pairs)) => visitor.visit_map(MapAccess::pairs(pairs)?),
                ("Set", Node::Array(items)) => visitor.visit_seq(SeqAccess::new(items, None)),
                (_, value) => value.deserialize_any(visitor),
            },
        }
    }

    fn deserialize_bool<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, Error> {
        if let Node::Frozen { value, .. } = self {
            return value.deserialize_bool(visitor);
        }
        match self {
            Node::Bool(value) => visitor.visit_bool(value),
            other => Err(mismatch(&other, "a boolean")),
        }
    }

    fn deserialize_i8<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, Error> {
        if let Node::Frozen { value, .. } = self {
            return value.deserialize_i8(visitor);
        }
        visitor.visit_i64(self.integer()?)
    }

    fn deserialize_i16<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, Error> {
        if let Node::Frozen { value, .. } = self {
            return value.deserialize_i16(visitor);
        }
        visitor.visit_i64(self.integer()?)
    }

    fn deserialize_i32<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, Error> {
        if let Node::Frozen { value, .. } = self {
            return value.deserialize_i32(visitor);
        }
        visitor.visit_i64(self.integer()?)
    }

    fn deserialize_i64<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, Error> {
        if let Node::Frozen { value, .. } = self {
            return value.deserialize_i64(visitor);
        }
        visitor.visit_i64(self.integer()?)
    }

    fn deserialize_i128<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, Error> {
        if let Node::Frozen { value, .. } = self {
            return value.deserialize_i128(visitor);
        }
        visitor.visit_i128(self.integer()?)
    }

    fn deserialize_u8<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, Error> {
        if let Node::Frozen { value, .. } = self {
            return value.deserialize_u8(visitor);
        }
        visitor.visit_u64(self.integer()?)
    }

    fn deserialize_u16<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, Error> {
        if let Node::Frozen { value, .. } = self {
            return value.deserialize_u16(visitor);
        }
        visitor.visit_u64(self.integer()?)
    }

    fn deserialize_u32<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, Error> {
        if let Node::Frozen { value, .. } = self {
            return value.deserialize_u32(visitor);
        }
        visitor.visit_u64(self.integer()?)
    }

    fn deserialize_u64<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, Error> {
        if let Node::Frozen { value, .. } = self {
            return value.deserialize_u64(visitor);
        }
        visitor.visit_u64(self.integer()?)
    }

    fn deserialize_u128<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, Error> {
        if let Node::Frozen { value, .. } = self {
            return value.deserialize_u128(visitor);
        }
        visitor.visit_u128(self.integer()?)
    }

    fn deserialize_f32<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, Error> {
        if let Node::Frozen { value, .. } = self {
            return value.deserialize_f32(visitor);
        }
        self.deserialize_f64(visitor)
    }

    fn deserialize_f64<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, Error> {
        if let Node::Frozen { value, .. } = self {
            return value.deserialize_f64(visitor);
        }
        match self.float() {
            Some(value) => visitor.visit_f64(value),
            None => Err(mismatch(&self, "a number")),
        }
    }

    fn deserialize_char<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, Error> {
        if let Node::Frozen { value, .. } = self {
            return value.deserialize_char(visitor);
        }
        self.deserialize_string(visitor)
    }

    fn deserialize_str<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, Error> {
        if let Node::Frozen { value, .. } = self {
            return value.deserialize_str(visitor);
        }
        self.deserialize_string(visitor)
    }

    fn deserialize_string<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, Error> {
        if let Node::Frozen { value, .. } = self {
            return value.deserialize_string(visitor);
        }
        match self {
            Node::String(value) => visitor.visit_string(value),
            // A Date, URL or BigInt reads as its text.
            Node::Typed(_, value) if matches!(*value, Node::String(_)) => {
                value.deserialize_string(visitor)
            }
            other => Err(mismatch(&other, "a string")),
        }
    }

    fn deserialize_bytes<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, Error> {
        if let Node::Frozen { value, .. } = self {
            return value.deserialize_bytes(visitor);
        }
        self.deserialize_byte_buf(visitor)
    }

    fn deserialize_byte_buf<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, Error> {
        if let Node::Frozen { value, .. } = self {
            return value.deserialize_byte_buf(visitor);
        }
        match self {
            Node::Typed(_, value) if matches!(*value, Node::String(_)) => {
                let Node::String(text) = *value else {
                    unreachable!("matched a string")
                };
                visitor.visit_byte_buf(decode_base64(&text)?)
            }
            Node::String(text) => visitor.visit_byte_buf(decode_base64(&text)?),
            Node::Array(items) => visitor.visit_seq(SeqAccess::new(items, None)),
            other => Err(mismatch(&other, "bytes")),
        }
    }

    fn deserialize_option<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, Error> {
        if let Node::Frozen { value, .. } = self {
            return value.deserialize_option(visitor);
        }
        match self {
            Node::Null | Node::Undefined => visitor.visit_none(),
            other => visitor.visit_some(other),
        }
    }

    fn deserialize_unit<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, Error> {
        if let Node::Frozen { value, .. } = self {
            return value.deserialize_unit(visitor);
        }
        match self {
            Node::Null | Node::Undefined => visitor.visit_unit(),
            // An empty argument list decodes as `()`, as a zero-element
            // tuple would.
            Node::Array(items) if items.is_empty() => visitor.visit_unit(),
            other => Err(mismatch(&other, "undefined")),
        }
    }

    fn deserialize_unit_struct<V: Visitor<'de>>(
        self,
        _name: &'static str,
        visitor: V,
    ) -> Result<V::Value, Error> {
        if let Node::Frozen { value, .. } = self {
            return value.deserialize_unit_struct(_name, visitor);
        }
        self.deserialize_unit(visitor)
    }

    fn deserialize_newtype_struct<V: Visitor<'de>>(
        self,
        name: &'static str,
        visitor: V,
    ) -> Result<V::Value, Error> {
        if let Node::Frozen { token, value, .. } = self {
            if name == super::FROZEN_TOKEN {
                super::frozen::set_reading(token);
                return visitor.visit_newtype_struct(*value);
            }
            return value.deserialize_newtype_struct(name, visitor);
        }
        if name == super::RAW_TOKEN {
            return visitor.visit_string(super::node::write_plain(&self));
        }
        if name == super::VALUE_TOKEN {
            // A `Value` reads the node whole.
            return visitor.visit_map(WholeAccess(Some(self)));
        }
        let Some(tag) = name.strip_prefix(super::TYPED_PREFIX) else {
            return visitor.visit_newtype_struct(self);
        };
        match self {
            // A Map or Set reads through this deserializer's own handling
            // of its node.
            node @ Node::Typed(..) if tag == "Map" || tag == "Set" => {
                visitor.visit_newtype_struct(node)
            }
            Node::Typed(name, inner) if name == tag => visitor.visit_newtype_struct(*inner),
            // Another type, or the value unreduced, reads as it is.
            other => visitor.visit_newtype_struct(other),
        }
    }

    fn deserialize_seq<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, Error> {
        if let Node::Frozen { value, .. } = self {
            return value.deserialize_seq(visitor);
        }
        match self {
            Node::Array(items) => visitor.visit_seq(SeqAccess::new(items, None)),
            Node::Typed(name, value) if name == "Set" => match *value {
                Node::Array(items) => visitor.visit_seq(SeqAccess::new(items, None)),
                other => Err(mismatch(&other, "an array")),
            },
            node @ Node::Typed(..) => node.deserialize_byte_buf(visitor),
            other => Err(mismatch(&other, "an array")),
        }
    }

    fn deserialize_tuple<V: Visitor<'de>>(self, len: usize, visitor: V) -> Result<V::Value, Error> {
        if let Node::Frozen { value, .. } = self {
            return value.deserialize_tuple(len, visitor);
        }
        match self {
            // Missing trailing items read as undefined.
            Node::Array(items) => visitor.visit_seq(SeqAccess::new(items, Some(len))),
            other => Err(mismatch(&other, "an array")),
        }
    }

    fn deserialize_tuple_struct<V: Visitor<'de>>(
        self,
        _name: &'static str,
        len: usize,
        visitor: V,
    ) -> Result<V::Value, Error> {
        if let Node::Frozen { value, .. } = self {
            return value.deserialize_tuple_struct(_name, len, visitor);
        }
        self.deserialize_tuple(len, visitor)
    }

    fn deserialize_map<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, Error> {
        if let Node::Frozen { value, .. } = self {
            return value.deserialize_map(visitor);
        }
        match self {
            Node::Object(entries) => visitor.visit_map(MapAccess::object(entries)),
            Node::Typed(name, value) if name == "Map" => match *value {
                Node::Array(pairs) => visitor.visit_map(MapAccess::pairs(pairs)?),
                other => Err(mismatch(&other, "a Map")),
            },
            // An Error reads as the object of its properties.
            Node::Typed(_, value) if matches!(*value, Node::Object(_)) => {
                value.deserialize_map(visitor)
            }
            other => Err(mismatch(&other, "an object")),
        }
    }

    fn deserialize_struct<V: Visitor<'de>>(
        self,
        _name: &'static str,
        _fields: &'static [&'static str],
        visitor: V,
    ) -> Result<V::Value, Error> {
        if let Node::Frozen { value, .. } = self {
            return value.deserialize_struct(_name, _fields, visitor);
        }
        self.deserialize_map(visitor)
    }

    fn deserialize_enum<V: Visitor<'de>>(
        self,
        _name: &'static str,
        _variants: &'static [&'static str],
        visitor: V,
    ) -> Result<V::Value, Error> {
        if let Node::Frozen { value, .. } = self {
            return value.deserialize_enum(_name, _variants, visitor);
        }
        match self {
            Node::String(variant) => visitor.visit_enum(variant.into_deserializer()),
            Node::Object(mut entries) if entries.len() == 1 => {
                let (variant, value) = entries.remove(0);
                visitor.visit_enum(EnumAccess { variant, value })
            }
            other => Err(mismatch(&other, "an enum")),
        }
    }

    fn deserialize_identifier<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, Error> {
        if let Node::Frozen { value, .. } = self {
            return value.deserialize_identifier(visitor);
        }
        self.deserialize_string(visitor)
    }

    fn deserialize_ignored_any<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, Error> {
        if let Node::Frozen { value, .. } = self {
            return value.deserialize_ignored_any(visitor);
        }
        visitor.visit_unit()
    }
}

impl Node {
    fn integer<T: std::str::FromStr>(&self) -> Result<T, Error> {
        let text = self
            .integer_text()
            .ok_or_else(|| mismatch(self, "an integer"))?;
        if let Ok(value) = text.parse() {
            return Ok(value);
        }
        // An integer written as a float, such as 1e3, or out of range.
        let float: f64 = text.parse().map_err(|_| invalid_number(text))?;
        if float.fract() == 0.0
            && float.abs() < 9.007_199_254_740_992e15
            && let Ok(value) = format!("{}", float as i64).parse()
        {
            return Ok(value);
        }
        Err(Error::message(format!(
            "{text} does not fit the integer type"
        )))
    }
}

struct SeqAccess {
    items: std::vec::IntoIter<Node>,
    /// Items still owed to a tuple that read past the array.
    padding: usize,
}

impl SeqAccess {
    fn new(items: Vec<Node>, tuple_len: Option<usize>) -> Self {
        let padding = tuple_len.map_or(0, |len| len.saturating_sub(items.len()));
        SeqAccess {
            items: items.into_iter(),
            padding,
        }
    }
}

impl<'de> de::SeqAccess<'de> for SeqAccess {
    type Error = Error;

    fn next_element_seed<T: DeserializeSeed<'de>>(
        &mut self,
        seed: T,
    ) -> Result<Option<T::Value>, Error> {
        match self.items.next() {
            Some(item) => seed.deserialize(item).map(Some),
            None if self.padding > 0 => {
                self.padding -= 1;
                seed.deserialize(Node::Undefined).map(Some)
            }
            None => Ok(None),
        }
    }

    fn size_hint(&self) -> Option<usize> {
        Some(self.items.len() + self.padding)
    }
}

struct MapAccess {
    entries: std::vec::IntoIter<(Node, Node)>,
    value: Option<Node>,
}

impl MapAccess {
    fn object(entries: Vec<(String, Node)>) -> Self {
        MapAccess {
            entries: entries
                .into_iter()
                .map(|(key, value)| (Node::String(key), value))
                .collect::<Vec<_>>()
                .into_iter(),
            value: None,
        }
    }

    fn pairs(pairs: Vec<Node>) -> Result<Self, Error> {
        let entries = pairs
            .into_iter()
            .map(|pair| match pair {
                Node::Array(mut pair) if pair.len() == 2 => {
                    let value = pair.pop().unwrap_or(Node::Undefined);
                    let key = pair.pop().unwrap_or(Node::Undefined);
                    Ok((key, value))
                }
                other => Err(mismatch(&other, "a Map entry")),
            })
            .collect::<Result<Vec<_>, _>>()?;
        Ok(MapAccess {
            entries: entries.into_iter(),
            value: None,
        })
    }
}

impl<'de> de::MapAccess<'de> for MapAccess {
    type Error = Error;

    fn next_key_seed<K: DeserializeSeed<'de>>(
        &mut self,
        seed: K,
    ) -> Result<Option<K::Value>, Error> {
        match self.entries.next() {
            Some((key, value)) => {
                self.value = Some(value);
                seed.deserialize(MapKey(key)).map(Some)
            }
            None => Ok(None),
        }
    }

    fn next_value_seed<V: DeserializeSeed<'de>>(&mut self, seed: V) -> Result<V::Value, Error> {
        seed.deserialize(self.value.take().unwrap_or(Node::Undefined))
    }
}

/// A map's key: an object's string keys also read as numbers, as
/// serde_json reads them.
struct MapKey(Node);

macro_rules! key_integer {
    ($($method:ident => $visit:ident: $type:ty),*) => {
        $(fn $method<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, Error> {
            match self.0 {
                Node::String(text) => visitor.$visit(
                    text.parse::<$type>().map_err(|_| invalid_number(&text))?,
                ),
                other => other.$method(visitor),
            }
        })*
    };
}

impl<'de> de::Deserializer<'de> for MapKey {
    type Error = Error;

    key_integer!(
        deserialize_i8 => visit_i64: i64,
        deserialize_i16 => visit_i64: i64,
        deserialize_i32 => visit_i64: i64,
        deserialize_i64 => visit_i64: i64,
        deserialize_u8 => visit_u64: u64,
        deserialize_u16 => visit_u64: u64,
        deserialize_u32 => visit_u64: u64,
        deserialize_u64 => visit_u64: u64,
        deserialize_i128 => visit_i128: i128,
        deserialize_u128 => visit_u128: u128
    );

    fn deserialize_any<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, Error> {
        self.0.deserialize_any(visitor)
    }

    fn deserialize_newtype_struct<V: Visitor<'de>>(
        self,
        name: &'static str,
        visitor: V,
    ) -> Result<V::Value, Error> {
        if name == super::VALUE_TOKEN || name.starts_with(super::TYPED_PREFIX) {
            return self.0.deserialize_newtype_struct(name, visitor);
        }
        visitor.visit_newtype_struct(self)
    }

    fn deserialize_enum<V: Visitor<'de>>(
        self,
        name: &'static str,
        variants: &'static [&'static str],
        visitor: V,
    ) -> Result<V::Value, Error> {
        self.0.deserialize_enum(name, variants, visitor)
    }

    serde::forward_to_deserialize_any! {
        bool f32 f64 char str string bytes byte_buf option unit unit_struct seq
        tuple tuple_struct map struct identifier ignored_any
    }
}

struct EnumAccess {
    variant: String,
    value: Node,
}

impl<'de> de::EnumAccess<'de> for EnumAccess {
    type Error = Error;
    type Variant = Node;

    fn variant_seed<V: DeserializeSeed<'de>>(self, seed: V) -> Result<(V::Value, Node), Error> {
        let variant = seed.deserialize(Node::String(self.variant))?;
        Ok((variant, self.value))
    }
}

impl<'de> de::VariantAccess<'de> for Node {
    type Error = Error;

    fn unit_variant(self) -> Result<(), Error> {
        Ok(())
    }

    fn newtype_variant_seed<T: DeserializeSeed<'de>>(self, seed: T) -> Result<T::Value, Error> {
        seed.deserialize(self)
    }

    fn tuple_variant<V: Visitor<'de>>(self, len: usize, visitor: V) -> Result<V::Value, Error> {
        de::Deserializer::deserialize_tuple(self, len, visitor)
    }

    fn struct_variant<V: Visitor<'de>>(
        self,
        _fields: &'static [&'static str],
        visitor: V,
    ) -> Result<V::Value, Error> {
        de::Deserializer::deserialize_map(self, visitor)
    }
}

/// A node handed to a `Value` as a map of one entry: the value token and
/// the node, which [`super::value::hand`] hands it.
struct WholeAccess(Option<Node>);

impl<'de> de::MapAccess<'de> for WholeAccess {
    type Error = Error;

    fn next_key_seed<K: DeserializeSeed<'de>>(
        &mut self,
        seed: K,
    ) -> Result<Option<K::Value>, Error> {
        if self.0.is_none() {
            return Ok(None);
        }
        seed.deserialize(Node::String(super::VALUE_TOKEN.to_owned()))
            .map(Some)
    }

    fn next_value_seed<V: DeserializeSeed<'de>>(&mut self, seed: V) -> Result<V::Value, Error> {
        let node = self
            .0
            .take()
            .ok_or_else(|| Error::message("a value read twice"))?;
        super::value::hand(node, || seed.deserialize(Node::Undefined))
    }
}

/// Reads bytes as the Workflow SDK writes them: base64, padded or not, or
/// `.` for none.
pub(crate) fn decode_base64(text: &str) -> Result<Vec<u8>, Error> {
    if text == "." {
        return Ok(Vec::new());
    }
    let engine = base64::engine::GeneralPurpose::new(
        &base64::alphabet::STANDARD,
        base64::engine::GeneralPurposeConfig::new()
            .with_decode_padding_mode(base64::engine::DecodePaddingMode::Indifferent),
    );
    engine
        .decode(text)
        .map_err(|error| Error::invalid(format!("bytes: {error}")))
}

fn mismatch(node: &Node, expected: &str) -> Error {
    Error::message(format!("expected {expected}, found {}", node.kind()))
}

fn invalid_number(text: &str) -> Error {
    Error::invalid(format!("number {text}"))
}
