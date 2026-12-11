//! Kernel serde JSON (transforms, predicates) inside the contract's `serde_json::Value` fields.
//!
//! Kernel serializes a decimal literal as `{"Decimal": {"bits": <i128>, "ty": {...}}}`. JSON text
//! has no integer width limit, but `serde_json::Value` (without `arbitrary_precision`, which this
//! workspace cannot enable: kernel's own schema parser and the contract's untagged enums break
//! under it) holds only 64-bit integers. So a decimal whose unscaled value does not fit `i64` or
//! `u64` — for example any `decimal(38,18)` value of magnitude 9.23 or more — could not be put in
//! a task at all: planning failed while kernel reads the table.
//!
//! The contract therefore carries such a `bits` value as a JSON **string** of its decimal digits
//! (`"bits": "-12345678901234567890123456789012345678"`). Every other value, including every
//! `bits` that fits 64 bits, is kernel's serde JSON unchanged, so tasks that could be planned
//! before are byte-for-byte the same. A leaf without this rule fails such a task closed
//! (`InvalidTask`: the transform or filter is not a kernel expression).
//!
//! Producers call [`to_value`]; consumers call [`from_value`].
//!
//! Non-finite floats are lossy in kernel's serde JSON itself: serde_json writes NaN and ±infinity
//! as `null`, so a `Float` or `Double` literal becomes `{"Float": null}`, which kernel cannot read
//! back. [`has_non_finite_floats`] and [`lost_float`] detect that shape, and
//! [`null_non_finite_floats`] turns it into a typed null kernel can decode. The shape says nothing
//! about which column a lost value belongs to: the coordinator lists those columns explicitly in
//! `FileTaskV1::non_finite_partitions`, and a leaf restores only them, each from its own raw
//! partition value.
use serde::{de::DeserializeOwned, Serialize};
use serde_json::{Map, Value};

/// Serializes a kernel value (an `Expression`, a `Predicate`, a schema) into a contract `Value`,
/// carrying integers wider than 64 bits as strings of digits.
pub fn to_value<T: Serialize + ?Sized>(value: &T) -> Result<Value, serde_json::Error> {
    match serde_json::to_value(value) {
        Ok(value) => Ok(value),
        // Only a wider-than-64-bit integer makes `to_value` fail where text succeeds.
        Err(error) => {
            let text = serde_json::to_string(value).map_err(|_| error)?;
            serde_json::from_str(&quote_wide_integers(&text))
        }
    }
}

/// Deserializes a kernel value from a contract `Value`, accepting decimal `bits` carried as a
/// string of digits by [`to_value`].
pub fn from_value<T: DeserializeOwned>(value: &Value) -> Result<T, serde_json::Error> {
    if !has_wide_bits(value) {
        return serde_json::from_value(value.clone());
    }
    let mut text = String::new();
    write_unquoting_bits(value, false, &mut text);
    serde_json::from_str(&text)
}

/// The `(variant, null type)` of kernel's floating-point scalars.
const FLOAT_SCALARS: [(&str, &str); 2] = [("Float", "float"), ("Double", "double")];

/// The type (`"float"` or `"double"`) of a `{"Float": null}` / `{"Double": null}` scalar: a
/// literal kernel's JSON lost to NaN or infinity.
pub fn lost_float(value: &Value) -> Option<&'static str> {
    let map = value.as_object()?;
    FLOAT_SCALARS
        .into_iter()
        .find(|(key, _)| map.len() == 1 && map.get(*key) == Some(&Value::Null))
        .map(|(_, ty)| ty)
}

/// Whether `value` holds a non-finite `Float` / `Double` literal (serialized as `null`).
pub fn has_non_finite_floats(value: &Value) -> bool {
    match value {
        Value::Object(map) => {
            lost_float(value).is_some() || map.values().any(has_non_finite_floats)
        }
        Value::Array(items) => items.iter().any(has_non_finite_floats),
        _ => false,
    }
}

/// Replaces every lost non-finite literal (`{"Float": null}`) with a typed null
/// (`{"Null": "float"}`) so kernel can decode the expression, and returns how many it replaced.
/// Provenance is the caller's: the replacement is indistinguishable from a genuine null.
pub fn null_non_finite_floats(value: &mut Value) -> usize {
    if let Some(ty) = lost_float(value) {
        *value = serde_json::json!({ "Null": ty });
        return 1;
    }
    match value {
        Value::Object(map) => map.values_mut().map(null_non_finite_floats).sum(),
        Value::Array(items) => items.iter_mut().map(null_non_finite_floats).sum(),
        _ => 0,
    }
}

/// Whether `s` is an integer that neither `i64` nor `u64` holds (but `i128` does).
fn is_wide_integer(s: &str) -> bool {
    s.parse::<i64>().is_err() && s.parse::<u64>().is_err() && s.parse::<i128>().is_ok()
}

/// `text` (serde_json output) with every integer token too wide for 64 bits quoted.
fn quote_wide_integers(text: &str) -> String {
    let bytes = text.as_bytes();
    let mut out = String::with_capacity(text.len() + 16);
    let mut i = 0;
    while i < bytes.len() {
        match bytes[i] {
            b'"' => {
                // Copy the string literal, escapes included.
                let start = i;
                i += 1;
                while bytes[i] != b'"' {
                    i += if bytes[i] == b'\\' { 2 } else { 1 };
                }
                i += 1;
                out.push_str(&text[start..i]);
            }
            b'-' | b'0'..=b'9' => {
                let start = i;
                while i < bytes.len()
                    && matches!(bytes[i], b'-' | b'+' | b'.' | b'e' | b'E' | b'0'..=b'9')
                {
                    i += 1;
                }
                let token = &text[start..i];
                if is_wide_integer(token) {
                    out.push('"');
                    out.push_str(token);
                    out.push('"');
                } else {
                    out.push_str(token);
                }
            }
            _ => {
                let c = text[i..].chars().next().expect("in bounds");
                out.push(c);
                i += c.len_utf8();
            }
        }
    }
    out
}

/// Whether `value` holds a `{"Decimal": {"bits": "<wide integer>"}}`, which legacy leaves cannot decode.
pub fn has_wide_bits(value: &Value) -> bool {
    match value {
        Value::Object(map) => decimal_bits(map).is_some() || map.values().any(has_wide_bits),
        Value::Array(items) => items.iter().any(has_wide_bits),
        _ => false,
    }
}

/// The wide `bits` string of a `{"bits": "...", ...}` object under a `"Decimal"` key.
fn decimal_bits(map: &Map<String, Value>) -> Option<&str> {
    match map.get("Decimal")? {
        Value::Object(decimal) => match decimal.get("bits")? {
            Value::String(bits) if is_wide_integer(bits) => Some(bits),
            _ => None,
        },
        _ => None,
    }
}

/// Writes `value` as JSON text; a wide `bits` string directly under a `"Decimal"` object
/// (`in_decimal`) is written as a bare number.
fn write_unquoting_bits(value: &Value, in_decimal: bool, out: &mut String) {
    match value {
        Value::Object(map) => {
            out.push('{');
            for (n, (key, item)) in map.iter().enumerate() {
                if n > 0 {
                    out.push(',');
                }
                out.push_str(&Value::String(key.clone()).to_string());
                out.push(':');
                match item {
                    Value::String(bits) if in_decimal && key == "bits" && is_wide_integer(bits) => {
                        out.push_str(bits)
                    }
                    _ => write_unquoting_bits(item, key == "Decimal", out),
                }
            }
            out.push('}');
        }
        Value::Array(items) => {
            out.push('[');
            for (n, item) in items.iter().enumerate() {
                if n > 0 {
                    out.push(',');
                }
                write_unquoting_bits(item, false, out);
            }
            out.push(']');
        }
        other => out.push_str(&other.to_string()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde::Deserialize;
    use serde_json::json;

    /// The shape of kernel's `Scalar::Decimal` serde (`DecimalData { bits: i128, ty }`).
    #[derive(Debug, PartialEq, Serialize, Deserialize)]
    enum Scalar {
        Decimal { bits: i128, ty: (u8, u8) },
        String(String),
        Long(i64),
    }

    #[derive(Debug, PartialEq, Serialize, Deserialize)]
    struct Literals {
        values: Vec<Scalar>,
        note: String,
    }

    fn round_trip(values: Vec<Scalar>) -> (Value, Literals) {
        let literals = Literals {
            values,
            note: "a \"quoted\" 123456789012345678901234567890 in a string, \\ too".into(),
        };
        let value = to_value(&literals).unwrap();
        let back: Literals = from_value(&value).unwrap();
        assert_eq!(back, literals);
        (value, back)
    }

    #[test]
    fn narrow_values_are_kernel_serde_json_unchanged() {
        for bits in [
            0i128,
            1,
            -1,
            i64::MAX as i128,
            i64::MIN as i128,
            u64::MAX as i128,
        ] {
            let values = vec![Scalar::Decimal { bits, ty: (38, 18) }, Scalar::Long(7)];
            let (value, _) = round_trip(values);
            let plain = serde_json::to_value(Literals {
                values: vec![Scalar::Decimal { bits, ty: (38, 18) }, Scalar::Long(7)],
                note: "a \"quoted\" 123456789012345678901234567890 in a string, \\ too".into(),
            })
            .unwrap();
            assert_eq!(value, plain, "{bits}");
        }
    }

    #[test]
    fn wide_decimal_bits_travel_as_digit_strings() {
        for bits in [
            i64::MIN as i128 - 1,
            u64::MAX as i128 + 1,
            i128::MAX,
            i128::MIN,
            -12_345_678_901_234_567_890_123_456_789_012_345_678,
        ] {
            let values = vec![
                Scalar::String(bits.to_string()),
                Scalar::Decimal { bits, ty: (38, 18) },
            ];
            let (value, _) = round_trip(values);
            assert_eq!(
                value["values"][1]["Decimal"]["bits"],
                json!(bits.to_string())
            );
            // A string scalar holding the same digits stays a string.
            assert_eq!(value["values"][0]["String"], json!(bits.to_string()));
            // The task's JSON text survives a wire round trip.
            let wire: Value = serde_json::from_str(&value.to_string()).unwrap();
            assert_eq!(
                from_value::<Literals>(&wire).unwrap().values[1],
                Scalar::Decimal { bits, ty: (38, 18) }
            );
        }
    }

    #[test]
    fn non_finite_floats_are_detected_and_nulled() {
        #[derive(Serialize)]
        enum Float {
            Float(f32),
            Double(f64),
        }
        let mut value = to_value(&vec![
            Float::Float(f32::NAN),
            Float::Double(f64::NEG_INFINITY),
            Float::Double(1.5),
        ])
        .unwrap();
        assert_eq!(
            value,
            json!([{"Float": null}, {"Double": null}, {"Double": 1.5}])
        );
        assert!(has_non_finite_floats(&value));
        assert_eq!(null_non_finite_floats(&mut value), 2);
        assert_eq!(
            value,
            json!([{"Null": "float"}, {"Null": "double"}, {"Double": 1.5}])
        );
        assert!(!has_non_finite_floats(&value));
        // A struct field or map key named "Float" holding a null is not a literal.
        assert!(!has_non_finite_floats(&json!({"Float": null, "other": 1})));
    }

    #[test]
    fn plain_serde_json_cannot_hold_wide_bits() {
        // The failure this module exists for.
        let wide = Scalar::Decimal {
            bits: i128::MAX,
            ty: (38, 0),
        };
        assert!(serde_json::to_value(&wide).is_err());
        // An older consumer refuses the string form instead of misreading it.
        assert!(serde_json::from_value::<Scalar>(to_value(&wide).unwrap()).is_err());
    }
}
