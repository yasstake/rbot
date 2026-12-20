// Copyright(c) 2023-4. yasstake. All rights reserved.
// ABSOLUTELY NO WARRANTY.

#![allow(dead_code)]


use hmac::{Hmac, KeyInit, Mac};
use pyo3::{pyclass, pymethods};
use rust_decimal::Decimal;
use rust_decimal::prelude::FromPrimitive;
use serde::{de, Deserialize as _, Deserializer, Serialize, Serializer};
use serde_derive::Deserialize;
use serde_json::Value;
use sha2::Sha256;
use std::{fmt, io::Write, ops::Deref};
use anyhow::anyhow;

use super::env_rbot_db_root;



#[pyclass(from_py_object)]
#[derive(Clone, Deserialize)]
pub struct SecretString {
    secret: String,
}

#[pymethods]
impl SecretString {
    pub fn __repr__(&self) -> String {
        "*******".to_string()
    }
}

impl SecretString {
    pub fn new(s: &str) -> SecretString {
        SecretString {
            secret: s.to_string(),
        }
    }

    pub fn extract(&self) -> String {
        self.secret.clone()
    }
}

impl Deref for SecretString {
    type Target = String;

    fn deref(&self) -> &Self::Target {
        &self.secret
    }
}

impl fmt::Display for SecretString {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        write!(f, "********")
    }
}

impl fmt::Debug for SecretString {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        write!(f, "********")
    }
}

impl Serialize for SecretString {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        serializer.serialize_str("********")
    }
}


pub fn string_to_f64<'de, D>(deserializer: D) -> Result<f64, D::Error>
where
    D: Deserializer<'de>,
{
    let s = Value::deserialize(deserializer)?;

    match s {
        Value::String(s) => {
            if s.is_empty() {
                return Ok(0.0);
            }

            match s.parse::<f64>() {
                Ok(num) => Ok(num),
                Err(_) => Err(de::Error::custom(format!("Failed to parse f64 {}", s))),
            }
        }
        Value::Number(n) => {
            if let Some(num) = n.as_f64() {
                return Ok(num);
            }
            Err(de::Error::custom(format!("Failed to parse f64 {}", n)))
        }
        _ => Err(de::Error::custom(format!("Failed to parse f64 {}", s))),
    }
}

pub fn string_to_decimal<'de, D>(deserializer: D) -> Result<Decimal, D::Error>
where
    D: Deserializer<'de>,
{
    let s = String::deserialize(deserializer)?;
    parse_decimal_str(&s).map_err(de::Error::custom)
}

/// Parse an exchange decimal string exactly (no f64 round trip).
/// Exchanges send "" for fields with no value, which is treated as zero.
pub fn parse_decimal_str(s: &str) -> Result<Decimal, String> {
    let s = s.trim();
    if s.is_empty() {
        return Ok(Decimal::ZERO);
    }
    s.parse::<Decimal>()
        .or_else(|_| Decimal::from_scientific(s))
        .map_err(|_| format!("Failed to parse decimal {}", s))
}

pub fn string_to_i64<'de, D>(deserializer: D) -> Result<i64, D::Error>
where
    D: Deserializer<'de>,
{
    let s = Value::deserialize(deserializer)?;

    match s {
        Value::String(s) => {
            if s.is_empty() {
                return Ok(0);
            }

            match s.parse::<i64>() {
                Ok(num) => Ok(num),
                Err(_) => Err(de::Error::custom(format!("Failed to parse i64 {}", s))),
            }
        }
        Value::Number(n) => {
            if let Some(num) = n.as_i64() {
                return Ok(num);
            }
            Err(de::Error::custom(format!("Failed to parse i64 {}", n)))
        }
        _ => Err(de::Error::custom(format!("Failed to parse i64 {}", s))),
    }
}

pub fn to_mask_string<S>(value: &String, serializer: S) -> Result<S::Ok, S::Error>
where
    S: Serializer,
{
    if value.is_empty() {
        return serializer.serialize_str("--- NO KEY ---");
    }

    let mask = format!("{}*******************", &value[0..2]);
    serializer.serialize_str(&mask)
}

pub fn hmac_sign(secret_key: &str, message: &str) -> String {
    let mut mac = Hmac::<Sha256>::new_from_slice(secret_key.as_bytes())
        .expect("HMAC can take key of any size");
    mac.update(message.as_bytes());

    let mac = mac.finalize();

    hex::encode(mac.into_bytes())
}

pub fn format_number(num: i64) -> String {
    let mut formatted = String::new();

    let num_string = num.abs().to_string();
    let len = num_string.len();

    if num < 0 {
        formatted.push('-');
    }

    for (i, c) in num_string.chars().enumerate() {
        if i != 0 && (len - i).is_multiple_of(3) {
            formatted.push(',');
        }
        formatted.push(c);
    }
    formatted
}


#[cfg(test)]
mod test_utils {
    #[test]
    fn test_parse_decimal_str() {
        use super::parse_decimal_str;
        use rust_decimal::Decimal;
        use std::str::FromStr;
        assert_eq!(parse_decimal_str(""), Ok(Decimal::ZERO));
        assert_eq!(parse_decimal_str("0.000000000000000000"), Ok(Decimal::ZERO));
        assert_eq!(parse_decimal_str("10196.98720872"), Ok(Decimal::from_str("10196.98720872").unwrap()));
        assert_eq!(parse_decimal_str("0.1"), Ok(Decimal::from_str("0.1").unwrap()));
        assert_eq!(parse_decimal_str("1e-5"), Ok(Decimal::from_str("0.00001").unwrap()));
        assert!(parse_decimal_str("abc").is_err());
    }

    use crate::common::format_number;

    #[test]
    fn test_format_number() {
        assert_eq!(format_number(10), "10");
        assert_eq!(format_number(100), "100");
        assert_eq!(format_number(1000), "1,000");
        assert_eq!(format_number(10000), "10,000");
        assert_eq!(format_number(12345678), "12,345,678");

        assert_eq!(format_number(-10), "-10");
        assert_eq!(format_number(-100), "-100");
        assert_eq!(format_number(-1000), "-1,000");
        assert_eq!(format_number(-10000), "-10,000");
        assert_eq!(format_number(-12345678), "-12,345,678");
    }
}
