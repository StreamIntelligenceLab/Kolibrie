/*
 * Copyright © 2024 Volodymyr Kadzhaia
 * Copyright © 2024 Pieter Bonte
 * KU Leuven — Stream Intelligence Lab, Belgium
 *
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this file,
 * you can obtain one at https://mozilla.org/MPL/2.0/.
 */

//! SPARQL's numeric tower: integers, exact decimals, floats and doubles, with type promotion

use super::node::{Node, XSD_DECIMAL, XSD_DOUBLE, XSD_INTEGER};
use super::numeric::{parse_lexical, shortest};
use num_bigint::{BigInt, Sign};
use num_traits::{Signed, ToPrimitive, Zero};
use std::cmp::Ordering;

/// `xsd:float`
pub const XSD_FLOAT: &str = "http://www.w3.org/2001/XMLSchema#float";
const XSD: &str = "http://www.w3.org/2001/XMLSchema#";

/// The datatypes derived from `xsd:integer` by restriction, which hold integer values
pub(crate) const INTEGER_TYPES: [&str; 13] = [
    "integer",
    "nonPositiveInteger",
    "negativeInteger",
    "long",
    "int",
    "short",
    "byte",
    "nonNegativeInteger",
    "unsignedLong",
    "unsignedInt",
    "unsignedShort",
    "unsignedByte",
    "positiveInteger",
];

/// An exact decimal: `mantissa / 10^scale`
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Decimal {
    /// The digits as an integer
    pub mantissa: BigInt,
    /// How many of the digits follow the decimal point
    pub scale: u32,
}

/// Fewest significant digits a non-terminating decimal quotient keeps
const QUOTIENT_DIGITS: usize = 34;

fn ten_to(power: u32) -> BigInt {
    BigInt::from(10u32).pow(power)
}

impl Decimal {
    fn integer(value: BigInt) -> Self {
        Decimal {
            mantissa: value,
            scale: 0,
        }
    }

    /// Reads `[+-]digits[.digits]`
    pub fn parse(text: &str) -> Option<Self> {
        let (negative, digits) = match text.as_bytes().first()? {
            b'-' => (true, &text[1..]),
            b'+' => (false, &text[1..]),
            _ => (false, text),
        };
        let (whole, fraction) = digits.split_once('.').unwrap_or((digits, ""));
        if whole.is_empty() && fraction.is_empty()
            || !whole
                .bytes()
                .chain(fraction.bytes())
                .all(|b| b.is_ascii_digit())
        {
            return None;
        }
        let mantissa: BigInt = format!("0{whole}{fraction}").parse().ok()?;
        Some(Decimal {
            mantissa: if negative { -mantissa } else { mantissa },
            scale: fraction.len() as u32,
        })
    }

    /// The same value with `scale` digits after the point, which must not drop digits
    fn rescaled(&self, scale: u32) -> BigInt {
        &self.mantissa * ten_to(scale - self.scale)
    }

    fn aligned(&self, other: &Self) -> (BigInt, BigInt, u32) {
        let scale = self.scale.max(other.scale);
        (self.rescaled(scale), other.rescaled(scale), scale)
    }

    fn normalized(mut self) -> Self {
        let ten = BigInt::from(10u32);
        while self.scale > 0 && (&self.mantissa % &ten).is_zero() {
            self.mantissa /= &ten;
            self.scale -= 1;
        }
        self
    }

    fn add(&self, other: &Self) -> Self {
        let (a, b, scale) = self.aligned(other);
        Decimal {
            mantissa: a + b,
            scale,
        }
    }

    fn subtract(&self, other: &Self) -> Self {
        let (a, b, scale) = self.aligned(other);
        Decimal {
            mantissa: a - b,
            scale,
        }
    }

    fn multiply(&self, other: &Self) -> Self {
        Decimal {
            mantissa: &self.mantissa * &other.mantissa,
            scale: self.scale + other.scale,
        }
    }

    /// The quotient, exact when it terminates, else rounded half to even at 34 significant digits
    fn divide(&self, other: &Self) -> Option<Self> {
        if other.mantissa.is_zero() {
            return None;
        }
        let numerator = &self.mantissa * ten_to(other.scale);
        let denominator = &other.mantissa * ten_to(self.scale);
        let negative = (numerator.sign() == Sign::Minus) != (denominator.sign() == Sign::Minus);
        let gcd = num_integer_gcd(numerator.abs(), denominator.abs());
        let (p, q) = (numerator.abs() / &gcd, denominator.abs() / &gcd);
        let mut rest = q.clone();
        let (mut twos, mut fives) = (0u32, 0u32);
        while (&rest % 2u32).is_zero() {
            rest /= 2u32;
            twos += 1;
        }
        while (&rest % 5u32).is_zero() {
            rest /= 5u32;
            fives += 1;
        }
        let places = if rest == BigInt::from(1u32) {
            twos.max(fives)
        } else {
            let digits = |n: &BigInt| n.to_string().len() as i64;
            (QUOTIENT_DIGITS as i64 + digits(&q) - digits(&p)).max(0) as u32
        };
        let scaled = &p * ten_to(places);
        let (mut value, remainder) = (&scaled / &q, &scaled % &q);
        match (remainder * 2u32).cmp(&q) {
            Ordering::Greater => value += 1u32,
            Ordering::Equal if (&value % 2u32) == BigInt::from(1u32) => value += 1u32,
            _ => {}
        }
        Some(Decimal {
            mantissa: if negative { -value } else { value },
            scale: places,
        })
    }

    fn compare(&self, other: &Self) -> Ordering {
        let (a, b, _) = self.aligned(other);
        a.cmp(&b)
    }

    /// The nearest double
    pub fn to_f64(&self) -> f64 {
        self.lexical().parse().unwrap_or(f64::NAN)
    }

    /// The integer part, rounded toward zero
    pub fn truncated(&self) -> BigInt {
        &self.mantissa / ten_to(self.scale)
    }

    /// The greatest integer not above it
    pub fn floor(&self) -> BigInt {
        let divisor = ten_to(self.scale);
        let quotient = &self.mantissa / &divisor;
        if self.mantissa.is_negative() && !(&self.mantissa % &divisor).is_zero() {
            quotient - 1
        } else {
            quotient
        }
    }

    /// The least integer not below it
    pub fn ceil(&self) -> BigInt {
        -Decimal {
            mantissa: -self.mantissa.clone(),
            scale: self.scale,
        }
        .floor()
    }

    /// The canonical lexical form: no trailing zeros, at least one digit after the point
    pub fn lexical(&self) -> String {
        let normal = self.clone().normalized();
        let digits = normal.mantissa.abs().to_string();
        let scale = normal.scale as usize;
        let sign = if normal.mantissa.is_negative() {
            "-"
        } else {
            ""
        };
        if scale == 0 {
            return format!("{sign}{digits}.0");
        }
        let padded = format!("{digits:0>width$}", width = scale + 1);
        let (whole, fraction) = padded.split_at(padded.len() - scale);
        format!("{sign}{whole}.{fraction}")
    }

    fn from_f64(value: f64) -> Option<Self> {
        if !value.is_finite() {
            return None;
        }
        // Display writes an f64 positionally, never with an exponent
        Decimal::parse(&value.to_string())
    }
}

fn num_integer_gcd(mut a: BigInt, mut b: BigInt) -> BigInt {
    while !b.is_zero() {
        let r = &a % &b;
        a = b;
        b = r;
    }
    if a.is_zero() {
        BigInt::from(1u32)
    } else {
        a
    }
}

/// A numeric value, in the most specific type of the tower that holds it
#[derive(Debug, Clone)]
pub enum Num {
    /// `xsd:integer` and the types derived from it
    Integer(BigInt),
    /// `xsd:decimal`
    Decimal(Decimal),
    /// `xsd:float`
    Float(f32),
    /// `xsd:double`
    Double(f64),
}

/// An arithmetic operator
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Arith {
    /// `+`
    Add,
    /// `-`
    Subtract,
    /// `*`
    Multiply,
    /// `/`
    Divide,
}

impl Num {
    /// The value of a numeric literal; `None` for another term or an invalid lexical form
    pub fn of(node: &Node) -> Option<Self> {
        let Node::Literal {
            lexical,
            datatype: Some(datatype),
            ..
        } = node
        else {
            return None;
        };
        let local = datatype.strip_prefix(XSD)?;
        let text = lexical.trim();
        if INTEGER_TYPES.contains(&local) {
            let digits = text.strip_prefix('+').unwrap_or(text);
            let valid = !digits.is_empty()
                && digits
                    .strip_prefix('-')
                    .unwrap_or(digits)
                    .bytes()
                    .all(|b| b.is_ascii_digit());
            return valid
                .then(|| digits.parse().ok().map(Num::Integer))
                .flatten();
        }
        match local {
            "decimal" => Decimal::parse(text).map(Num::Decimal),
            "double" => float_lexical(text).map(Num::Double),
            "float" => float_lexical(text).map(|v| Num::Float(v as f32)),
            _ => None,
        }
    }

    fn rank(&self) -> u8 {
        match self {
            Num::Integer(_) => 0,
            Num::Decimal(_) => 1,
            Num::Float(_) => 2,
            Num::Double(_) => 3,
        }
    }

    fn promote(&self, rank: u8) -> Num {
        match (self, rank) {
            (Num::Integer(i), 1) => Num::Decimal(Decimal::integer(i.clone())),
            (Num::Integer(_) | Num::Decimal(_), 2) => Num::Float(self.to_f64() as f32),
            (Num::Integer(_) | Num::Decimal(_) | Num::Float(_), 3) => Num::Double(self.to_f64()),
            _ => self.clone(),
        }
    }

    /// The value as a double
    pub fn to_f64(&self) -> f64 {
        match self {
            Num::Integer(i) => i.to_f64().unwrap_or(f64::NAN),
            Num::Decimal(d) => d.to_f64(),
            Num::Float(f) => f64::from(*f),
            Num::Double(d) => *d,
        }
    }

    /// Both operands in the type they are compared or computed in
    fn pair(&self, other: &Num) -> (Num, Num) {
        let rank = self.rank().max(other.rank());
        (self.promote(rank), other.promote(rank))
    }

    /// The result of an operation; `None` for division of exact numbers by zero
    pub fn apply(&self, op: Arith, other: &Num) -> Option<Num> {
        if op == Arith::Divide {
            if let (Num::Integer(a), Num::Integer(b)) = (self, other) {
                return Decimal::integer(a.clone())
                    .divide(&Decimal::integer(b.clone()))
                    .map(Num::Decimal);
            }
        }
        Some(match self.pair(other) {
            (Num::Integer(a), Num::Integer(b)) => Num::Integer(match op {
                Arith::Add => a + b,
                Arith::Subtract => a - b,
                Arith::Multiply => a * b,
                Arith::Divide => unreachable!("integer division yields a decimal"),
            }),
            (Num::Decimal(a), Num::Decimal(b)) => Num::Decimal(match op {
                Arith::Add => a.add(&b),
                Arith::Subtract => a.subtract(&b),
                Arith::Multiply => a.multiply(&b),
                Arith::Divide => a.divide(&b)?,
            }),
            (Num::Float(a), Num::Float(b)) => Num::Float(float_op(op, a, b)),
            (a, b) => Num::Double(float_op(op, a.to_f64(), b.to_f64())),
        })
    }

    /// The order of two numbers; `None` when one is NaN
    pub fn compare(&self, other: &Num) -> Option<Ordering> {
        match self.pair(other) {
            (Num::Integer(a), Num::Integer(b)) => Some(a.cmp(&b)),
            (Num::Decimal(a), Num::Decimal(b)) => Some(a.compare(&b)),
            (a, b) => a.to_f64().partial_cmp(&b.to_f64()),
        }
    }

    /// The value with its sign flipped, in the same type
    pub fn negate(&self) -> Num {
        match self {
            Num::Integer(i) => Num::Integer(-i),
            Num::Decimal(d) => Num::Decimal(Decimal {
                mantissa: -d.mantissa.clone(),
                scale: d.scale,
            }),
            Num::Float(f) => Num::Float(-f),
            Num::Double(d) => Num::Double(-d),
        }
    }

    /// Whether the value is zero or NaN, so its effective boolean value is false
    pub fn is_zero_or_nan(&self) -> bool {
        match self {
            Num::Integer(i) => i.is_zero(),
            Num::Decimal(d) => d.mantissa.is_zero(),
            Num::Float(f) => *f == 0.0 || f.is_nan(),
            Num::Double(d) => *d == 0.0 || d.is_nan(),
        }
    }

    /// `fn:abs`, `fn:ceiling`, `fn:floor` or `fn:round`, keeping the type
    pub fn rounding(&self, function: &str) -> Num {
        match self {
            Num::Integer(i) => Num::Integer(match function {
                "ABS" => i.abs(),
                _ => i.clone(),
            }),
            Num::Decimal(d) => Num::Decimal(match function {
                "ABS" => Decimal {
                    mantissa: d.mantissa.abs(),
                    scale: d.scale,
                },
                "CEIL" => Decimal::integer(d.ceil()),
                "FLOOR" => Decimal::integer(d.floor()),
                _ => Decimal::integer(half_up(d)),
            }),
            Num::Float(f) => Num::Float(float_rounding(function, f64::from(*f)) as f32),
            Num::Double(v) => Num::Double(float_rounding(function, *v)),
        }
    }

    /// The literal for this value, in its canonical form
    pub fn literal(&self) -> Node {
        match self {
            Num::Integer(i) => Node::typed(i.to_string(), XSD_INTEGER),
            Num::Decimal(d) => Node::typed(d.lexical(), XSD_DECIMAL),
            Num::Float(f) => Node::typed(float_text(f64::from(*f)), XSD_FLOAT),
            Num::Double(d) => Node::typed(float_text(*d), XSD_DOUBLE),
        }
    }

    /// The value as an integer, rounded toward zero, as a cast to `xsd:integer` takes it
    pub fn to_integer(&self) -> Option<BigInt> {
        match self {
            Num::Integer(i) => Some(i.clone()),
            Num::Decimal(d) => Some(d.truncated()),
            Num::Float(_) | Num::Double(_) => {
                let value = self.to_f64();
                value
                    .is_finite()
                    .then(|| Decimal::from_f64(value.trunc()).map(|d| d.truncated()))
                    .flatten()
            }
        }
    }

    /// The value as a decimal, as a cast to `xsd:decimal` takes it
    pub fn to_decimal(&self) -> Option<Decimal> {
        match self {
            Num::Integer(i) => Some(Decimal::integer(i.clone())),
            Num::Decimal(d) => Some(d.clone()),
            Num::Float(f) => Decimal::from_f64(f64::from(*f)),
            Num::Double(d) => Decimal::from_f64(*d),
        }
    }
}

fn half_up(d: &Decimal) -> BigInt {
    Decimal {
        mantissa: &d.mantissa * 2 + ten_to(d.scale),
        scale: d.scale,
    }
    .floor()
        / 2
}

fn float_rounding(function: &str, value: f64) -> f64 {
    match function {
        "ABS" => value.abs(),
        "CEIL" => value.ceil(),
        "FLOOR" => value.floor(),
        _ => (value + 0.5).floor(),
    }
}

fn float_op<T>(op: Arith, a: T, b: T) -> T
where
    T: std::ops::Add<Output = T>
        + std::ops::Sub<Output = T>
        + std::ops::Mul<Output = T>
        + std::ops::Div<Output = T>,
{
    match op {
        Arith::Add => a + b,
        Arith::Subtract => a - b,
        Arith::Multiply => a * b,
        Arith::Divide => a / b,
    }
}

/// Reads a float or double lexical form, special values included
pub fn float_lexical(text: &str) -> Option<f64> {
    let valid = matches!(text, "INF" | "+INF" | "-INF" | "NaN")
        || (!text.is_empty()
            && text
                .bytes()
                .all(|b| b.is_ascii_digit() || matches!(b, b'.' | b'e' | b'E' | b'+' | b'-')));
    valid.then(|| parse_lexical(text)).flatten()
}

/// A float or double in the canonical exponent form, `1.5E1`
fn float_text(value: f64) -> String {
    if !value.is_finite() {
        return shortest(value);
    }
    let text = format!("{value:E}");
    match text.split_once('E') {
        Some((mantissa, exponent)) if !mantissa.contains('.') => {
            format!("{mantissa}.0E{exponent}")
        }
        _ => text,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn dec(text: &str) -> Num {
        Num::Decimal(Decimal::parse(text).expect("decimal"))
    }

    fn lexical(num: Option<Num>) -> String {
        match num.expect("a value").literal() {
            Node::Literal { lexical, .. } => lexical,
            other => panic!("{other}"),
        }
    }

    #[test]
    fn integers_promote_to_decimals() {
        let product = Num::Integer(10.into()).apply(Arith::Multiply, &dec("1.60934"));
        assert_eq!(lexical(product.clone()), "16.0934");
        assert_eq!(product.and_then(|p| p.to_integer()), Some(16.into()));
    }

    #[test]
    fn division_is_exact_when_it_terminates() {
        let half = Num::Integer(1.into()).apply(Arith::Divide, &Num::Integer(4.into()));
        assert_eq!(lexical(half), "0.25");
        let third = Num::Integer(1.into()).apply(Arith::Divide, &Num::Integer(3.into()));
        assert_eq!(lexical(third), format!("0.{}", "3".repeat(34)));
        assert!(Num::Integer(1.into())
            .apply(Arith::Divide, &Num::Integer(0.into()))
            .is_none());
    }

    #[test]
    fn rounding_follows_xpath() {
        assert_eq!(lexical(Some(dec("2.5").rounding("ROUND"))), "3.0");
        assert_eq!(lexical(Some(dec("-2.5").rounding("ROUND"))), "-2.0");
        assert_eq!(lexical(Some(dec("-2.5").rounding("FLOOR"))), "-3.0");
        assert_eq!(lexical(Some(dec("-2.5").rounding("CEIL"))), "-2.0");
    }
}
