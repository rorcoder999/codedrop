//! 8/9-digit transfer codes: 3- or 4-digit slot + 5-digit secret.

use rand::{rngs::OsRng, Rng};
use std::fmt;

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CodeError {
    WrongLength,
    NotDigits,
}

impl fmt::Display for CodeError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "Codes are 8 or 9 digits.")
    }
}

impl std::error::Error for CodeError {}

#[derive(Clone, PartialEq, Eq)]
pub struct Code {
    slot: String,
    secret: String,
}

/// Hides the digits, so a code can't end up in a log.
impl fmt::Debug for Code {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("Code(..)")
    }
}

impl Code {
    pub fn new(slot: &str, secret: &str) -> Result<Code, CodeError> {
        if !all_digits(slot) || !all_digits(secret) {
            return Err(CodeError::NotDigits);
        }
        if !(3..=4).contains(&slot.len()) || secret.len() != 5 {
            return Err(CodeError::WrongLength);
        }
        Ok(Code {
            slot: slot.to_owned(),
            secret: secret.to_owned(),
        })
    }

    /// Five zero-padded digits from the OS random number generator.
    pub fn generate_secret() -> String {
        format!("{:05}", OsRng.gen_range(0..100_000u32))
    }

    /// Accepts plain digits, digits with spaces or dashes, or a link whose
    /// fragment (after `#`) holds the digits.
    pub fn parse(input: &str) -> Result<Code, CodeError> {
        let part = input.rsplit_once('#').map_or(input, |(_, frag)| frag);
        let digits: String = part
            .chars()
            .filter(|c| !c.is_whitespace() && *c != '-')
            .collect();
        if !all_digits(&digits) {
            return Err(CodeError::NotDigits);
        }
        if digits.len() != 8 && digits.len() != 9 {
            return Err(CodeError::WrongLength);
        }
        let (slot, secret) = digits.split_at(digits.len() - 5);
        Code::new(slot, secret)
    }

    pub fn slot(&self) -> &str {
        &self.slot
    }

    pub fn secret(&self) -> &str {
        &self.secret
    }

    pub fn digits(&self) -> String {
        format!("{}{}", self.slot, self.secret)
    }

    pub fn display(&self) -> String {
        format!("{} {}", self.slot, self.secret)
    }

    pub fn link(&self, base: &str) -> String {
        format!("{}#{}", base, self.digits())
    }
}

fn all_digits(s: &str) -> bool {
    s.bytes().all(|b| b.is_ascii_digit())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_plain_spaced_dashed_and_link() {
        for s in [
            "48291357",
            "482 91357",
            "482-91357",
            " 482 913 57 ",
            "https://example.com/codedrop/r#48291357",
        ] {
            let c = Code::parse(s).unwrap();
            assert_eq!((c.slot(), c.secret()), ("482", "91357"));
        }
    }

    #[test]
    fn nine_digit_code_has_four_digit_slot() {
        let c = Code::parse("1000 12345").unwrap();
        assert_eq!((c.slot(), c.secret()), ("1000", "12345"));
    }

    #[test]
    fn rejects_bad_input() {
        assert_eq!(Code::parse("1234567").unwrap_err(), CodeError::WrongLength);
        assert_eq!(Code::parse("1234567890").unwrap_err(), CodeError::WrongLength);
        assert_eq!(Code::parse("48291a57").unwrap_err(), CodeError::NotDigits);
    }

    #[test]
    fn display_digits_link() {
        let c = Code::new("007", "00042").unwrap();
        assert_eq!(c.display(), "007 00042");
        assert_eq!(c.digits(), "00700042");
        assert_eq!(c.link("https://x/r"), "https://x/r#00700042");
    }

    #[test]
    fn secret_is_five_digits() {
        for _ in 0..1000 {
            let s = Code::generate_secret();
            assert!(s.len() == 5 && s.bytes().all(|b| b.is_ascii_digit()));
        }
    }

    #[test]
    fn error_message() {
        assert_eq!(CodeError::WrongLength.to_string(), "Codes are 8 or 9 digits.");
    }
}
