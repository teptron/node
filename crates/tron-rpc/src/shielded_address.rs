//! The address of a shielded payment as text: `ztron1…`, the Bech32 of BIP 173,
//! as java's `KeyIo` writes it. It holds the diversifier (11 bytes) and `pk_d` (32).

const PREFIX: &str = "ztron";
const DIGITS: &[u8; 32] = b"qpzry9x8gf2tvdw0s3jn54khce6mua7l";
const CHECKSUM: usize = 6;

/// The remainder of the prefix and these digits, of five bits each.
fn remainder(digits: impl Iterator<Item = u8>) -> u32 {
    const GENERATOR: [u32; 5] = [0x3b6a57b2, 0x26508e6d, 0x1ea119fa, 0x3d4233dd, 0x2a1462b3];
    let prefix = PREFIX.bytes().map(|c| c >> 5).chain([0]).chain(PREFIX.bytes().map(|c| c & 31));
    prefix.chain(digits).fold(1, |sum, digit| {
        let top = sum >> 25;
        let next = (sum & 0x01ff_ffff) << 5 ^ u32::from(digit);
        GENERATOR.iter().enumerate().filter(|(bit, _)| top >> bit & 1 == 1).fold(next, |sum, (_, g)| sum ^ g)
    })
}

pub fn encode(address: &[u8; 43]) -> String {
    let mut digits = Vec::with_capacity(69 + CHECKSUM);
    let (mut held, mut bits) = (0u32, 0);
    for byte in address {
        held = held << 8 | u32::from(*byte);
        bits += 8;
        while bits >= 5 {
            bits -= 5;
            digits.push((held >> bits & 31) as u8);
        }
        held &= (1 << bits) - 1;
    }
    // 344 bits: four are left for the last digit.
    digits.push((held << (5 - bits) & 31) as u8);
    let sum = remainder(digits.iter().copied().chain([0; CHECKSUM])) ^ 1;
    digits.extend((0..CHECKSUM).rev().map(|at| (sum >> (5 * at) & 31) as u8));
    let digits = digits.into_iter().map(|digit| char::from(DIGITS[usize::from(digit)]));
    format!("{PREFIX}1").chars().chain(digits).collect()
}

/// Reads `ztron1…`, in small or in capital letters, and also the 43 bytes in
/// hexadecimal, which java does not take.
pub fn decode(text: &str) -> Result<[u8; 43], String> {
    let small = text.to_ascii_lowercase();
    let Some(digits) = small.strip_prefix(PREFIX).and_then(|rest| rest.strip_prefix('1')) else {
        let bytes = hex::decode(small.trim_start_matches("0x")).map_err(|e| format!("payment_address: {e}"))?;
        let length = bytes.len();
        return bytes.try_into().map_err(|_| format!("payment_address must be 43 bytes, got {length}"));
    };
    if text != small && text != text.to_ascii_uppercase() {
        return Err("payment_address has small and capital letters".into());
    }
    let digit = |c: u8| DIGITS.iter().position(|d| *d == c).map(|digit| digit as u8);
    let digits: Option<Vec<u8>> = digits.bytes().map(digit).collect();
    let digits = digits.ok_or("payment_address has a character that is not of Bech32")?;
    if digits.len() != 69 + CHECKSUM || remainder(digits.iter().copied()) != 1 {
        return Err("payment_address has a wrong length or checksum".into());
    }
    let mut address = [0; 43];
    let (mut held, mut bits, mut at) = (0u32, 0, 0);
    for digit in &digits[..69] {
        held = held << 5 | u32::from(*digit);
        bits += 5;
        if bits >= 8 {
            bits -= 8;
            address[at] = (held >> bits) as u8;
            at += 1;
        }
        held &= (1 << bits) - 1;
    }
    if held != 0 {
        return Err("payment_address ends in bits that are not of an address".into());
    }
    Ok(address)
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The addresses of java's tests (`ShieldedReceiveTest`, `ShieldWalletTest`).
    #[test]
    fn javas_addresses_are_read_and_written() {
        for text in [
            "ztron1975m0wyg8f30cgf2l5fgndhzqzkzgkgnxge8cwx2wr7m3q7chsuwewh2e6u24yykum0hq8ue99u",
            "ztron1y99u6ejqenupvfkp5g6q6yqkp0a44c48cta0dd5gejtqa4v27hqa2cghfvdxnmneh6qqq03fa75",
        ] {
            let address = decode(text).unwrap();
            assert_eq!(encode(&address), text);
            assert_eq!(decode(&text.to_uppercase()), Ok(address));
            assert_eq!(decode(&hex::encode(address)), Ok(address));
            for wrong in [text.replace("ue99u", "ue99q"), text.replace("fa75", "fa7"), text.replacen('z', "Z", 1)] {
                assert!(wrong == text || decode(&wrong).is_err(), "{wrong}");
            }
        }
    }
}
