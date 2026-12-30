//! The random generator of secrets: the agent tokens and the confirmation of a panic close.

use std::io;

use ring::rand::{SecureRandom, SystemRandom};

/// 128 or 256 random bits of the operating system.
pub fn secret_random<const N: usize>() -> io::Result<[u8; N]> {
    const { assert!(N == 16 || N == 32, "128 or 256 bits") };
    let mut bytes = [0u8; N];
    SystemRandom::new()
        .fill(&mut bytes)
        .map_err(|_| io::Error::other("OS random generator failed"))?;
    Ok(bytes)
}
