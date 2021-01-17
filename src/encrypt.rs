use ring::aead::Aad;
use ring::aead::BoundKey;
use ring::aead::LessSafeKey;
use ring::aead::Nonce;
use ring::aead::UnboundKey;
use ring::aead::{OpeningKey, SealingKey, CHACHA20_POLY1305};
use ring::pbkdf2::derive;
use ring::pbkdf2::PBKDF2_HMAC_SHA256;
use ring::rand::SystemRandom;
use std::fs::File;
use std::io::{Read, Write};

pub struct Encrypt {}

impl Encrypt {
    pub fn encrypt_file(f_in: &mut File, f_out: &mut File) {
        let mut data = Vec::new();
        f_in.read_to_end(&mut data).unwrap();
        let key = Encrypt::get_key("hunter2");
        let nonce = [1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12];
        let best_nonce = Nonce::assume_unique_for_key(nonce);
        let additional_data = Aad::empty();
        let _output_size = key
            .seal_in_place_append_tag(best_nonce, additional_data, &mut data)
            .unwrap();
        f_out.write_all(&data).unwrap();
    }

    fn get_key(password: &str) -> LessSafeKey {
        let salt = [0, 1, 2, 3, 4, 5, 6, 7];
        let mut key = [0; 32];
        let n = std::num::NonZeroU32::new(100).unwrap();
        derive(PBKDF2_HMAC_SHA256, n, &salt, &password.as_bytes()[..], &mut key);
        let unbounaded_key = UnboundKey::new(&CHACHA20_POLY1305, &key).unwrap();
        let less_safe = LessSafeKey::new(unbounaded_key);
        less_safe
    }
}

#[cfg(test)]
mod test {
    use super::*;
    use crate::util::*;
    use std::error::Error;
    use std::fs::*;
    use std::result::Result;

    #[test]
    fn example() -> Result<(), Box<dyn Error>> {
        // Basic working example party copied from:
        // https://gist.github.com/jaysonsantos/117c1f7623a2fb2c39e47f6cf87860a3

        // The password will be used to generate a key
        let password = b"nice password";

        // Usually the salt has some random data and something that relates to the user
        // like an username
        let salt = [0, 1, 2, 3, 4, 5, 6, 7];

        // Keys are sent as &[T] and must have 32 bytes
        let mut key = [0; 32];

        let n = std::num::NonZeroU32::new(100).unwrap();
        derive(PBKDF2_HMAC_SHA256, n, &salt, &password[..], &mut key);

        // Your private data
        let content = b"content to encrypt".to_vec();
        println!("Content to encrypt's size {}", content.len());

        // Additional data that you would like to send and it would not be encrypted but it would
        // be signed
        //let additional_data: [u8; 0] = [];
        let additional_data = Aad::empty();
        let additional_data2 = Aad::empty();

        // Ring uses the same input variable as output
        let mut in_out = content.clone();

        // The input/output variable need some space for a suffix
        //println!("Tag len {}", CHACHA20_POLY1305.tag_len());
        //for _ in 0..CHACHA20_POLY1305.tag_len() {
        //    in_out.push(0);
        //}

        // Random data must be used only once per encryption
        //= [0; 12];

        // Fill nonce with random data
        //let rand = SystemRandom::new();
        //rand.fill(&mut nonce).unwrap();

        // not super random
        let nonce = [1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12];
        let best_nonce = Nonce::assume_unique_for_key(nonce);
        let best_nonce2 = Nonce::assume_unique_for_key(nonce);

        // Opening key used to decrypt data
        //let opening_key = OpeningKey::new(&CHACHA20_POLY1305, &key).unwrap();
        let unbounaded_key = UnboundKey::new(&CHACHA20_POLY1305, &key).unwrap();
        let less_safe = LessSafeKey::new(unbounaded_key);
        //let bouneded_key = BoundKey::new(unbounaded_key, &nonce);
        //let opening_key = LessSafeKey::new();

        // Sealing key used to encrypt data
        //let sealing_key = SealingKey::new(&CHACHA20_POLY1305, &key).unwrap();

        // Encrypt data into in_out variable
        let _output_size = less_safe
            .seal_in_place_append_tag(best_nonce, additional_data, &mut in_out)
            .unwrap();

        assert_ne!(content, in_out);

        let decrypted = less_safe
            .open_in_place(best_nonce2, additional_data2, &mut in_out)
            .unwrap();

        assert_eq!(content, decrypted);
        Ok(())
    }

    #[test]
    fn encrypt_decrypt() -> Result<(), Box<dyn Error>> {
        Ok(())
    }
}
