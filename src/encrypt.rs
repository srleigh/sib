use ring::aead::{Aad, LessSafeKey, Nonce, UnboundKey, CHACHA20_POLY1305};
use ring::pbkdf2::{PBKDF2_HMAC_SHA256, derive};
use std::fs::File;
use std::io::{Read, Write};

pub struct Encrypt {
    key: LessSafeKey,
}

impl Encrypt {
    pub fn new(password: &str) ->Encrypt {
        let key = Encrypt::derive_key(password);
        Encrypt{key}
    }

    pub fn encrypt_file(&self, f_in: &mut File, f_out: &mut File) {
        let mut data = Vec::new();
        f_in.read_to_end(&mut data).unwrap();
        let nonce = [1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12];  // TODO this is bad
        let best_nonce = Nonce::assume_unique_for_key(nonce);
        let additional_data = Aad::empty();
        let _output_size = self.key
            .seal_in_place_append_tag(best_nonce, additional_data, &mut data)
            .unwrap();
        f_out.write_all(&data).unwrap();
    }

    pub fn decrypt_file(&self, f_in: &mut File, f_out: &mut File) {
        let mut data = Vec::new();
        f_in.read_to_end(&mut data).unwrap();
        let nonce = [1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12];
        let best_nonce = Nonce::assume_unique_for_key(nonce);
        let additional_data = Aad::empty();
        let decrypted = self.key
            .open_in_place(best_nonce, additional_data, &mut data)
            .unwrap();
        f_out.write_all(&decrypted).unwrap();
    }

    fn derive_key(password: &str) -> LessSafeKey {
        let salt = [0, 1, 2, 3, 4, 5, 6, 7];  // TODO this is bad
        let mut key = [0; 32];
        let n = std::num::NonZeroU32::new(100_000).unwrap();
        derive(PBKDF2_HMAC_SHA256, n, &salt, &password.as_bytes()[..], &mut key);
        let unbounaded_key = UnboundKey::new(&CHACHA20_POLY1305, &key).unwrap();
        let less_safe = LessSafeKey::new(unbounaded_key);
        less_safe
    }
}

#[cfg(test)]
mod test {
    use super::*;
    use ring::aead::{Aad, BoundKey, LessSafeKey, Nonce, UnboundKey, OpeningKey, SealingKey, CHACHA20_POLY1305};
    use ring::pbkdf2::{PBKDF2_HMAC_SHA256, derive};
    use ring::rand::SystemRandom;
    use crate::util::*;
    use std::error::Error;
    use std::fs::*;
    use std::path::*;
    use std::result::Result;
    use std::io::*;

    #[test]
    fn encrypt_decrypt() -> Result<(), Box<dyn Error>> {
        init_logger();
        let mut test_path = std::env::current_dir()?;
        test_path.push("test_encrypt_decrypt");
        let test_path_in = Path::new(&test_path).join("in.txt");
        let test_path_temp = Path::new(&test_path).join("temp.encrypt");
        let test_path_out = Path::new(&test_path).join("out.txt");
        write_random_file(&test_path_in, 0.1);

        let mut test_file_in = OpenOptions::new().read(true).write(true).create(true).open(test_path_in)?;
        let mut test_file_temp = OpenOptions::new().read(true).write(true).create(true).open(test_path_temp)?;
        let encrypt = Encrypt::new("hunter2");
        encrypt.encrypt_file(&mut test_file_in, &mut test_file_temp);
        test_file_temp.flush()?;
        test_file_temp.seek(SeekFrom::Start(0))?;
        let mut test_file_out = OpenOptions::new().read(true).write(true).create(true).open(test_path_out)?;
        encrypt.decrypt_file(&mut test_file_temp, &mut test_file_out);

        let mut data_out = Vec::new();
        test_file_out.seek(SeekFrom::Start(0))?;
        test_file_out.read_to_end(&mut data_out)?;
        let mut data_in = Vec::new();
        test_file_in.seek(SeekFrom::Start(0))?;
        test_file_in.read_to_end(&mut data_in)?;
        assert_eq!(data_in, data_out);

        let _ = remove_dir_all(test_path);
        Ok(())
    }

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
}
