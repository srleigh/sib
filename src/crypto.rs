use data_encoding::BASE32_NOPAD;
use log::error;
use ring::aead::{Aad, LessSafeKey, Nonce, UnboundKey, CHACHA20_POLY1305};
use ring::pbkdf2::{derive, PBKDF2_HMAC_SHA256};
use ring::signature::KeyPair;
use std::fs::File;
use std::io::{Read, Write};
use std::path::Path;

/// Encryption tag length
const TAG_LEN: usize = 16;

/// Encryption nonce length
const NONCE_LEN: usize = 12;

/// Maximum size of encrypted block of data
const ENCRYPTED_BLOCK_SIZE: usize = 1024 * 32;

/// Max amount of data to encrypt at once.
/// RAM usage during encryption/decryption will be about this many bytes.
const MAX_ENCRYPTION_BYTES: usize = ENCRYPTED_BLOCK_SIZE - TAG_LEN - NONCE_LEN;

/// Generate a random nonce
///
/// Only intermediate solution because:
///  - Does not protect against replay attacks.
///  - Weakend by birthday paradox
pub fn random_nonce() -> [u8; NONCE_LEN] {
    let mut nonce = [0_u8; NONCE_LEN];
    use rand::Rng;
    let mut rng = rand::thread_rng();
    for b in nonce.iter_mut() {
        *b = rng.gen();
    }
    nonce
}

/// Maintains two keys
///
/// One for encrypting and decrypting shards quickly.
/// One for signing account commands to other peers.
///
/// A single password is used as seed for both keys.
pub struct Crypto {
    key_encrypt: LessSafeKey,
    signing_key_pair: ring::signature::Ed25519KeyPair,
    seed: [u8; 32],
}

impl Crypto {
    pub fn new<S: AsRef<str>>(password: S) -> Crypto {
        let seed = Crypto::derive_seed(password.as_ref());
        Crypto::new_from_seed(seed)
    }

    fn new_from_seed(seed: [u8; 32]) -> Crypto {
        let (key_encrypt, signing_key_pair) = Crypto::derive_keys(&seed);
        let tag_len = key_encrypt.algorithm().tag_len();
        assert!(tag_len == TAG_LEN);
        let nonce_len = key_encrypt.algorithm().nonce_len();
        assert!(nonce_len == NONCE_LEN);
        Crypto {
            key_encrypt,
            signing_key_pair,
            seed,
        }
    }

    /// How many nonces will be required to encrypt a file of this size
    pub fn nonces_required(size: u64) -> u64 {
        size % (MAX_ENCRYPTION_BYTES as u64)
    }

    /// Size of data once encrypted
    pub fn encrypted_size(size: u64) -> u64 {
        size + TAG_LEN as u64 + NONCE_LEN as u64
    }

    /// Must append returned tag and nonce to end of data for decryption
    pub fn encrypt(&self, data: &mut [u8], nonce_in: u128) -> ([u8; TAG_LEN], [u8; NONCE_LEN]) {
        let mut nonce = [0_u8; NONCE_LEN];
        // keep only 12 least significant bytes
        for i in 0..NONCE_LEN {
            nonce[i] = nonce_in.to_le_bytes()[i];
        }
        let n = Nonce::assume_unique_for_key(nonce);

        let tag = self
            .key_encrypt
            .seal_in_place_separate_tag(n, Aad::empty(), data)
            .unwrap();
        let mut out = [0_u8; TAG_LEN];
        for i in 0..TAG_LEN {
            out[i] = tag.as_ref()[i];
        }
        return (out, nonce);
    }

    /// Decrypt data in place
    ///
    /// Assumes the encryption tag and nonce was appended to data.
    /// Output is adjusted to remove tag and nonce.
    pub fn decrypt<'in_out>(&self, data: &'in_out mut [u8]) -> &'in_out mut [u8] {
        let len_data = data.len();
        let mut nonce = [0_u8; 12];
        let data_offset = len_data - NONCE_LEN;
        for i in 0..NONCE_LEN {
            nonce[i] = data[i + data_offset];
        }
        let n = Nonce::assume_unique_for_key(nonce);

        let ref mut data_less_nonce = &mut data[0..(len_data - NONCE_LEN)];
        let _ = self
            .key_encrypt
            .open_in_place(n, Aad::empty(), data_less_nonce)
            .unwrap();
        return &mut data[0..(len_data - TAG_LEN - NONCE_LEN)];
    }

    /// Encrypt a from a reader piece by piece using little RAM
    ///
    /// Must be decrypted with self.decrypt_file().
    /// Return number of bytes written, 0 if error.
    pub fn encrypt_reader<SR: std::io::Read>(&self, reader_in: &mut SR, f_out: &mut File) -> usize {
        let mut data = [0_u8; ENCRYPTED_BLOCK_SIZE];
        let mut out_size = 0_usize;
        loop {
            let block_size = self.encrypt_reader_block(reader_in, &mut data);
            if block_size == 0 {
                break;
            }
            f_out.write(&data[0..block_size]).unwrap();
            out_size += block_size;
        }
        out_size
    }

    /// Encrypt one block of data from reader
    ///
    /// Return bytes in resulting block, 0 if error
    pub fn encrypt_reader_block<Reader: std::io::Read>(
        &self,
        reader_in: &mut Reader,
        block: &mut [u8; ENCRYPTED_BLOCK_SIZE],
    ) -> usize {
        let mut out_size = 0_usize;
        let mut block_bytes_read = 0;
        loop {
            // read() may return less than MAX_ENCRYPTION_BYTES even though more bytes may be
            // readable.  We try to keep reading until that block is full, or we get 0 bytes
            // (EOF).
            let bytes_read = match reader_in.read(&mut block[block_bytes_read..MAX_ENCRYPTION_BYTES]) {
                Ok(b) => b,
                Err(e) => {
                    error!("Error encrypting file.\nError: {:?}", e);
                    return 0_usize; // TODO return better error
                }
            };
            block_bytes_read += bytes_read;
            if block_bytes_read == 0 && bytes_read == 0 {
                return out_size;
            }
            if block_bytes_read == MAX_ENCRYPTION_BYTES || bytes_read == 0 {
                break;
            }
        }
        let (tag, nonce_out) = self.encrypt(&mut block[0..block_bytes_read], 0_u128); // TODO useless nonce
        for idx in 0..TAG_LEN {
            block[block_bytes_read + idx] = tag[idx];
        }
        for idx in 0..NONCE_LEN {
            block[block_bytes_read + TAG_LEN + idx] = nonce_out[idx];
        }
        out_size += block_bytes_read + tag.len() + nonce_out.len();
        out_size
    }

    /// Decrypt a file piece by piece using little RAM
    ///
    /// Must be encrypted with self.encrypt_file()
    pub fn decrypt_file(&self, f_in: &mut File, f_out: &mut File) {
        let mut data = [0_u8; ENCRYPTED_BLOCK_SIZE];
        loop {
            let bytes_read = match f_in.read(&mut data[..]) {
                Ok(b) => b,
                Err(e) => {
                    error!("Error encrypting file.\nError: {:?}", e);
                    return;
                }
            };
            if bytes_read == 0 {
                break;
            }
            let decrypted = self.decrypt(&mut data[0..bytes_read]);
            f_out.write(&decrypted).unwrap();
        }
    }

    fn derive_seed(password: &str) -> [u8; 32] {
        let salt = [
            194, 236, 73, 130, 186, 100, 254, 193, 171, 44, 188, 198, 131, 138, 24, 68,
        ];
        let mut seed = [0; 32];
        //        TODO comment back in
        //        #[cfg(not(test))]
        //        let iterations = 500_000;  // really slow for testing
        //        #[cfg(test)]
        let iterations = 10;
        let n = std::num::NonZeroU32::new(iterations).unwrap();
        derive(PBKDF2_HMAC_SHA256, n, &salt, &password.as_bytes()[..], &mut seed);
        seed
    }

    fn derive_keys(seed: &[u8]) -> (LessSafeKey, ring::signature::Ed25519KeyPair) {
        let unbounaded_key = UnboundKey::new(&CHACHA20_POLY1305, &seed).unwrap();
        let less_safe = LessSafeKey::new(unbounaded_key);
        let key_pair = ring::signature::Ed25519KeyPair::from_seed_unchecked(&seed).unwrap();
        (less_safe, key_pair)
    }

    pub fn sign(&self, message: &[u8]) -> Vec<u8> {
        self.signing_key_pair.sign(message).as_ref().to_vec()
    }

    pub fn verify(raw_public_key: &[u8], message: &[u8], signature: &[u8]) -> bool {
        let public_key = ring::signature::UnparsedPublicKey::new(&ring::signature::ED25519, raw_public_key);
        public_key.verify(message, signature).is_ok()
    }

    pub fn raw_public_key(&self) -> Vec<u8> {
        self.signing_key_pair.public_key().as_ref().to_vec()
    }

    pub fn pub_hex(&self) -> String {
        BASE32_NOPAD.encode(&self.raw_public_key())
    }

    /// Save seed to seed.json into parent_path
    ///
    /// Only need to save seed, the rest can be derived
    pub fn save(&self, parent_path: &Path) {
        let seed_path = Path::new(parent_path).join("seed.json");
        let seed_string = BASE32_NOPAD.encode(&self.seed);
        let _ = crate::util::write_to_json(&seed_string, &seed_path);
    }

    /// Load seed from seed.json found in parent_path
    ///
    /// Keys are derived from seed
    pub fn load(parent_path: &Path) -> Crypto {
        let seed_path = Path::new(parent_path).join("seed.json");
        let seed_string: String = crate::util::read_from_json(&seed_path).unwrap();
        let seed_vec: Vec<u8> = BASE32_NOPAD.decode(&seed_string.as_bytes()).unwrap();
        assert!(seed_vec.len() == 32);
        let mut seed = [0_u8; 32];
        for (idx, val) in seed_vec.iter().enumerate() {
            seed[idx] = *val;
        }
        Crypto::new_from_seed(seed)
    }
}

pub struct EncryptReader<'a, FromReader: std::io::Read> {
    crypto: &'a Crypto,
    encrypted_block: [u8; ENCRYPTED_BLOCK_SIZE],
    encrypted_block_start: usize,
    encrypted_block_len: usize,
    from_reader: FromReader,
}

impl<'a, FromReader: std::io::Read> EncryptReader<'a, FromReader> {
    pub fn new(crypto: &'a Crypto, from_reader: FromReader) -> EncryptReader<FromReader> {
        EncryptReader {
            crypto,
            encrypted_block: [0_u8; ENCRYPTED_BLOCK_SIZE],
            encrypted_block_start: 0_usize,
            encrypted_block_len: 0_usize,
            from_reader,
        }
    }
}

impl<FromReader: std::io::Read> std::io::Read for EncryptReader<'_, FromReader> {
    fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
        // encrypt another block if current one is empty
        if self.encrypted_block_start >= self.encrypted_block_len {
            self.encrypted_block_start = 0;
            self.encrypted_block_len = self
                .crypto
                .encrypt_reader_block(&mut self.from_reader, &mut self.encrypted_block);
        }
        // copy from encrypted_block to output buffer
        if self.encrypted_block_start < self.encrypted_block_len {
            let mut bytes_written = 0_usize;
            while bytes_written < buf.len() && self.encrypted_block_start < self.encrypted_block_len {
                buf[bytes_written] = self.encrypted_block[self.encrypted_block_start];
                bytes_written += 1;
                self.encrypted_block_start += 1;
            }
            return Ok(bytes_written);
        }
        Ok(0)
    }
}

#[cfg(test)]
mod test {
    use super::*;
    use crate::util::*;
    use ring::aead::{Aad, LessSafeKey, Nonce, UnboundKey, CHACHA20_POLY1305};
    use ring::pbkdf2::{derive, PBKDF2_HMAC_SHA256};
    use ring::rand::SystemRandom;
    use ring::*;
    use std::error::Error;
    use std::fs::*;
    use std::io::*;
    use std::result::Result;

    #[test]
    fn encrypt_decrypt() -> Result<(), Box<dyn Error>> {
        init_logger();
        let mut test_path = std::env::current_dir()?;
        test_path.push("test_encrypt_decrypt");
        let _ = remove_dir_all(&test_path);
        let test_path_in = Path::new(&test_path).join("in.txt");
        let test_path_temp = Path::new(&test_path).join("temp.encrypt");
        let test_path_out = Path::new(&test_path).join("out.txt");
        write_random_file(&test_path_in, MAX_ENCRYPTION_BYTES as f32 * 3_f32 / 1024_f32);

        let mut test_file_in = new_io_file(&test_path_in)?;
        let mut test_file_temp = new_io_file(&test_path_temp)?;
        let encrypt = Crypto::new("hunter2");
        encrypt.encrypt_reader(&mut test_file_in, &mut test_file_temp);
        test_file_temp.flush()?;
        test_file_temp.seek(SeekFrom::Start(0))?;
        let mut test_file_out = new_io_file(&test_path_out)?;
        encrypt.decrypt_file(&mut test_file_temp, &mut test_file_out);

        let mut data_out = Vec::new();
        test_file_out.seek(SeekFrom::Start(0))?;
        test_file_out.read_to_end(&mut data_out)?;
        let mut data_in = Vec::new();
        test_file_in.seek(SeekFrom::Start(0))?;
        test_file_in.read_to_end(&mut data_in)?;
        assert_eq!(data_in.len(), data_out.len());
        assert_eq!(data_in, data_out);

        let _ = remove_dir_all(test_path);
        Ok(())
    }

    #[test]
    fn sign_verify() -> Result<(), Box<dyn Error>> {
        init_logger();
        let crypto = Crypto::new("hunter2");
        const MESSAGE: &[u8] = b"hello, world";
        let sig = crypto.sign(MESSAGE);
        let raw_public_key = crypto.raw_public_key();
        let verified = Crypto::verify(&raw_public_key[..], MESSAGE, &sig[..]);
        assert!(verified);
        Ok(())
    }

    #[test]
    fn ring_encryption_example() -> Result<(), Box<dyn Error>> {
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

        // Crypto data into in_out variable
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
    fn ring_signature_example() -> Result<(), Box<dyn Error>> {
        // Example taken mostly from
        // https://briansmith.org/rustdoc/ring/signature/index.html#signing-and-verifying-with-ed25519

        // Generate a key pair in PKCS#8 (v2) format.
        let rng = SystemRandom::new();
        let pkcs8_bytes = signature::Ed25519KeyPair::generate_pkcs8(&rng).unwrap();

        // Normally the application would store the PKCS#8 file persistently. Later
        // it would read the PKCS#8 file from persistent storage to use it.

        let key_pair = signature::Ed25519KeyPair::from_pkcs8(pkcs8_bytes.as_ref()).unwrap();

        const MESSAGE: &[u8] = b"hello, world";
        let sig = key_pair.sign(MESSAGE);

        // Normally an application would extract the bytes of the signature and
        // send them in a protocol message to the peer(s). Here we just get the
        // public key key directly from the key pair.
        let peer_public_key_bytes = key_pair.public_key().as_ref();

        // Verify the signature of the message using the public key. Normally the
        // verifier of the message would parse the inputs to this code out of the
        // protocol message(s) sent by the signer.
        let peer_public_key = signature::UnparsedPublicKey::new(&signature::ED25519, peer_public_key_bytes);
        let verified = peer_public_key.verify(MESSAGE, sig.as_ref()).is_ok();
        assert!(verified);
        Ok(())
    }
}
