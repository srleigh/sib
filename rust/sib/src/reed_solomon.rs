use crate::util::{DATA_SHARDS, PARITY_SHARDS};
use reed_solomon_erasure::galois_8::ReedSolomon;
use reed_solomon_erasure::shards;

pub struct RSEnoder {
    encoder: ReedSolomon,
}

impl RSEnoder {
    pub fn new() -> RSEnoder {
        RSEnoder {
            encoder: ReedSolomon::new(DATA_SHARDS, PARITY_SHARDS).unwrap(),
        }
    }

    pub fn encode(&self, v_in: &Vec<u8>) -> Vec<Vec<u8>> {
        let mut v_with_parity = v_in.clone();
        v_with_parity.append(&mut vec![0; v_in.len()]);
        let mut shards: Vec<Vec<u8>> = v_with_parity
            .chunks(v_with_parity.len() / 8)
            .map(|v| v.to_vec())
            .collect();
        self.encoder.encode(&mut shards).unwrap();
        shards
    }

    pub fn decode(&self, shards_in: &Vec<Option<Vec<u8>>>) -> Vec<u8> {
        let mut shards = shards_in.clone();
        let missing_shards = shards.iter().filter(|x| !x.is_some()).count();
        if missing_shards > PARITY_SHARDS {
            panic!(
                "Missing too many shards to reconstruct.  Parity shards: {}, missing shards: {}",
                PARITY_SHARDS, missing_shards
            );
        }
        self.encoder.reconstruct(&mut shards).unwrap();
        let result: Vec<_> = shards.into_iter().filter_map(|x| x).collect();
        let mut out: Vec<u8> = result.into_iter().flatten().collect();
        out = out[0..out.len() / 2].to_vec(); // discard parity
        out
    }
}

#[cfg(test)]
mod test {
    use super::*;

    #[test]
    fn encode_decode_simple() {
        let _encoder = RSEnoder::new();
        let test_vec = vec![0, 1, 2, 3, 4, 5, 6, 7, 0, 1, 2, 3, 4, 5, 6, 7];
        let shards_encoded = _encoder.encode(&test_vec);
        let shards: Vec<_> = shards_encoded.iter().cloned().map(Some).collect();
        let out_vec = _encoder.decode(&shards);
        assert_eq!(test_vec, out_vec);
    }

    #[test]
    fn example_test() {
        let r = ReedSolomon::new(3, 2).unwrap(); // 3 data shards, 2 parity shards

        let mut master_copy = shards!(
            [0, 1, 2, 3],
            [4, 5, 6, 7],
            [8, 9, 10, 11],
            [0, 0, 0, 0], // last 2 rows are parity hards
            [0, 0, 0, 0]
        );

        // Construct the parity shards
        r.encode(&mut master_copy).unwrap();

        // Make a copy and transform it into option shards arrangement
        // for feeding into reconstruct_shards
        let mut shards: Vec<_> = master_copy.iter().cloned().map(Some).collect();

        // We can remove up to 2 shards, which may be data or parity shards
        shards[0] = None;
        shards[4] = None;

        // Try to reconstruct missing shards
        r.reconstruct(&mut shards).unwrap();

        // Convert back to normal shard arrangement
        let result: Vec<_> = shards.into_iter().filter_map(|x| x).collect();

        assert!(r.verify(&result).unwrap());
        assert_eq!(master_copy, result);
    }
}
