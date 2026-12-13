use kaspa_utxoindex::model::CompactUtxoEntry;
use kaspa_utxoindex::stores::script_public_keys::{
    DAA_SCORE_KEY_SIZE, TRANSACTION_OUTPOINT_KEY_SIZE,
};

/// UTXO amount plus the DAA score of the block that created it.
///
/// rusty-kaspa moved `block_daa_score` out of `CompactUtxoEntry` and into the
/// utxoindex key: `script_public_key_bucket | daa_score (u64 BE) | outpoint`.
#[derive(Clone, Copy, Debug)]
pub struct UtxoWithDaa {
    pub amount: u64,
    pub block_daa_score: u64,
}

impl UtxoWithDaa {
    pub fn from_db(key: &[u8], utxo: &CompactUtxoEntry) -> Self {
        Self {
            amount: utxo.amount,
            block_daa_score: daa_score_from_key(key),
        }
    }
}

/// Reads the DAA score from a raw utxoindex key.
pub fn daa_score_from_key(key: &[u8]) -> u64 {
    let end = key.len() - TRANSACTION_OUTPOINT_KEY_SIZE;
    let start = end - DAA_SCORE_KEY_SIZE;
    u64::from_be_bytes(key[start..end].try_into().unwrap())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn reads_daa_score_between_bucket_and_outpoint() {
        let bucket = vec![0u8, 0, 0x20, 0xaa, 0xbb, 0xcc];
        let daa: u64 = 123_456_789_012;
        let outpoint = vec![7u8; TRANSACTION_OUTPOINT_KEY_SIZE];
        let mut key = bucket.clone();
        key.extend_from_slice(&daa.to_be_bytes());
        key.extend_from_slice(&outpoint);
        assert_eq!(daa_score_from_key(&key), daa);
        assert_eq!(
            &key[..key.len() - DAA_SCORE_KEY_SIZE - TRANSACTION_OUTPOINT_KEY_SIZE],
            &bucket[..]
        );
    }
}
