#[derive(Debug, Clone)]
pub struct Bitfield(Vec<u8>);

impl Bitfield {
    pub fn new(length_in_bits: usize) -> Self {
        let byte_length = (length_in_bits + 7) / 8; // Round up to nearest byte
        Bitfield(vec![0; byte_length])
    }

    pub fn from_bytes(bytes: &[u8]) -> Self {
        Bitfield(bytes.to_vec())
    }

    pub fn has_piece(&self, index: usize) -> bool {
        let byte_index = index / 8;
        let offset = index % 8;

        if byte_index >= self.0.len() {
            return false;
        }

        // Check if the bit at position (7 - offset) is set
        (self.0[byte_index] >> (7 - offset)) & 1 != 0
    }

    pub fn set_piece(&mut self, index: usize) {
        let byte_index = index / 8;
        let offset = index % 8;

        // Silently discard invalid indices
        if byte_index >= self.0.len() {
            return;
        }

        // Set the bit at position (7 - offset)
        self.0[byte_index] |= 1 << (7 - offset);
    }

    pub fn len(&self) -> usize {
        self.0.len() * 8
    }

    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    pub fn as_bytes(&self) -> &[u8] {
        &self.0
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_bitfield_creation() {
        let bf = Bitfield::new(10);
        assert_eq!(bf.len(), 16); // 10 bits rounded up to 2 bytes (16 bits)
        // is_empty() checks if the internal vector is empty, not if all bits are unset
        assert!(!bf.is_empty()); // Vector has 2 bytes, so not empty
    }

    #[test]
    fn test_set_and_has_piece() {
        let mut bf = Bitfield::new(8);
        assert!(!bf.has_piece(0));
        assert!(!bf.has_piece(5));

        bf.set_piece(5);
        assert!(bf.has_piece(5));
        assert!(!bf.has_piece(0));
    }

    #[test]
    fn test_out_of_bounds() {
        let bf = Bitfield::new(8);
        assert!(!bf.has_piece(100)); // Out of bounds should return false
    }
}