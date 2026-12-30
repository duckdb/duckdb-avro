use super::error::{AvroError, PrefixError, Result};

const MAX_VARINT_BYTES: usize = 10;

/// Reads Avro binary data from a byte slice.
#[derive(Debug, Clone)]
pub struct Decoder<'a> {
    data: &'a [u8],
    pos: usize,
    ran_out: bool,
}

impl<'a> Decoder<'a> {
    pub fn new(data: &'a [u8]) -> Self {
        Decoder {
            data,
            pos: 0,
            ran_out: false,
        }
    }

    pub fn position(&self) -> usize {
        self.pos
    }

    pub fn remaining(&self) -> usize {
        self.data.len() - self.pos
    }

    pub fn is_empty(&self) -> bool {
        self.remaining() == 0
    }

    /// Whether a read failed because it needed more bytes than were left.
    pub fn ran_out(&self) -> bool {
        self.ran_out
    }

    /// Reads a zigzag-encoded variable-length long.
    pub fn read_long(&mut self) -> Result<i64> {
        if let Some(&byte) = self.data.get(self.pos)
            && byte & 0x80 == 0
        {
            self.pos += 1;
            return Ok(i64::from(byte >> 1) ^ -i64::from(byte & 1));
        }
        let rest = &self.data[self.pos.min(self.data.len())..];
        let mut value: u64 = 0;
        for (offset, &byte) in rest.iter().take(MAX_VARINT_BYTES).enumerate() {
            value |= u64::from(byte & 0x7F) << (7 * offset);
            if byte & 0x80 == 0 {
                self.pos += offset + 1;
                return Ok(((value >> 1) as i64) ^ -((value & 1) as i64));
            }
        }
        Err(self.varint_error(rest.len()))
    }

    #[cold]
    fn varint_error(&mut self, available: usize) -> AvroError {
        if available >= MAX_VARINT_BYTES {
            self.pos += MAX_VARINT_BYTES;
            return AvroError::new("Varint too long");
        }
        self.pos += available;
        self.ran_out = true;
        AvroError::new("Cannot read 1 bytes from memory buffer")
    }

    pub fn read_int(&mut self) -> Result<i32> {
        let value = self.read_long()?;
        i32::try_from(value).map_err(|_| AvroError::new("Varint out of range for int type"))
    }

    /// Reads one byte; any non-zero value is true.
    pub fn read_boolean(&mut self) -> Result<bool> {
        Ok(self.read_fixed(1)?[0] != 0)
    }

    pub fn read_float(&mut self) -> Result<f32> {
        let bytes = self.read_fixed(4)?;
        Ok(f32::from_le_bytes([bytes[0], bytes[1], bytes[2], bytes[3]]))
    }

    pub fn read_double(&mut self) -> Result<f64> {
        let mut bytes = [0u8; 8];
        bytes.copy_from_slice(self.read_fixed(8)?);
        Ok(f64::from_le_bytes(bytes))
    }

    /// Reads a long length followed by that many bytes (also used for strings).
    pub fn read_bytes(&mut self) -> Result<&'a [u8]> {
        let len = self.read_long().prefixed("Cannot read bytes length: ")?;
        let len = usize::try_from(len).map_err(|_| AvroError::new("Invalid bytes value length"))?;
        self.read_fixed(len)
    }

    pub fn read_fixed(&mut self, size: usize) -> Result<&'a [u8]> {
        if self.remaining() < size {
            self.ran_out = true;
            return Err(AvroError::new(format!(
                "Cannot read {size} bytes from memory buffer"
            )));
        }

        let bytes = &self.data[self.pos..self.pos + size];
        self.pos += size;
        Ok(bytes)
    }

    pub fn skip(&mut self, len: usize) -> Result<()> {
        if self.remaining() < len {
            return Err(AvroError::new(format!(
                "Cannot skip {len} bytes in memory buffer"
            )));
        }
        self.pos += len;
        Ok(())
    }
}

/// Appends the Avro binary encoding of values to a byte buffer.
pub trait AvroWrite {
    /// Appends a zigzag-encoded variable-length long.
    fn write_long(&mut self, value: i64);
    fn write_int(&mut self, value: i32);
    fn write_boolean(&mut self, value: bool);
    fn write_float(&mut self, value: f32);
    fn write_double(&mut self, value: f64);
    /// Appends a long length followed by the bytes (also used for strings).
    fn write_bytes(&mut self, value: &[u8]);
}

impl AvroWrite for Vec<u8> {
    fn write_long(&mut self, value: i64) {
        let mut n = ((value << 1) ^ (value >> 63)) as u64;
        while n & !0x7F != 0 {
            self.push((n as u8 & 0x7F) | 0x80);
            n >>= 7;
        }
        self.push(n as u8);
    }

    fn write_int(&mut self, value: i32) {
        self.write_long(i64::from(value));
    }

    fn write_boolean(&mut self, value: bool) {
        self.push(u8::from(value));
    }

    fn write_float(&mut self, value: f32) {
        self.extend_from_slice(&value.to_le_bytes());
    }

    fn write_double(&mut self, value: f64) {
        self.extend_from_slice(&value.to_le_bytes());
    }

    fn write_bytes(&mut self, value: &[u8]) {
        self.write_long(value.len() as i64);
        self.extend_from_slice(value);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn encoded(value: i64) -> Vec<u8> {
        let mut out = Vec::new();
        out.write_long(value);
        out
    }

    #[test]
    fn long_known_encodings() {
        assert_eq!(encoded(0), [0x00]);
        assert_eq!(encoded(-1), [0x01]);
        assert_eq!(encoded(1), [0x02]);
        assert_eq!(encoded(-64), [0x7F]);
        assert_eq!(encoded(64), [0x80, 0x01]);
        assert_eq!(encoded(i64::MAX).len(), 10);
        assert_eq!(
            encoded(i64::MIN),
            [0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0x01]
        );
    }

    #[test]
    fn long_round_trip_and_size() {
        let values = [
            0,
            1,
            -1,
            63,
            64,
            -64,
            -65,
            8191,
            8192,
            i64::from(i32::MAX),
            i64::from(i32::MIN),
            1 << 40,
            -(1 << 40),
            i64::MAX,
            i64::MIN,
        ];
        for value in values {
            let bytes = encoded(value);
            let mut decoder = Decoder::new(&bytes);
            assert_eq!(decoder.read_long().unwrap(), value);
            assert!(decoder.is_empty());
        }
    }

    #[test]
    fn varint_too_long() {
        let bytes = [0x80u8; 11];
        let err = Decoder::new(&bytes).read_long().unwrap_err();
        assert_eq!(err.message, "Varint too long");
    }

    #[test]
    fn varint_truncated() {
        let err = Decoder::new(&[0x80, 0x80]).read_long().unwrap_err();
        assert_eq!(err.message, "Cannot read 1 bytes from memory buffer");
        let err = Decoder::new(&[]).read_long().unwrap_err();
        assert_eq!(err.message, "Cannot read 1 bytes from memory buffer");
    }

    #[test]
    fn int_range() {
        let mut out = Vec::new();
        out.write_int(i32::MIN);
        out.write_long(i64::from(i32::MAX) + 1);
        let mut decoder = Decoder::new(&out);
        assert_eq!(decoder.read_int().unwrap(), i32::MIN);
        assert_eq!(
            decoder.read_int().unwrap_err().message,
            "Varint out of range for int type"
        );
    }

    #[test]
    fn primitives_round_trip() {
        let mut out = Vec::new();
        out.write_boolean(true);
        out.write_boolean(false);
        out.write_float(1.5);
        out.write_double(-2.25);
        out.write_bytes(b"hello");
        out.write_bytes(b"");
        out.extend_from_slice(b"fix");
        let mut decoder = Decoder::new(&out);
        assert!(decoder.read_boolean().unwrap());
        assert!(!decoder.read_boolean().unwrap());
        assert_eq!(decoder.read_float().unwrap(), 1.5);
        assert_eq!(decoder.read_double().unwrap(), -2.25);
        assert_eq!(decoder.read_bytes().unwrap(), b"hello");
        assert_eq!(decoder.read_bytes().unwrap(), b"");
        assert_eq!(decoder.position(), out.len() - 3);
        assert_eq!(decoder.remaining(), 3);
        assert_eq!(decoder.read_fixed(3).unwrap(), b"fix");
        assert!(decoder.is_empty());
    }

    #[test]
    fn boolean_non_zero_is_true() {
        assert!(Decoder::new(&[0x02]).read_boolean().unwrap());
    }

    #[test]
    fn little_endian_floats() {
        assert_eq!(Decoder::new(&[0, 0, 0x80, 0x3F]).read_float().unwrap(), 1.0);
        assert_eq!(
            Decoder::new(&[0, 0, 0, 0, 0, 0, 0xF0, 0x3F])
                .read_double()
                .unwrap(),
            1.0
        );
    }

    #[test]
    fn bytes_errors() {
        assert_eq!(
            Decoder::new(&[0x80]).read_bytes().unwrap_err().message,
            "Cannot read bytes length: Cannot read 1 bytes from memory buffer"
        );
        assert_eq!(
            Decoder::new(&[0x01]).read_bytes().unwrap_err().message,
            "Invalid bytes value length"
        );
        assert_eq!(
            Decoder::new(&[0x06, b'a'])
                .read_bytes()
                .unwrap_err()
                .message,
            "Cannot read 3 bytes from memory buffer"
        );
    }

    #[test]
    fn short_reads() {
        let mut decoder = Decoder::new(&[1, 2, 3]);
        assert_eq!(
            decoder.read_double().unwrap_err().message,
            "Cannot read 8 bytes from memory buffer"
        );
        assert_eq!(
            decoder.skip(4).unwrap_err().message,
            "Cannot skip 4 bytes in memory buffer"
        );
        decoder.skip(3).unwrap();
        assert!(decoder.is_empty());
        assert!(decoder.read_fixed(0).unwrap().is_empty());
    }

    #[test]
    fn ran_out_is_set_by_reads_past_the_end() {
        let mut decoder = Decoder::new(&[0x02]);
        decoder.read_long().unwrap();
        assert!(!decoder.ran_out());
        decoder.read_long().unwrap_err();
        assert!(decoder.ran_out() && decoder.is_empty());

        let mut decoder = Decoder::new(&[0x80, 0x80]);
        decoder.read_long().unwrap_err();
        assert!(decoder.ran_out() && decoder.is_empty());

        let mut decoder = Decoder::new(&[0x06, b'a']);
        decoder.read_bytes().unwrap_err();
        assert!(decoder.ran_out() && !decoder.is_empty());

        // Errors about the values themselves, and skips, leave it unset
        let mut decoder = Decoder::new(&[0x80; 11]);
        decoder.read_long().unwrap_err();
        assert!(!decoder.ran_out());
        let mut decoder = Decoder::new(&[0x01]);
        decoder.read_bytes().unwrap_err();
        assert!(!decoder.ran_out());
        let mut decoder = Decoder::new(&[]);
        decoder.skip(1).unwrap_err();
        assert!(!decoder.ran_out());
    }
}
