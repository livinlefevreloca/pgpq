use crate::error::ErrorKind;
use std::fmt::Debug;

/// The field length that marks a null value.
pub(crate) const NULL_FIELD_LENGTH: i32 = -1;

pub(crate) struct BufferView<'a> {
    inner: &'a [u8],
    consumed: usize,
}

impl Debug for BufferView<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{:?}", &self.inner[self.consumed..])
    }
}

impl BufferView<'_> {
    pub fn new(inner: &'_ [u8]) -> BufferView<'_> {
        BufferView { inner, consumed: 0 }
    }

    /// Consumes the next N bytes as a fixed-size array.
    pub fn consume_array<const N: usize>(&mut self) -> Result<[u8; N], ErrorKind> {
        let bytes = self
            .inner
            .get(self.consumed..self.consumed + N)
            .ok_or(ErrorKind::IncompleteData)?;
        self.consumed += N;
        let mut array = [0; N];
        array.copy_from_slice(bytes);
        Ok(array)
    }

    pub fn consume_into_u32(&mut self) -> Result<u32, ErrorKind> {
        Ok(u32::from_be_bytes(self.consume_array()?))
    }

    pub fn consume_into_i32(&mut self) -> Result<i32, ErrorKind> {
        Ok(i32::from_be_bytes(self.consume_array()?))
    }

    /// Consumes the length that starts every field in a row: the number of
    /// bytes in its value, or None for a null.
    pub fn consume_field_length(&mut self) -> Result<Option<usize>, ErrorKind> {
        let length = self.consume_into_i32()?;
        if length == NULL_FIELD_LENGTH {
            return Ok(None);
        }

        // Any other negative length is not a length at all.
        usize::try_from(length)
            .map(Some)
            .map_err(|_| ErrorKind::IncompleteData)
    }

    /// Consumes a field of a fixed-size type: its N bytes, or None for a null.
    pub fn consume_fixed_field<const N: usize>(&mut self) -> Result<Option<[u8; N]>, ErrorKind> {
        let Some(length) = self.consume_field_length()? else {
            return Ok(None);
        };

        // A field of another length is not a value of this type.
        if length != N {
            return Err(ErrorKind::IncompleteData);
        }

        self.consume_array().map(Some)
    }

    /// Consumes a variable-size field: its bytes, or None for a null.
    pub fn consume_field(&mut self) -> Result<Option<Vec<u8>>, ErrorKind> {
        match self.consume_field_length()? {
            Some(length) => self.consume_into_vec_n(length).map(Some),
            None => Ok(None),
        }
    }

    pub fn consume_into_vec_n(&mut self, n: usize) -> Result<Vec<u8>, ErrorKind> {
        if self.consumed + n > self.inner.len() {
            return Err(ErrorKind::IncompleteData);
        }
        let data = self.inner[self.consumed..self.consumed + n].to_vec();
        self.consumed += n;
        if data.len() != n {
            return Err(ErrorKind::IncompleteData);
        }
        Ok(data)
    }

    pub fn remaining(&self) -> usize {
        self.inner.len() - self.consumed
    }
}
