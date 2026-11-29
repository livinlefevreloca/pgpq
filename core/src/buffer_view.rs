use crate::error::ErrorKind;
use std::fmt::Debug;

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

    pub fn swallow(&mut self, n: usize) {
        self.consumed += n;
    }
}
