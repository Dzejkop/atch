//! Shared helpers for the ecosystem ticket formats.
//!
//! [`Reader`] is the bounds-checked cursor both [`crate::room::RoomTicket`] and
//! [`crate::invite::InviteTicket`] decode with: every field is length-checked,
//! so a hostile ticket cannot over-read or panic the parser.

use iroh_tickets::ParseError;

/// A bounds-checked byte reader over a ticket payload.
pub(crate) struct Reader<'a> {
    bytes: &'a [u8],
    offset: usize,
}

impl<'a> Reader<'a> {
    pub(crate) const fn new(bytes: &'a [u8]) -> Self {
        Self { bytes, offset: 0 }
    }

    pub(crate) fn take(&mut self, len: usize) -> Result<&'a [u8], ParseError> {
        let end = self
            .offset
            .checked_add(len)
            .filter(|end| *end <= self.bytes.len())
            .ok_or_else(|| ParseError::verification_failed("ticket is truncated"))?;
        let slice = &self.bytes[self.offset..end];
        self.offset = end;
        Ok(slice)
    }

    pub(crate) fn finish(self) -> Result<(), ParseError> {
        if self.offset == self.bytes.len() {
            Ok(())
        } else {
            Err(ParseError::verification_failed("ticket has trailing data"))
        }
    }

    pub(crate) fn byte(&mut self) -> Result<u8, ParseError> {
        Ok(self.take(1)?[0])
    }

    pub(crate) fn array32(&mut self) -> Result<[u8; 32], ParseError> {
        let mut array = [0u8; 32];
        array.copy_from_slice(self.take(32)?);
        Ok(array)
    }

    pub(crate) fn u16(&mut self) -> Result<u16, ParseError> {
        let mut raw = [0u8; 2];
        raw.copy_from_slice(self.take(2)?);
        Ok(u16::from_be_bytes(raw))
    }

    pub(crate) fn u32(&mut self) -> Result<u32, ParseError> {
        let mut raw = [0u8; 4];
        raw.copy_from_slice(self.take(4)?);
        Ok(u32::from_be_bytes(raw))
    }
}
