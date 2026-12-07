//! File offers: the rules for what a sender may claim about a file.
//!
//! atch keeps no file content: a sender serves the file from where it is (see
//! [`crate::blobs`]), and a receiver writes it wherever `file save` says. What travels in the
//! room is an end-to-end encrypted offer with the file's name, size and hash (see
//! [`crate::wire::Wire::File`]). The sender chooses all three: the content is checked against
//! the hash while it is fetched, the name and size here.

/// Largest file size an offer may claim (sizes are stored as SQLite's signed 64-bit integers).
pub const MAX_SIZE: u64 = i64::MAX as u64;

/// Longest file name kept, in bytes.
const MAX_NAME_LEN: usize = 200;

/// Reduces a sender-supplied name to one safe path component.
///
/// Senders are untrusted: strip directories, refuse `.`/`..`, and replace control characters,
/// so `file save` into a directory can never write outside it.
pub fn sanitize_name(name: &str) -> String {
    let base = name.rsplit(['/', '\\']).next().unwrap_or_default();
    let mut clean: String = base
        .chars()
        .map(|c| if c.is_control() { '_' } else { c })
        .collect();
    if clean.len() > MAX_NAME_LEN {
        let mut cut = MAX_NAME_LEN;
        while !clean.is_char_boundary(cut) {
            cut -= 1;
        }
        clean.truncate(cut);
    }
    if clean.is_empty() || clean == "." || clean == ".." {
        return "file".to_owned();
    }
    clean
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sanitizes_names() {
        assert_eq!(sanitize_name("report.pdf"), "report.pdf");
        assert_eq!(sanitize_name("../../etc/passwd"), "passwd");
        assert_eq!(sanitize_name("C:\\x\\y.txt"), "y.txt");
        assert_eq!(sanitize_name(".."), "file");
        assert_eq!(sanitize_name("dir/"), "file");
        assert_eq!(sanitize_name("a\nb"), "a_b");
        assert_eq!(sanitize_name(&"é".repeat(300)).len(), 200);
    }
}
