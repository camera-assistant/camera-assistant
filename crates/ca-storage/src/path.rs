//! Paths of files on a location.

use std::fmt;

use crate::{Error, Result};

/// The path of a file or folder, relative to a location's root and separated by `/`.
///
/// It can never leave the root. Names that start with a dot are refused, because a location keeps
/// those for files of its own, such as one that is not complete yet.
#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct RelPath(String);

impl RelPath {
    pub fn new(path: impl Into<String>) -> Result<Self> {
        let path = path.into();
        // An absolute path starts with an empty name, and `.` and `..` start with a dot.
        let valid = |name: &str| !name.is_empty() && !name.starts_with('.') && !name.contains('\0');
        if path.split('/').all(valid) {
            Ok(Self(path))
        } else {
            Err(Error::Path(path))
        }
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl fmt::Display for RelPath {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn relative_paths_are_accepted_unchanged() {
        for path in ["events", "recordings/cam/main/2030/01/02/03/1.video.mp4"] {
            assert_eq!(RelPath::new(path).unwrap().as_str(), path);
        }
    }

    #[test]
    fn paths_that_could_leave_the_root_or_name_a_hidden_file_are_refused() {
        for path in [
            "",
            "/",
            "/etc/passwd",
            "..",
            "../a",
            "a/../b",
            "a/..",
            "./a",
            "a//b",
            "a/",
            "a/.b.partial",
            ".camera-assistant",
            "a\0b",
        ] {
            assert!(
                matches!(RelPath::new(path), Err(Error::Path(refused)) if refused == path),
                "{path:?}"
            );
        }
    }
}
