use std::{
    collections::HashSet,
    ffi::{OsStr, OsString},
    fs::{self, Metadata},
    io,
    os::unix::{ffi::OsStrExt, fs::MetadataExt},
    path::{Path, PathBuf},
};

use serde::{Deserialize, Serialize};

/// Paths are `OsString`s because serde refuses a `PathBuf` that is not UTF-8.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct Manifest {
    /// Parents come before their children; the first node is the added file or folder.
    pub nodes: Vec<Node>,
    /// What could not be read.
    pub missing: Vec<OsString>,
    /// How many symlinks and special files were left out.
    pub skipped: u64,
}

impl Manifest {
    /// The size of all files in bytes.
    pub fn total(&self) -> u64 {
        self.nodes
            .iter()
            .map(Node::size)
            .fold(0, u64::saturating_add)
    }
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct Node {
    /// Relative, starting with the name of the added file or folder.
    pub path: OsString,
    pub kind: Kind,
    /// Seconds and nanoseconds since the Unix epoch.
    pub modified: (i64, i64),
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub enum Kind {
    File { size: u64, executable: bool },
    Folder,
}

impl Node {
    pub fn size(&self) -> u64 {
        match self.kind {
            Kind::File { size, .. } => size,
            Kind::Folder => 0,
        }
    }
}

#[derive(Debug, PartialEq)]
pub struct InvalidManifest;

pub fn scan(path: &Path) -> io::Result<Manifest> {
    let unsupported = |reason| io::Error::new(io::ErrorKind::InvalidInput, reason);
    let name = path
        .file_name()
        .ok_or_else(|| unsupported("it has no name"))?;
    let root = node(name.into(), &fs::metadata(path)?)
        .ok_or_else(|| unsupported("it is not a file or folder"))?;
    let mut manifest = Manifest::default();
    let mut folders = Vec::from_iter((root.kind == Kind::Folder).then(|| PathBuf::from(name)));
    manifest.nodes.push(root);
    let parent = path.parent().unwrap_or(path);
    while let Some(folder) = folders.pop() {
        let children = match fs::read_dir(parent.join(&folder)) {
            Ok(children) => children,
            Err(error) if folder == name => return Err(error),
            Err(_) => {
                manifest.missing.push(folder.into());
                continue;
            }
        };
        for child in children {
            let Ok(child) = child else {
                manifest.missing.push(folder.into());
                break;
            };
            let path = folder.join(child.file_name());
            match child
                .metadata()
                .map(|metadata| node(path.clone().into(), &metadata))
            {
                Ok(Some(node)) => {
                    if node.kind == Kind::Folder {
                        folders.push(path);
                    }
                    manifest.nodes.push(node);
                }
                Ok(None) => manifest.skipped += 1,
                Err(_) => manifest.missing.push(path.into()),
            }
        }
    }
    Ok(manifest)
}

/// Nothing if it is neither a file nor a folder.
pub fn node(path: OsString, metadata: &Metadata) -> Option<Node> {
    let kind = if metadata.is_dir() {
        Kind::Folder
    } else if metadata.is_file() {
        Kind::File {
            size: metadata.len(),
            executable: metadata.mode() & 0o111 != 0,
        }
    } else {
        return None;
    };
    Some(Node {
        path,
        kind,
        modified: (metadata.mtime(), metadata.mtime_nsec()),
    })
}

/// Whether it names an entry of a folder.
pub fn is_name(name: &OsStr) -> bool {
    let name = name.as_bytes();
    !matches!(name, b"" | b"." | b"..") && !name.contains(&b'/') && !name.contains(&0)
}

/// Checks a manifest from the other PC, which must not name anything outside the added file or folder.
pub fn validate(manifest: &Manifest) -> Result<(), InvalidManifest> {
    let mut seen = HashSet::new();
    let mut folders = HashSet::new();
    for (index, node) in manifest.nodes.iter().enumerate() {
        let path = node.path.as_bytes();
        let (parent, name) = match path.iter().rposition(|byte| *byte == b'/') {
            Some(slash) => (Some(&path[..slash]), &path[slash + 1..]),
            None => (None, path),
        };
        let has_parent = match parent {
            Some(parent) => folders.contains(parent),
            None => index == 0,
        };
        if !has_parent || !is_name(OsStr::from_bytes(name)) || !seen.insert(path) {
            return Err(InvalidManifest);
        }
        if node.kind == Kind::Folder {
            folders.insert(path);
        }
    }
    if manifest.nodes.is_empty() {
        Err(InvalidManifest)
    } else {
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use std::os::unix::fs::{PermissionsExt, symlink};

    use super::*;
    use crate::testing::Scratch;

    fn paths(manifest: &Manifest) -> Vec<&OsStr> {
        let mut paths: Vec<_> = manifest.nodes.iter().map(|node| &*node.path).collect();
        paths.sort();
        paths
    }

    #[test]
    fn scan_keeps_non_utf8_names() {
        let scratch = Scratch::new();
        let folder = scratch.join("photos");
        fs::create_dir(&folder).unwrap();
        fs::write(folder.join(OsStr::from_bytes(b"\xff\xfe.jpg")), "x").unwrap();

        let manifest = scan(&folder).unwrap();

        assert_eq!(
            paths(&manifest),
            [
                OsStr::new("photos"),
                OsStr::from_bytes(b"photos/\xff\xfe.jpg")
            ]
        );
    }

    #[test]
    fn scan_skips_and_counts_symlinks() {
        let scratch = Scratch::new();
        let folder = scratch.join("photos");
        fs::create_dir(&folder).unwrap();
        fs::write(folder.join("real"), "x").unwrap();
        symlink("real", folder.join("to a file")).unwrap();
        symlink("/", folder.join("to a folder")).unwrap();

        let manifest = scan(&folder).unwrap();

        assert_eq!(paths(&manifest), ["photos", "photos/real"]);
        assert_eq!(manifest.skipped, 2);
    }

    #[test]
    fn scan_includes_empty_files_and_folders() {
        let scratch = Scratch::new();
        let folder = scratch.join("photos");
        fs::create_dir_all(folder.join("empty")).unwrap();
        fs::write(folder.join("nothing"), "").unwrap();

        let mut manifest = scan(&folder).unwrap();

        assert_eq!(manifest.nodes.remove(0).kind, Kind::Folder);
        manifest.nodes.sort_by(|a, b| a.path.cmp(&b.path));
        let found: Vec<_> = manifest
            .nodes
            .iter()
            .map(|n| (n.path.to_str().unwrap(), &n.kind))
            .collect();
        let nothing = Kind::File {
            size: 0,
            executable: false,
        };
        assert_eq!(
            found,
            [
                ("photos/empty", &Kind::Folder),
                ("photos/nothing", &nothing)
            ]
        );
    }

    #[test]
    fn scan_reports_an_unreadable_folder_and_keeps_the_rest() {
        let scratch = Scratch::new();
        let folder = scratch.join("photos");
        fs::create_dir_all(folder.join("private")).unwrap();
        fs::write(folder.join("public"), "x").unwrap();
        fs::set_permissions(folder.join("private"), PermissionsExt::from_mode(0o000)).unwrap();

        let manifest = scan(&folder).unwrap();

        assert_eq!(
            paths(&manifest),
            ["photos", "photos/private", "photos/public"]
        );
        assert_eq!(manifest.missing, ["photos/private"]);
        let alone = scan(&folder.join("private"));
        assert_eq!(alone.unwrap_err().kind(), io::ErrorKind::PermissionDenied);
        fs::set_permissions(folder.join("private"), PermissionsExt::from_mode(0o700)).unwrap();
    }

    fn folder_with(names: &[&[u8]]) -> Manifest {
        let node = |path: &[u8], kind| Node {
            path: OsStr::from_bytes(path).into(),
            kind,
            modified: (0, 0),
        };
        let file = Kind::File {
            size: 0,
            executable: false,
        };
        let mut nodes = vec![node(b"photos", Kind::Folder)];
        nodes.extend(names.iter().map(|name| node(name, file.clone())));
        Manifest {
            nodes,
            ..Default::default()
        }
    }

    #[test]
    fn validate_rejects_escaping_names() {
        assert_eq!(
            validate(&folder_with(&[b"photos/a", b"photos/\xff", b"photos/..."])),
            Ok(())
        );
        for name in [
            &b""[..],
            b"other",
            b"/photos/a",
            b"photos/",
            b"photos/.",
            b"photos/..",
            b"photos/../a",
            b"photos//a",
            b"photos/a\0",
            b"photos/unknown/a",
        ] {
            assert_eq!(
                validate(&folder_with(&[name])),
                Err(InvalidManifest),
                "{}",
                name.escape_ascii()
            );
        }
        for name in [&b""[..], b".", b"..", b"/", b"a/b"] {
            let mut manifest = folder_with(&[]);
            manifest.nodes[0].path = OsStr::from_bytes(name).into();
            assert_eq!(
                validate(&manifest),
                Err(InvalidManifest),
                "{}",
                name.escape_ascii()
            );
        }
        assert_eq!(validate(&Manifest::default()), Err(InvalidManifest));
    }

    #[test]
    fn validate_rejects_duplicates_in_a_folder() {
        assert_eq!(
            validate(&folder_with(&[b"photos/a", b"photos/a"])),
            Err(InvalidManifest)
        );
        assert_eq!(validate(&folder_with(&[b"photos"])), Err(InvalidManifest));
    }

    #[test]
    fn validate_rejects_a_file_as_a_parent() {
        assert_eq!(
            validate(&folder_with(&[b"photos/a", b"photos/a/b"])),
            Err(InvalidManifest)
        );
    }
}
