//! Node credential files: regular files, no symlinks, closed to other users.
//!
//! A macaroon or an RPC socket is the node: whoever can open it moves the
//! node's money. These checks refuse credentials that users outside the
//! owner's group can read or write, at the moment the backend connects (not
//! only at install time). The owner's group is trusted on purpose: LND writes
//! `admin.macaroon` as 0640, and a node's group is how other services on the
//! machine are given access to it.

// Core Lightning uses the socket check, LND and LDK the file check: a build with only one side
// leaves the other unused.
#![cfg_attr(
    not(all(feature = "cln", any(feature = "lnd", feature = "ldk"))),
    allow(dead_code)
)]

use std::fs::{self, File, OpenOptions};
use std::io::Read;
use std::os::unix::fs::{FileTypeExt, MetadataExt, OpenOptionsExt};
use std::path::Path;

/// Why a credential was refused. Carries no file contents.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum SecretError {
    /// The file could not be opened or read.
    Io(String),
    /// Not a regular file (a symlink, directory, device…).
    NotRegular,
    /// Others can open it, or the group can write or execute it; carries the mode.
    TooOpen(u32),
    /// Others can connect to the CLN socket; carries the mode.
    SocketTooOpen(u32),
    /// The path is not a CLN socket.
    NotASocket,
}

impl std::fmt::Display for SecretError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            SecretError::Io(e) => write!(f, "{e}"),
            SecretError::NotRegular => write!(f, "not a regular file"),
            SecretError::TooOpen(mode) => write!(
                f,
                "mode {mode:03o} lets other users in or the group write or execute it; it must be 640 or narrower (chmod 640)"
            ),
            SecretError::SocketTooOpen(mode) => write!(
                f,
                "mode {mode:03o} lets other users connect to the socket; it must be 660 or narrower (chmod 660)"
            ),
            SecretError::NotASocket => write!(f, "not a unix socket"),
        }
    }
}

/// Bits that refuse a credential file: any access for others, and write or
/// execute for the group. Group read is allowed (LND's own 0640).
const FILE_REFUSED: u32 = 0o037;

/// Bits that refuse a CLN socket: any access for others. Connecting needs
/// write, so the group's write is what gives it access, as for the file.
const SOCKET_REFUSED: u32 = 0o007;

/// Reads a node credential file that only its owner and the owner's group may
/// read. The check is made on the opened file (O_NOFOLLOW), so the bytes read
/// are the bytes checked.
pub(crate) fn read_node_credential(path: &Path) -> Result<Vec<u8>, SecretError> {
    let mut file = open_node_credential(path)?;
    let mut contents = Vec::new();
    file.read_to_end(&mut contents).map_err(io)?;
    Ok(contents)
}

/// Opens a node credential file that only its owner and the owner's group may
/// read, and checks the opened file (O_NOFOLLOW): what is read through the
/// returned handle is what was checked, whatever happens to the path after.
pub(crate) fn open_node_credential(path: &Path) -> Result<File, SecretError> {
    let link = fs::symlink_metadata(path).map_err(io)?;
    if !link.file_type().is_file() {
        return Err(SecretError::NotRegular);
    }
    let mode = link.mode() & 0o777;
    if mode & FILE_REFUSED != 0 {
        return Err(SecretError::TooOpen(mode));
    }
    let file = OpenOptions::new()
        .read(true)
        // O_NONBLOCK: a FIFO swapped in after the check above must not block the open; the
        // descriptor checks below then refuse it. Reads of a regular file are unaffected.
        .custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK)
        .open(path)
        .map_err(io)?;
    let meta = file.metadata().map_err(io)?;
    if !meta.file_type().is_file() {
        return Err(SecretError::NotRegular);
    }
    let mode = meta.mode() & 0o777;
    if mode & FILE_REFUSED != 0 {
        return Err(SecretError::TooOpen(mode));
    }
    Ok(file)
}

/// Checks a Core Lightning RPC socket: it must exist, be a socket, and be
/// closed to users outside the owner's group (anyone who can connect is the
/// node).
pub(crate) fn check_cln_socket(path: &Path) -> Result<(), SecretError> {
    let link = fs::symlink_metadata(path).map_err(io)?;
    if !link.file_type().is_socket() {
        return Err(SecretError::NotASocket);
    }
    let mode = link.mode() & 0o777;
    if mode & SOCKET_REFUSED != 0 {
        return Err(SecretError::SocketTooOpen(mode));
    }
    Ok(())
}

fn io(e: std::io::Error) -> SecretError {
    SecretError::Io(e.to_string())
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::os::unix::fs::PermissionsExt;

    #[test]
    fn refuses_a_credential_other_users_can_open() {
        let dir = std::env::temp_dir().join(format!("bipnip-ln-secret-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let file = dir.join("macaroon");
        std::fs::write(&file, b"s3cret").unwrap();
        for mode in [0o644, 0o604, 0o660, 0o606, 0o670, 0o650, 0o710] {
            std::fs::set_permissions(&file, std::fs::Permissions::from_mode(mode)).unwrap();
            assert_eq!(
                read_node_credential(&file),
                Err(SecretError::TooOpen(mode)),
                "{mode:03o}"
            );
        }
        // LND 0.21's own mode for admin.macaroon, and owner-only.
        for mode in [0o640, 0o600, 0o400] {
            std::fs::set_permissions(&file, std::fs::Permissions::from_mode(mode)).unwrap();
            assert_eq!(
                read_node_credential(&file).unwrap(),
                b"s3cret",
                "{mode:03o}"
            );
        }
        std::fs::remove_dir_all(&dir).unwrap();
    }

    #[test]
    fn refuses_a_fifo_without_waiting_for_a_writer() {
        let dir = std::env::temp_dir().join(format!("bipnip-ln-fifo-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let fifo = dir.join("macaroon");
        let made = std::process::Command::new("mkfifo")
            .arg("-m")
            .arg("600")
            .arg(&fifo)
            .status()
            .expect("mkfifo");
        assert!(made.success());
        assert_eq!(read_node_credential(&fifo), Err(SecretError::NotRegular));
        std::fs::remove_dir_all(&dir).unwrap();
    }

    #[test]
    fn refuses_a_cln_socket_other_users_can_connect_to() {
        let dir = std::env::temp_dir().join(format!("bipnip-ln-sock-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let sock = dir.join("lightning-rpc");
        let _listener = std::os::unix::net::UnixListener::bind(&sock).unwrap();
        for mode in [0o666, 0o662, 0o604] {
            std::fs::set_permissions(&sock, std::fs::Permissions::from_mode(mode)).unwrap();
            assert_eq!(
                check_cln_socket(&sock),
                Err(SecretError::SocketTooOpen(mode)),
                "{mode:03o}"
            );
        }
        for mode in [0o660, 0o600] {
            std::fs::set_permissions(&sock, std::fs::Permissions::from_mode(mode)).unwrap();
            assert_eq!(check_cln_socket(&sock), Ok(()), "{mode:03o}");
        }
        std::fs::remove_dir_all(&dir).unwrap();
    }
}
