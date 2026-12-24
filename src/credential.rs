//! Private compatibility credential for the `ytm-bridge` audio-matching API.
//!
//! This is independent of the `yt-music` management credential. A valid file
//! with the requested origin is reused; a valid file for another loopback port
//! is replaced with a newly generated token. Invalid, foreign, oversized, or
//! symlinked files are rejected and left untouched rather than clobbered.
//!
//! Initial publication uses an atomic, no-clobber hard link. Replacement uses
//! a same-directory rename, retaining the existing file on failure. Temporary
//! files never move outside the private credential directory.

use std::fs::{self, File, OpenOptions};
use std::io::{self, Read, Write};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{SystemTime, UNIX_EPOCH};

use serde::{Deserialize, Serialize};

pub const COMPAT_PLUGIN_ID: &str = "ytm-bridge";
const MAX_SIDECAR_BYTES: u64 = 16 * 1024;
static TEMP_COUNTER: AtomicU64 = AtomicU64::new(0);

/// The two caller-visible values. `pluginId` is fixed by this module.
#[derive(Clone, PartialEq, Eq)]
pub struct Credential {
    pub origin: String,
    pub token: String,
}

pub struct CompatibilityCredentialStore {
    sidecar_path: PathBuf,
}

impl CompatibilityCredentialStore {
    pub fn new(sidecar_path: &Path) -> Self {
        Self {
            sidecar_path: sidecar_path.to_path_buf(),
        }
    }

    pub fn ensure_compatible<F>(&self, origin: &str, mut generate: F) -> Result<String, String>
    where
        F: FnMut() -> Result<String, String>,
    {
        validate_origin(origin)?;

        // The audio consumer follows this pointer, but never receives management access.
        for _ in 0..4 {
            ensure_management_key(&self.sidecar_path)?;
            let current = read_credential(&self.sidecar_path)?;
            if let Some(credential) = &current {
                if credential.origin == origin {
                    return Ok(credential.token.clone());
                }
            }

            let token = generate()?;
            validate_token(&token).map_err(|_| {
                "El generador no produjo un token compatible ytm_[a-f0-9]{64}".to_string()
            })?;
            let credential = Credential {
                origin: origin.to_string(),
                token,
            };

            create_private_parent(&self.sidecar_path)?;
            let temporary = PrivateTemp::create(&self.sidecar_path, &credential)
                .map_err(|error| write_error(&self.sidecar_path, error))?;
            let published = match current {
                None => temporary.publish_new(&self.sidecar_path),
                Some(_) => temporary.publish_replace(&self.sidecar_path),
            };
            if let Err(error) = published {
                if matches!(
                    error.kind(),
                    io::ErrorKind::AlreadyExists | io::ErrorKind::NotFound
                ) {
                    continue;
                }
                return Err(write_error(&self.sidecar_path, error));
            }

            match read_credential(&self.sidecar_path)? {
                Some(persisted) if persisted.origin == origin => return Ok(persisted.token),
                _ => continue,
            }
        }
        Err(format!(
            "El sidecar {} cambió repetidamente durante su actualización",
            self.sidecar_path.display()
        ))
    }

    #[cfg(test)]
    pub fn revoke(&self) -> Result<(), String> {
        revoke_compat_credential(&self.sidecar_path)
    }
}

pub fn ensure_compatible<F>(
    sidecar_path: &Path,
    origin: &str,
    generate: F,
) -> Result<String, String>
where
    F: FnMut() -> Result<String, String>,
{
    CompatibilityCredentialStore::new(sidecar_path).ensure_compatible(origin, generate)
}

/// Removes only the compatibility sidecar. It does not remove the management
/// credential, sessions, caches, or any parent directory. Call this from the
/// main logout flow to revoke the compatibility caller's persisted access.
pub fn revoke_compat_credential(path: &Path) -> Result<(), String> {
    let metadata = match fs::symlink_metadata(path) {
        Ok(metadata) => metadata,
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(()),
        Err(error) => return Err(io_error("No se pudo inspeccionar", path, error)),
    };
    let file_type = metadata.file_type();
    if !file_type.is_file() && !file_type.is_symlink() {
        return Err(format!(
            "No se revoca {}: no es un sidecar regular",
            path.display()
        ));
    }
    fs::remove_file(path).map_err(|error| io_error("No se pudo revocar", path, error))
}

pub fn ensure_management_key(sidecar_path: &Path) -> Result<(), String> {
    let path = sidecar_path.with_file_name(".source");
    for _ in 0..4 {
        match read_management_key(&path)? {
            Some(()) => return Ok(()),
            None => {
                create_private_parent(&path)?;
                let temporary = PrivateTemp::create(
                    &path,
                    &Credential {
                        origin: String::new(),
                        token: String::new(),
                    },
                )
                .map_err(|error| write_error(&path, error))?;
                let payload = serde_json::to_vec(&serde_json::json!({
                    "sourcePlugin": "yt-music",
                }))
                .map_err(|error| error.to_string())?;
                fs::write(&temporary.path, payload).map_err(|error| write_error(&path, error))?;
                match temporary.publish_new(&path) {
                    Ok(()) => return Ok(()),
                    Err(error)
                        if matches!(
                            error.kind(),
                            io::ErrorKind::AlreadyExists | io::ErrorKind::NotFound
                        ) =>
                    {
                        continue
                    }
                    Err(error) => return Err(write_error(&path, error)),
                }
            }
        }
    }
    Err("La referencia de gestión cambió repetidamente".into())
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct ManagementReference {
    source_plugin: String,
}

fn read_management_key(path: &Path) -> Result<Option<()>, String> {
    let Some(bytes) = read_bounded_credential_file(path)? else {
        return Ok(None);
    };
    let reference: ManagementReference = serde_json::from_slice(&bytes)
        .map_err(|_| format!("Invalid management reference {}", path.display()))?;
    if reference.source_plugin != "yt-music" {
        return Err(format!(
            "La referencia {} pertenece a otro plugin",
            path.display()
        ));
    }
    Ok(Some(()))
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct SidecarCredentialRef<'a> {
    plugin_id: &'static str,
    origin: &'a str,
    token: &'a str,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct StoredCredential {
    plugin_id: String,
    origin: String,
    token: String,
}

fn read_credential(path: &Path) -> Result<Option<Credential>, String> {
    let Some(bytes) = read_bounded_credential_file(path)? else {
        return Ok(None);
    };
    let stored: StoredCredential = serde_json::from_slice(&bytes)
        .map_err(|_| format!("Invalid sidecar {}", path.display()))?;
    if stored.plugin_id != COMPAT_PLUGIN_ID {
        return Err(format!(
            "El sidecar {} pertenece a otro plugin",
            path.display()
        ));
    }
    validate_origin(&stored.origin)
        .map_err(|_| format!("El sidecar {} tiene un origen no loopback", path.display()))?;
    validate_token(&stored.token)
        .map_err(|_| format!("El sidecar {} tiene un token incompatible", path.display()))?;
    Ok(Some(Credential {
        origin: stored.origin,
        token: stored.token,
    }))
}

pub(crate) fn read_bounded_credential_file(path: &Path) -> Result<Option<Vec<u8>>, String> {
    let metadata = match fs::symlink_metadata(path) {
        Ok(metadata) => metadata,
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(None),
        Err(error) => return Err(io_error("Cannot inspect", path, error)),
    };
    validate_file_metadata(path, &metadata)?;
    let file = File::open(path).map_err(|error| io_error("Cannot open", path, error))?;
    let opened_metadata = file
        .metadata()
        .map_err(|error| io_error("Cannot inspect", path, error))?;
    validate_file_metadata(path, &opened_metadata)?;
    let mut bytes = Vec::with_capacity(opened_metadata.len() as usize);
    file.take(MAX_SIDECAR_BYTES + 1)
        .read_to_end(&mut bytes)
        .map_err(|error| io_error("Cannot read", path, error))?;
    if bytes.len() as u64 > MAX_SIDECAR_BYTES {
        return Err(format!(
            "Sidecar {} exceeds the 16 KiB limit",
            path.display()
        ));
    }
    let final_metadata =
        fs::symlink_metadata(path).map_err(|error| io_error("Cannot re-inspect", path, error))?;
    validate_file_metadata(path, &final_metadata)?;
    Ok(Some(bytes))
}

fn validate_file_metadata(path: &Path, metadata: &fs::Metadata) -> Result<(), String> {
    if !metadata.file_type().is_file() || metadata.file_type().is_symlink() {
        return Err(format!(
            "El sidecar {} debe ser un archivo regular, no un enlace ni directorio",
            path.display()
        ));
    }
    if metadata.len() > MAX_SIDECAR_BYTES {
        return Err(format!(
            "El sidecar {} supera el límite de 16 KiB",
            path.display()
        ));
    }
    Ok(())
}

pub(crate) fn validate_origin(origin: &str) -> Result<(), String> {
    let Some(port) = origin
        .strip_prefix("http://127.0.0.1:")
        .or_else(|| origin.strip_prefix("http://[::1]:"))
    else {
        return Err(
            "El origen compatible debe ser http://127.0.0.1:<puerto> o http://[::1]:<puerto>"
                .into(),
        );
    };
    if port.is_empty() || !port.bytes().all(|byte| byte.is_ascii_digit()) {
        return Err("El puerto del origen compatible no es numérico".into());
    }
    match port.parse::<u16>() {
        Ok(1..=u16::MAX) => Ok(()),
        _ => Err("El puerto del origen compatible debe estar entre 1 y 65535".into()),
    }
}

fn validate_token(token: &str) -> Result<(), String> {
    let valid = token.len() == 68
        && token.starts_with("ytm_")
        && token[4..]
            .bytes()
            .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte));
    if valid {
        Ok(())
    } else {
        Err("El token compatible debe tener el formato ytm_[a-f0-9]{64}".into())
    }
}

fn create_private_parent(path: &Path) -> Result<(), String> {
    if path.file_name().is_none() {
        return Err(format!(
            "La ruta de sidecar {} no tiene nombre de archivo",
            path.display()
        ));
    }
    let Some(parent) = path
        .parent()
        .filter(|parent| !parent.as_os_str().is_empty())
    else {
        return Ok(());
    };
    create_private_dir(parent)
}

pub(crate) fn create_private_dir(parent: &Path) -> Result<(), String> {
    let mut builder = fs::DirBuilder::new();
    builder.recursive(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::DirBuilderExt;
        builder.mode(0o700);
    }
    builder
        .create(parent)
        .map_err(|error| io_error("No se pudo crear el directorio privado", parent, error))
}

struct PrivateTemp {
    path: PathBuf,
}

impl PrivateTemp {
    fn create(destination: &Path, credential: &Credential) -> io::Result<Self> {
        Self::create_at_path(unused_sibling(destination, "tmp")?, credential)
    }

    fn create_at_path(path: PathBuf, credential: &Credential) -> io::Result<Self> {
        let mut options = OpenOptions::new();
        options.write(true).create_new(true);
        #[cfg(unix)]
        {
            use std::os::unix::fs::OpenOptionsExt;
            options.mode(0o600);
        }
        // Arm cleanup only after create_new succeeds: another process may have
        // claimed the candidate since unused_sibling inspected it.
        let mut file = options.open(&path)?;
        let temporary = Self { path };
        let result = (|| {
            #[cfg(unix)]
            {
                use std::os::unix::fs::PermissionsExt;
                file.set_permissions(fs::Permissions::from_mode(0o600))?;
            }
            let payload = SidecarCredentialRef {
                plugin_id: COMPAT_PLUGIN_ID,
                origin: &credential.origin,
                token: &credential.token,
            };
            let bytes = serde_json::to_vec(&payload)
                .map_err(|error| io::Error::new(io::ErrorKind::InvalidData, error))?;
            file.write_all(&bytes)?;
            file.sync_all()
        })();
        drop(file);
        result.map(|()| temporary)
    }

    fn publish_new(self, destination: &Path) -> io::Result<()> {
        // hard_link creates destination only if it does not exist, unlike an
        // overwriting rename. Both paths are in the same private directory.
        fs::hard_link(&self.path, destination)
    }

    fn publish_replace(self, destination: &Path) -> io::Result<()> {
        fs::rename(&self.path, destination)
    }
}

impl Drop for PrivateTemp {
    fn drop(&mut self) {
        let _ = fs::remove_file(&self.path);
    }
}

fn unused_sibling(destination: &Path, purpose: &str) -> io::Result<PathBuf> {
    let file_name = destination
        .file_name()
        .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidInput, "sidecar has no file name"))?;
    for _ in 0..64 {
        let timestamp = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|duration| duration.as_nanos())
            .unwrap_or(0);
        let sequence = TEMP_COUNTER.fetch_add(1, Ordering::Relaxed);
        let mut candidate_name = file_name.to_os_string();
        candidate_name.push(format!(
            ".{}.{}.{}.{}.{}",
            std::process::id(),
            timestamp,
            sequence,
            purpose,
            TEMP_COUNTER.fetch_add(1, Ordering::Relaxed)
        ));
        let candidate = destination.with_file_name(candidate_name);
        match fs::symlink_metadata(&candidate) {
            Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(candidate),
            Ok(_) => continue,
            Err(error) => return Err(error),
        }
    }
    Err(io::Error::new(
        io::ErrorKind::AlreadyExists,
        "could not reserve a unique temporary sidecar name",
    ))
}

fn write_error(path: &Path, error: io::Error) -> String {
    io_error("No se pudo guardar", path, error)
}

fn io_error(action: &str, path: &Path, error: io::Error) -> String {
    format!("{action} {}: {error}", path.display())
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::process::{Command, Stdio};
    use std::sync::atomic::{AtomicU64, Ordering};

    static TEST_COUNTER: AtomicU64 = AtomicU64::new(0);
    const ORIGIN: &str = "http://127.0.0.1:47910";
    const CHILD_PATH: &str = "YTM_COMPAT_CREDENTIAL_TEST_CHILD";

    struct TestDir(PathBuf);

    impl TestDir {
        fn new() -> Self {
            let path = std::env::temp_dir().join(format!(
                "ytm-compatible-credential-{}-{}",
                std::process::id(),
                TEST_COUNTER.fetch_add(1, Ordering::Relaxed)
            ));
            let _ = fs::remove_dir_all(&path);
            fs::create_dir_all(&path).unwrap();
            Self(path)
        }

        fn sidecar(&self) -> PathBuf {
            self.0.join("sidecar.json")
        }
    }

    impl Drop for TestDir {
        fn drop(&mut self) {
            let _ = fs::remove_dir_all(&self.0);
        }
    }

    fn token(byte: char) -> String {
        format!("ytm_{}", byte.to_string().repeat(64))
    }

    fn assert_external_contract(bytes: &[u8], origin: &str, expected_token: &str) {
        let value: serde_json::Value = serde_json::from_slice(bytes).unwrap();
        let object = value.as_object().unwrap();
        assert_eq!(object.len(), 3);
        assert_eq!(object.get("pluginId").unwrap(), COMPAT_PLUGIN_ID);
        assert_eq!(object.get("origin").unwrap(), origin);
        let observed = object.get("token").unwrap().as_str().unwrap();
        assert_eq!(observed, expected_token);
        assert!(observed.starts_with("ytm_"));
        assert_eq!(observed.len(), 68);
        assert!(observed[4..]
            .bytes()
            .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte)));
    }

    #[test]
    fn creates_exact_external_shape_and_reuses_a_valid_same_origin_token() {
        let directory = TestDir::new();
        let path = directory.sidecar();
        let created = ensure_compatible(&path, ORIGIN, || Ok(token('a'))).unwrap();
        assert_eq!(created, token('a'));
        assert_external_contract(&fs::read(&path).unwrap(), ORIGIN, &created);
        let before = fs::read(&path).unwrap();
        let reused = ensure_compatible(&path, ORIGIN, || {
            panic!("a valid same-origin credential must not regenerate")
        })
        .unwrap();
        assert_eq!(reused, created);
        assert_eq!(fs::read(&path).unwrap(), before);
    }

    #[test]
    fn changes_port_with_a_new_independent_token() {
        let directory = TestDir::new();
        let path = directory.sidecar();
        let first = ensure_compatible(&path, ORIGIN, || Ok(token('a'))).unwrap();
        let mut calls = 0;
        let second = ensure_compatible(&path, "http://127.0.0.1:50000", || {
            calls += 1;
            Ok(token('b'))
        })
        .unwrap();
        assert_eq!(calls, 1);
        assert_ne!(first, second);
        assert_external_contract(&fs::read(&path).unwrap(), "http://127.0.0.1:50000", &second);
    }

    #[test]
    fn ipv6_loopback_origin_is_valid_but_other_authorities_are_not() {
        let directory = TestDir::new();
        let path = directory.sidecar();
        let origin = "http://[::1]:47910";
        let generated = token('a');
        assert_eq!(
            ensure_compatible(&path, origin, || Ok(generated.clone())).unwrap(),
            generated
        );
        assert_external_contract(&fs::read(&path).unwrap(), origin, &generated);
        for invalid in [
            "http://0.0.0.0:47910",
            "http://127.0.0.2:47910",
            "http://[::]:47910",
            "http://[::ffff:127.0.0.1]:47910",
            "http://localhost:47910",
            "http://[::1]:0",
            "http://[::1]:47910/path",
            "http://[::1]:47910@evil.test",
        ] {
            assert!(validate_origin(invalid).is_err(), "{invalid}");
        }
    }

    #[test]
    fn collision_does_not_delete_another_temporary_file() {
        let directory = TestDir::new();
        let path = directory.sidecar();
        fs::write(&path, b"existing bytes").unwrap();
        let result = PrivateTemp::create_at_path(
            path.clone(),
            &Credential {
                origin: ORIGIN.into(),
                token: token('a'),
            },
        );
        assert!(matches!(result, Err(ref err) if err.kind() == io::ErrorKind::AlreadyExists));
        assert_eq!(fs::read(&path).unwrap(), b"existing bytes");
    }

    #[test]
    fn oversized_management_reference_is_preserved() {
        let directory = TestDir::new();
        let path = directory.sidecar().with_file_name(".source");
        let bytes = vec![b'x'; MAX_SIDECAR_BYTES as usize + 1];
        fs::write(&path, &bytes).unwrap();
        assert!(ensure_management_key(&directory.sidecar()).is_err());
        assert_eq!(fs::read(&path).unwrap(), bytes);
    }

    #[test]
    fn invalid_or_foreign_files_are_preserved() {
        let cases = [
            b"{not json".to_vec(),
            br#"{"pluginId":"yt-music","origin":"http://127.0.0.1:47910","token":"ytm_aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"}"#.to_vec(),
            br#"{"pluginId":"ytm-bridge","origin":"https://example.com","token":"ytm_aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"}"#.to_vec(),
            br#"{"pluginId":"ytm-bridge","origin":"http://127.0.0.1:47910","token":"AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA"}"#.to_vec(),
            br#"{"pluginId":"ytm-bridge","origin":"http://127.0.0.1:47910","token":"ytm_aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa","extra":true}"#.to_vec(),
        ];
        for (index, bytes) in cases.into_iter().enumerate() {
            let directory = TestDir::new();
            let path = directory.sidecar();
            fs::write(&path, &bytes).unwrap();
            let error = ensure_compatible(&path, ORIGIN, || {
                panic!("case {index}: invalid input must not regenerate")
            })
            .unwrap_err();
            assert!(!error.contains("aaaaaaaa"), "error leaks a token");
            assert_eq!(fs::read(&path).unwrap(), bytes, "case {index}");
        }
    }

    #[test]
    fn rejects_oversize_directory_and_invalid_generated_tokens_without_writes() {
        let directory = TestDir::new();
        let path = directory.sidecar();
        fs::write(&path, vec![b' '; 16 * 1024 + 1]).unwrap();
        let before = fs::read(&path).unwrap();
        assert!(ensure_compatible(&path, ORIGIN, || Ok(token('a'))).is_err());
        assert_eq!(fs::read(&path).unwrap(), before);
        fs::remove_file(&path).unwrap();
        fs::create_dir(&path).unwrap();
        assert!(ensure_compatible(&path, ORIGIN, || Ok(token('a'))).is_err());
        assert!(fs::metadata(&path).unwrap().is_dir());
        fs::remove_dir(&path).unwrap();
        for invalid in ["", "ytm_abc", "ytm_ABCD", "aaaaaaaa"] {
            assert!(ensure_compatible(&path, ORIGIN, || Ok(invalid.to_string())).is_err());
            assert!(!path.exists());
        }
        for invalid_origin in [
            "https://127.0.0.1:47910",
            "http://localhost:47910",
            "http://127.0.0.2:47910",
            "http://127.0.0.1:0",
            "http://127.0.0.1:not-a-port",
        ] {
            assert!(ensure_compatible(&path, invalid_origin, || Ok(token('a'))).is_err());
            assert!(!path.exists());
        }
    }

    #[cfg(unix)]
    #[test]
    fn rejects_a_symlink_without_modifying_its_target() {
        use std::os::unix::fs::{symlink, PermissionsExt};

        let directory = TestDir::new();
        let target = directory.0.join("private-target");
        let path = directory.sidecar();
        fs::write(&target, b"private user data").unwrap();
        symlink(&target, &path).unwrap();
        assert!(ensure_compatible(&path, ORIGIN, || Ok(token('a'))).is_err());
        assert_eq!(fs::read(&target).unwrap(), b"private user data");

        fs::remove_file(&path).unwrap();
        assert!(!path.exists());
        ensure_compatible(&path, ORIGIN, || Ok(token('a'))).unwrap();
        assert_eq!(
            fs::metadata(&path).unwrap().permissions().mode() & 0o777,
            0o600
        );
    }

    #[test]
    fn revoke_deletes_only_sidecar_and_is_idempotent() {
        let directory = TestDir::new();
        let path = directory.sidecar();
        let sibling = directory.0.join("management.json");
        ensure_compatible(&path, ORIGIN, || Ok(token('a'))).unwrap();
        fs::write(&sibling, b"management remains").unwrap();
        revoke_compat_credential(&path).unwrap();
        assert!(!path.exists());
        assert_eq!(fs::read(&sibling).unwrap(), b"management remains");
        revoke_compat_credential(&path).unwrap();
        assert!(directory.0.exists());
        CompatibilityCredentialStore::new(&path).revoke().unwrap();
    }

    #[test]
    fn concurrent_process_child() {
        let Some(path) = std::env::var_os(CHILD_PATH).map(PathBuf::from) else {
            return;
        };
        let generated = format!("ytm_{:064x}", std::process::id());
        match ensure_compatible(&path, ORIGIN, || Ok(generated.clone())) {
            Ok(token) => println!("{token}"),
            Err(error) => {
                eprintln!("{error}");
                std::process::exit(2);
            }
        }
    }

    #[test]
    fn concurrent_processes_converge_on_the_persisted_token() {
        if std::env::var_os(CHILD_PATH).is_some() {
            return;
        }
        let directory = TestDir::new();
        let path = directory.sidecar();
        let executable = std::env::current_exe().unwrap();
        let children: Vec<_> = (0..4)
            .map(|_| {
                Command::new(&executable)
                    .args([
                        "--exact",
                        "credential::tests::concurrent_process_child",
                        "--nocapture",
                    ])
                    .env(CHILD_PATH, &path)
                    .stdout(Stdio::piped())
                    .stderr(Stdio::piped())
                    .spawn()
                    .unwrap()
            })
            .collect();
        let returned_tokens = children
            .into_iter()
            .map(|child| {
                let child = child.wait_with_output().unwrap();
                assert!(
                    child.status.success(),
                    "child failed: {}",
                    String::from_utf8_lossy(&child.stderr)
                );
                let stdout = String::from_utf8(child.stdout).unwrap();
                stdout
                    .split_whitespace()
                    .find(|part| part.starts_with("ytm_") && part.len() == 68)
                    .expect("child did not print its token")
                    .to_string()
            })
            .collect::<Vec<_>>();
        let final_token = ensure_compatible(&path, ORIGIN, || {
            panic!("the child test must leave a reusable credential")
        })
        .unwrap();
        for returned in returned_tokens {
            assert_eq!(returned, final_token);
        }
        assert_external_contract(&fs::read(&path).unwrap(), ORIGIN, &final_token);
    }
}
