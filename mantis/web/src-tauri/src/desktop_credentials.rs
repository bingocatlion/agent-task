// SPDX-License-Identifier: GPL-3.0-only
use crate::LaunchError;
use std::fs;
use std::path::Path;

#[cfg(any(target_os = "macos", test))]
trait CredentialStore {
    fn read(&self) -> Result<Option<String>, LaunchError>;
    fn write(&self, token: &str) -> Result<(), LaunchError>;
}

fn valid_token(token: String) -> Result<String, LaunchError> {
    let token = token.trim();
    if !(32..=512).contains(&token.len())
        || !token.bytes().all(|byte| (b'!'..=b'~').contains(&byte))
    {
        return Err("本地访问 Token 格式无效".into());
    }
    Ok(token.to_owned())
}

fn legacy_token(path: &Path) -> Result<Option<String>, LaunchError> {
    let metadata = match fs::symlink_metadata(path) {
        Ok(value) => value,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(error) => return Err(error.into()),
    };
    if !metadata.is_file() || metadata.len() > 1024 {
        return Err("本地 Token 文件无效".into());
    }
    valid_token(fs::read_to_string(path)?).map(Some)
}

fn new_token() -> Result<String, LaunchError> {
    let mut random = [0; 32];
    getrandom::fill(&mut random).map_err(|error| error.to_string())?;
    Ok(random.iter().map(|byte| format!("{byte:02x}")).collect())
}

#[cfg(any(target_os = "macos", test))]
fn migrate_owner_token(dir: &Path, vault: &impl CredentialStore) -> Result<String, LaunchError> {
    let file = dir.join("owner.token");
    let legacy = legacy_token(&file)?;
    let current = if let Some(stored) = vault.read()? {
        let stored = valid_token(stored)?;
        if legacy.as_ref().is_some_and(|token| token != &stored) {
            return Err("钥匙串与原 Token 文件的凭证不同。请核对本地数据目录。".into());
        }
        stored
    } else {
        let token = match &legacy {
            Some(value) => value.clone(),
            None => new_token()?,
        };
        vault.write(&token)?;
        if vault.read()?.as_deref() != Some(&token) {
            return Err("无法从钥匙串读回本地访问 Token".into());
        }
        token
    };
    if legacy.is_some() {
        fs::remove_file(file)?;
    }
    Ok(current)
}

pub(crate) const STORAGE_KIND: &str = if cfg!(target_os = "macos") {
    "keychain"
} else {
    "file"
};

#[cfg(target_os = "macos")]
pub(crate) fn owner_token(dir: &Path) -> Result<String, LaunchError> {
    use sha2::{Digest, Sha256};
    let canonical = dir.canonicalize()?;
    let digest = Sha256::digest(canonical.as_os_str().as_encoded_bytes());
    let encoded: String = digest.iter().map(|byte| format!("{byte:02x}")).collect();
    let account = format!("owner:{encoded}");
    migrate_owner_token(dir, &MacKeychain { account })
}

#[cfg(target_os = "macos")]
struct MacKeychain {
    account: String,
}

#[cfg(target_os = "macos")]
const KEYCHAIN_SERVICE: &str = "com.mantis.taskhub.local";

#[cfg(target_os = "macos")]
impl CredentialStore for MacKeychain {
    fn read(&self) -> Result<Option<String>, LaunchError> {
        const SEC_ITEM_NOT_FOUND: i32 = -25300;
        match security_framework::passwords::get_generic_password(KEYCHAIN_SERVICE, &self.account) {
            Ok(raw) => String::from_utf8(raw)
                .map(Some)
                .map_err(|_| "钥匙串中的本地访问 Token 格式无效".into()),
            Err(error) if error.code() == SEC_ITEM_NOT_FOUND => Ok(None),
            Err(error) => Err(format!("无法读取 macOS 钥匙串 · {}", error.code()).into()),
        }
    }

    fn write(&self, token: &str) -> Result<(), LaunchError> {
        security_framework::passwords::set_generic_password(
            KEYCHAIN_SERVICE,
            &self.account,
            token.as_bytes(),
        )
        .map_err(|error| format!("无法写入 macOS 钥匙串 · {}", error.code()).into())
    }
}

// Additional desktop credentials use the local data directory as their keychain namespace.
#[cfg(target_os = "macos")]
fn desktop_account(dir: &Path, scope: &str) -> Result<String, String> {
    use sha2::{Digest, Sha256};
    let directory = dir.canonicalize().map_err(|_| "无法定位本地凭证目录")?;
    let digest = Sha256::digest(directory.as_os_str().as_encoded_bytes());
    let encoded: String = digest.iter().map(|byte| format!("{byte:02x}")).collect();
    Ok(format!("{scope}:{encoded}"))
}

pub(crate) fn read_secret(dir: &Path, scope: &str) -> Result<Option<String>, String> {
    #[cfg(target_os = "macos")]
    return MacKeychain {
        account: desktop_account(dir, scope)?,
    }
    .read()
    .map_err(|error| error.to_string());

    #[cfg(not(target_os = "macos"))]
    {
        let _ = (dir, scope);
        Ok(None)
    }
}

pub(crate) fn write_secret(dir: &Path, scope: &str, value: Option<&str>) -> Result<(), String> {
    #[cfg(target_os = "macos")]
    {
        let account = desktop_account(dir, scope)?;
        if let Some(value) = value {
            return MacKeychain { account }
                .write(value)
                .map_err(|error| error.to_string());
        }
        match security_framework::passwords::delete_generic_password(KEYCHAIN_SERVICE, &account) {
            Ok(()) => Ok(()),
            Err(error) if error.code() == -25300 => Ok(()),
            Err(error) => Err(format!("无法移除 macOS 钥匙串凭证 · {}", error.code())),
        }
    }

    #[cfg(not(target_os = "macos"))]
    {
        let _ = (dir, scope, value);
        Ok(())
    }
}

#[cfg(not(target_os = "macos"))]
pub(crate) fn owner_token(dir: &Path) -> Result<String, LaunchError> {
    use std::fs::OpenOptions;
    use std::io::Write;
    let path = dir.join("owner.token");
    if let Some(token) = legacy_token(&path)? {
        return Ok(token);
    }
    let token = new_token()?;
    let temp = dir.join("owner.token.new");
    let mut options = OpenOptions::new();
    options.create(true).write(true).truncate(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.mode(0o600);
    }
    let mut file = options.open(&temp)?;
    file.write_all(token.as_bytes())?;
    file.sync_all()?;
    fs::rename(temp, path)?;
    Ok(token)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::cell::RefCell;
    use std::fs;

    struct TestStore {
        saved: RefCell<Option<String>>,
        fail_write: bool,
    }

    impl CredentialStore for TestStore {
        fn read(&self) -> Result<Option<String>, LaunchError> {
            Ok(self.saved.borrow().clone())
        }

        fn write(&self, token: &str) -> Result<(), LaunchError> {
            if self.fail_write {
                return Err("keychain not available".into());
            }
            *self.saved.borrow_mut() = Some(token.to_owned());
            Ok(())
        }
    }

    #[test]
    fn transfers_the_legacy_token_only_after_verified_storage() {
        let mut random = [0_u8; 8];
        getrandom::fill(&mut random).unwrap();
        let dir = std::env::temp_dir().join(format!(
            "mantis-keychain-fixture-{:016x}",
            u64::from_ne_bytes(random)
        ));
        fs::create_dir(&dir).unwrap();
        let legacy = dir.join("owner.token");
        let token = "synthetic-legacy-owner-token-kept-for-cli";
        fs::write(&legacy, token).unwrap();
        let mut vault = TestStore {
            saved: RefCell::new(None),
            fail_write: true,
        };
        assert!(migrate_owner_token(&dir, &vault).is_err());
        assert_eq!(fs::read_to_string(&legacy).unwrap(), token);
        vault.fail_write = false;
        assert_eq!(migrate_owner_token(&dir, &vault).unwrap(), token);
        assert!(!legacy.exists());
        assert_eq!(migrate_owner_token(&dir, &vault).unwrap(), token);
        fs::remove_dir(dir).unwrap();
    }
}
