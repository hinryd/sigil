use anyhow::{Result, anyhow};
use std::path::PathBuf;

pub fn validate_and_canonicalize_path(
    path_str: &str,
    allowed_paths: &[PathBuf],
) -> Result<PathBuf> {
    let path = PathBuf::from(path_str);
    let absolute_path = if path.exists() {
        path.canonicalize()?
    } else if let Some(parent) = path.parent() {
        if parent.as_os_str().is_empty() {
            std::env::current_dir()?.join(&path)
        } else {
            let parent_canon = parent
                .canonicalize()
                .unwrap_or_else(|_| parent.to_path_buf());
            parent_canon.join(path.file_name().unwrap_or_default())
        }
    } else {
        std::env::current_dir()?.join(&path)
    };

    let mut is_allowed = false;
    for allowed in allowed_paths {
        let allowed_canon = allowed.canonicalize().unwrap_or_else(|_| allowed.clone());
        if absolute_path.starts_with(&allowed_canon) {
            is_allowed = true;
            break;
        }
    }

    if !is_allowed {
        return Err(anyhow!("path outside allowed paths: {path_str}"));
    }

    Ok(absolute_path)
}
