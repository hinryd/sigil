use crate::context_snapshot::{ContextSnapshotScope, CreateContextSnapshot};
use std::path::Path;

const KNOWN_CONFIG_FILES: &[&str] = &[
    "Cargo.toml",
    "package.json",
    "pyproject.toml",
    "go.mod",
    "Makefile",
    "Dockerfile",
    ".gitignore",
    "README.md",
    "README",
    "LICENSE",
];

/// Deterministic project scout that inspects a directory tree
/// and produces a `CreateContextSnapshot` describing what was found.
///
/// No LLM calls, no nondeterminism — pure filesystem inspection.
pub fn deterministic_scout(root: impl AsRef<Path>) -> CreateContextSnapshot {
    let root = root.as_ref();

    let mut all_files: Vec<String> = Vec::new();
    let mut config_files: Vec<String> = Vec::new();
    let mut pinned_facts: Vec<String> = Vec::new();
    let mut artifact_refs: Vec<String> = Vec::new();
    let mut readme_preview = String::new();

    // List top-level directory
    if let Ok(entries) = std::fs::read_dir(root) {
        for entry in entries.flatten() {
            let name = entry.file_name().to_string_lossy().to_string();
            all_files.push(name.clone());

            // Detect known config files
            if KNOWN_CONFIG_FILES.contains(&name.as_str()) {
                config_files.push(name.clone());
                pinned_facts.push(name.clone());

                // If README, read first 100 lines
                if name == "README.md" || name == "README" {
                    let readme_path = root.join(&name);
                    if let Ok(content) = std::fs::read_to_string(&readme_path) {
                        let lines: Vec<&str> = content.lines().take(100).collect();
                        readme_preview = lines.join("\n");
                        artifact_refs.push(readme_path.to_string_lossy().to_string());
                    }
                }
            }
        }
    }

    // Sort for determinism
    all_files.sort();
    config_files.sort();
    pinned_facts.sort();

    // Build summary
    let file_count = all_files.len();
    let config_summary = if config_files.is_empty() {
        "none".to_string()
    } else {
        config_files.join(", ")
    };

    let readme_excerpt = if readme_preview.is_empty() {
        String::new()
    } else {
        let excerpt: String = readme_preview.chars().take(200).collect();
        if readme_preview.len() > 200 {
            format!("{}...", excerpt)
        } else {
            excerpt
        }
    };

    let summary = format!(
        "Scout — found {file_count} files. Detected: {config_summary}. README excerpt: {readme_excerpt}"
    );

    CreateContextSnapshot {
        scope_type: ContextSnapshotScope::Project,
        scope_id: String::new(),
        through_event_id: 0,
        summary,
        pinned_facts,
        open_tasks: Vec::new(),
        decisions: Vec::new(),
        artifact_refs,
        token_estimate: 0,
        created_by: "scout".to_string(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tempfile::tempdir;

    #[test]
    fn scout_empty_directory() {
        let dir = tempdir().unwrap();
        let snapshot = deterministic_scout(dir.path());
        assert!(snapshot.summary.contains("found 0 files"));
        assert!(snapshot.summary.contains("Detected: none"));
        assert!(snapshot.pinned_facts.is_empty());
        assert!(snapshot.artifact_refs.is_empty());
        assert_eq!(snapshot.created_by, "scout");
    }

    #[test]
    fn scout_detects_config_files() {
        let dir = tempdir().unwrap();
        std::fs::write(dir.path().join("Cargo.toml"), "[package]\n").unwrap();
        std::fs::write(dir.path().join("README.md"), "# Test\nHello").unwrap();
        std::fs::write(dir.path().join(".gitignore"), "target/\n").unwrap();
        // Non-config files
        std::fs::write(dir.path().join("src"), "").unwrap();

        let snapshot = deterministic_scout(dir.path());
        assert!(snapshot.summary.contains("found 4 files"));
        assert!(snapshot.summary.contains("Cargo.toml"));
        assert!(snapshot.summary.contains(".gitignore"));
        assert!(snapshot.pinned_facts.contains(&"Cargo.toml".to_string()));
        assert!(snapshot.pinned_facts.contains(&".gitignore".to_string()));
        assert!(snapshot.pinned_facts.contains(&"README.md".to_string()));
        // README should be in artifact_refs
        assert!(
            snapshot
                .artifact_refs
                .iter()
                .any(|r| r.contains("README.md"))
        );
        // README excerpt should be in summary
        assert!(snapshot.summary.contains("# Test"));
    }

    #[test]
    fn scout_reads_readme_first_100_lines() {
        let dir = tempdir().unwrap();
        let content: String = (0..110).map(|i| format!("line {i}\n")).collect();
        std::fs::write(dir.path().join("README.md"), &content).unwrap();

        let snapshot = deterministic_scout(dir.path());
        // Should have first few lines in the README preview
        assert!(snapshot.summary.contains("line 0"));
        // Should NOT contain line 100 (truncated to 100 lines)
        assert!(!snapshot.summary.contains("line 100"));
    }

    #[test]
    fn scout_scoped_as_project() {
        let dir = tempdir().unwrap();
        let snapshot = deterministic_scout(dir.path());
        assert_eq!(snapshot.scope_type, ContextSnapshotScope::Project);
    }

    #[test]
    fn scout_sorts_output_deterministically() {
        let dir = tempdir().unwrap();
        std::fs::write(dir.path().join("z_last.txt"), "z").unwrap();
        std::fs::write(dir.path().join("a_first.txt"), "a").unwrap();
        std::fs::write(dir.path().join("m_mid.txt"), "m").unwrap();

        let snapshot = deterministic_scout(dir.path());
        assert_eq!(snapshot.pinned_facts.len(), 0); // none are config files

        // Sorting test for all_files
        // We can't access all_files directly, but the summary should contain "found 3 files"
        assert!(snapshot.summary.contains("found 3 files"));
    }

    #[test]
    fn scout_without_readme() {
        let dir = tempdir().unwrap();
        std::fs::write(dir.path().join("Makefile"), "all:\n").unwrap();

        let snapshot = deterministic_scout(dir.path());
        assert!(snapshot.summary.contains("Makefile"));
        // README excerpt field always present but empty excerpt
        assert!(snapshot.summary.contains("README excerpt:"));
        assert!(snapshot.artifact_refs.is_empty());
    }
}
