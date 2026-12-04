use std::fs;
use std::path::PathBuf;

use kontinue_arena::{chunk_and_diff_snapshot, materialize_local_view, ChunkDiffInput};
use kt_protocol::{CompatibilityFingerprint, SnapshotManifest};

fn main() {
    let args: Vec<String> = std::env::args().skip(1).collect();
    if args.is_empty() {
        eprintln!("Usage: kontinue-arena-helper <chunk-diff|materialize> [flags]");
        std::process::exit(1);
    }

    match args[0].as_str() {
        "chunk-diff" => {
            if let Err(e) = run_chunk_diff(&args[1..]) {
                eprintln!("chunk-diff failed: {}", e);
                std::process::exit(1);
            }
        }
        "materialize" => run_materialize(&args[1..]),
        other => {
            eprintln!("unknown subcommand: {}", other);
            std::process::exit(1);
        }
    }
}

fn get_opt(args: &[String], flag: &str) -> String {
    args.chunks_exact(2)
        .find(|pair| pair[0] == flag)
        .map(|pair| pair[1].clone())
        .unwrap_or_default()
}

fn run_chunk_diff(args: &[String]) -> Result<(), String> {
    let snapshot_id = get_opt(args, "--snapshot-id");
    let kind = get_opt(args, "--kind");
    let template_id = get_opt(args, "--template-id");
    let base_image = get_opt(args, "--base-image");
    let origin_node = get_opt(args, "--origin-node");
    let origin_peer = get_opt(args, "--origin-peer");
    let bootstrap_token = get_opt(args, "--bootstrap-token");
    let input_dir = PathBuf::from(get_opt(args, "--input-dir"));
    let cas_dir = PathBuf::from(get_opt(args, "--cas-dir"));
    let parent_snapshot_id = get_opt(args, "--parent-snapshot-id");
    let parent_manifest_path = get_opt(args, "--parent-manifest");
    let output_manifest_path = PathBuf::from(get_opt(args, "--output-manifest"));
    let fp_json = get_opt(args, "--fingerprint-json");

    let parent: Option<SnapshotManifest> = if !parent_manifest_path.is_empty() {
        let bytes = fs::read(&parent_manifest_path).map_err(|e| format!("read parent manifest: {}", e))?;
        Some(serde_json::from_slice(&bytes).map_err(|_| "invalid parent manifest")?)
    } else {
        None
    };

    let fingerprint: CompatibilityFingerprint = if !fp_json.is_empty() {
        serde_json::from_str(&fp_json).map_err(|_| "invalid capture fingerprint")?
    } else {
        CompatibilityFingerprint::default()
    };

    let manifest = chunk_and_diff_snapshot(ChunkDiffInput {
        snapshot_id: &snapshot_id,
        kind: if kind.is_empty() { "GoldenTemplate" } else { &kind },
        template_id: &template_id,
        base_image: &base_image,
        origin_node_id: &origin_node,
        origin_peer_addr: &origin_peer,
        bootstrap_token: &bootstrap_token,
        raw_ckpt_dir: &input_dir,
        cas_root: &cas_dir,
        parent_snapshot_id: &parent_snapshot_id,
        parent_manifest: parent.as_ref(),
        fingerprint,
    })?;
    let raw = serde_json::to_vec_pretty(&manifest).map_err(|e| format!("encode manifest: {}", e))?;
    if let Some(p) = output_manifest_path.parent() {
        fs::create_dir_all(p).map_err(|e| format!("create manifest directory: {}", e))?;
    }
    fs::write(output_manifest_path, raw).map_err(|e| format!("write manifest: {}", e))
}

fn run_materialize(args: &[String]) {
    let manifest_path = PathBuf::from(get_opt(args, "--manifest"));
    let cas_dir = PathBuf::from(get_opt(args, "--cas-dir"));
    let output_dir = PathBuf::from(get_opt(args, "--output-dir"));

    let raw = match fs::read(&manifest_path) {
        Ok(b) => b,
        Err(e) => {
            eprintln!("read manifest {:?}: {}", manifest_path, e);
            std::process::exit(1);
        }
    };
    let manifest: SnapshotManifest = match serde_json::from_slice(&raw) {
        Ok(m) => m,
        Err(e) => {
            eprintln!("parse manifest: {}", e);
            std::process::exit(1);
        }
    };
    if let Err(e) = materialize_local_view(&manifest, &cas_dir, &output_dir) {
        eprintln!("materialize failed: {}", e);
        std::process::exit(1);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn supplied_capture_metadata_must_decode() {
        let fingerprint = vec!["--fingerprint-json".into(), "invalid".into()];
        assert_eq!(run_chunk_diff(&fingerprint).unwrap_err(), "invalid capture fingerprint");
        let dir = std::env::temp_dir().join(format!("kt-parent-{}", kt_protocol::now_unix_nanos()));
        fs::create_dir(&dir).unwrap();
        let parent = dir.join("parent.json");
        let args = vec!["--parent-manifest".into(), parent.to_string_lossy().into_owned()];
        assert!(run_chunk_diff(&args).unwrap_err().starts_with("read parent manifest"));
        fs::write(parent, b"invalid").unwrap();
        assert_eq!(run_chunk_diff(&args).unwrap_err(), "invalid parent manifest");
        fs::remove_dir_all(dir).unwrap();
    }
}
