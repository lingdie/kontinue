use std::fs;
use std::os::unix::fs::PermissionsExt;
use std::process::Command;
use std::thread;
use std::time::{Duration, Instant};

#[test]
fn background_wait_is_opt_in() {
    let dir = std::env::temp_dir().join(format!("kt-runsc-wait-{}", std::process::id()));
    fs::create_dir(&dir).unwrap();
    let native = dir.join("runsc");
    fs::write(
        &native,
        "#!/bin/sh\nprintf '%s\\n' \"$*\" >> \"$CALLS\"\n",
    )
    .unwrap();
    fs::set_permissions(&native, fs::Permissions::from_mode(0o700)).unwrap();
    for arm in ["default", "diagnostic"] {
        let mut wrapper = Command::new(env!("CARGO_BIN_EXE_kontinue-runsc"));
        wrapper
            .args(["restore", "--image-path=/fixture", "--detach", "instance"])
            .env("KONTINUE_REAL_RUNSC", &native)
            .env("KONTINUE_RUNSC_STATE_DIR", &dir)
            .env("KONTINUE_ARENA_SOCK", "")
            .env("CALLS", dir.join(arm))
            .env_remove("KONTINUE_TRACE_RESTORE_WAIT");
        if arm == "diagnostic" {
            wrapper.env("KONTINUE_TRACE_RESTORE_WAIT", "1");
        }
        assert!(wrapper.status().unwrap().success());
    }
    let deadline = Instant::now() + Duration::from_secs(3);
    loop {
        let calls = fs::read_to_string(dir.join("diagnostic")).unwrap();
        if calls
            .lines()
            .any(|line| line.contains("wait --restore instance"))
        {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "missing diagnostic wait: {calls}"
        );
        thread::sleep(Duration::from_millis(10));
    }
    let calls = fs::read_to_string(dir.join("default")).unwrap();
    assert!(calls.contains("restore") && !calls.contains("wait --restore"));
    fs::remove_dir_all(dir).unwrap();
}
