#![allow(unsafe_code)]

use std::path::{Path, PathBuf};

use nanocode_computer::driver::Install;

fn file(path: &Path) -> PathBuf {
    std::fs::create_dir_all(path.parent().unwrap()).unwrap();
    std::fs::write(path, b"").unwrap();
    path.to_path_buf()
}

fn set(name: &str, value: Option<&Path>) {
    match value {
        Some(value) => unsafe { std::env::set_var(name, value) },
        None => unsafe { std::env::remove_var(name) },
    }
}

fn found() -> Option<PathBuf> {
    Install::installed().map(|install| install.path)
}

#[test]
fn installed_finds_the_driver_where_its_installers_and_users_put_it() {
    let root = std::env::temp_dir().join(format!("cua-driver-install-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&root);
    let binary = format!("cua-driver{}", std::env::consts::EXE_SUFFIX);
    let explicit = file(&root.join("explicit/my-driver"));
    let bin = root.join("bin");
    let on_path = file(&bin.join(&binary));
    let local = root.join("local");
    let local_driver = file(&local.join("Programs/Cua/cua-driver/bin/cua-driver.exe"));
    let profile = root.join("profile");
    let profile_driver = file(&profile.join(".cua-driver/packages/current/cua-driver.exe"));
    let empty = root.join("empty");
    std::fs::create_dir_all(&empty).unwrap();
    set("HOME", Some(&empty));
    set("LOCALAPPDATA", None);
    set("USERPROFILE", None);

    set("CUA_DRIVER_PATH", Some(&explicit));
    set("PATH", Some(&bin));
    assert_eq!(found(), Some(explicit), "CUA_DRIVER_PATH comes first");

    set("CUA_DRIVER_PATH", Some(&root.join("missing")));
    assert_eq!(
        found(),
        Some(on_path.clone()),
        "a CUA_DRIVER_PATH that is no file is skipped"
    );

    set("CUA_DRIVER_PATH", None);
    let joined = std::env::join_paths([&empty, &bin]).unwrap();
    unsafe { std::env::set_var("PATH", joined) };
    assert_eq!(
        found(),
        Some(on_path),
        "the first PATH directory holding the driver"
    );

    set("PATH", Some(&empty));
    set("USERPROFILE", Some(&profile));
    assert_eq!(
        found(),
        Some(profile_driver),
        "%USERPROFILE%\\.cua-driver\\packages\\current"
    );

    set("LOCALAPPDATA", Some(&local));
    assert_eq!(
        found(),
        Some(local_driver),
        "%LOCALAPPDATA%\\Programs\\Cua\\cua-driver\\bin"
    );

    set("LOCALAPPDATA", None);
    set("USERPROFILE", None);
    std::env::set_current_dir(&root).unwrap();
    file(&root.join(&binary));
    unsafe { std::env::set_var("PATH", "") };
    assert_ne!(
        found(),
        Some(PathBuf::from(&binary)),
        "an empty PATH entry never means the working directory"
    );
    let _ = std::fs::remove_dir_all(&root);
}
