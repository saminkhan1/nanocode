#![allow(unsafe_code)]

use std::{
    ffi::OsString,
    path::{Path, PathBuf},
    sync::{Mutex, MutexGuard, PoisonError},
};

use nanocode_computer::driver::Install;

const VARS: [&str; 5] = [
    "CUA_DRIVER_PATH",
    "PATH",
    "HOME",
    "LOCALAPPDATA",
    "USERPROFILE",
];
static ENV: Mutex<()> = Mutex::new(());

/// Holds the process env and cwd for one test, starting with every lookup var
/// unset, and puts them back and removes its temp root when dropped.
struct Scene {
    root: PathBuf,
    cwd: PathBuf,
    saved: Vec<(&'static str, Option<OsString>)>,
    _lock: MutexGuard<'static, ()>,
}

impl Scene {
    fn new(name: &str) -> Self {
        let lock = ENV.lock().unwrap_or_else(PoisonError::into_inner);
        let root = std::env::temp_dir().join(format!("cua-driver-{name}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&root);
        std::fs::create_dir_all(&root).unwrap();
        let root = root.canonicalize().unwrap();
        let saved = VARS.map(|var| (var, std::env::var_os(var))).to_vec();
        for var in VARS {
            unsafe { std::env::remove_var(var) };
        }
        Self {
            root,
            cwd: std::env::current_dir().unwrap(),
            saved,
            _lock: lock,
        }
    }

    fn dir(&self, path: &str) -> PathBuf {
        let dir = self.root.join(path);
        std::fs::create_dir_all(&dir).unwrap();
        dir
    }

    fn file(&self, path: &str, mode: u32) -> PathBuf {
        let path = self.root.join(path);
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        std::fs::write(&path, b"").unwrap();
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt as _;
            std::fs::set_permissions(&path, std::fs::Permissions::from_mode(mode)).unwrap();
        }
        #[cfg(not(unix))]
        let _ = mode;
        path
    }

    fn driver(&self, dir: &str) -> PathBuf {
        self.file(&format!("{dir}/{}", binary()), 0o755)
    }

    fn set(&self, name: &str, value: impl AsRef<std::ffi::OsStr>) {
        unsafe { std::env::set_var(name, value) };
    }

    fn path(&self, dirs: &[&Path]) {
        self.set("PATH", std::env::join_paths(dirs).unwrap());
    }

    /// The driver found must be an absolute path outside this test's root:
    /// only one of the fixed install locations, never a cwd-relative decoy.
    fn assert_not_planted(&self, why: &str) {
        if let Some(path) = found() {
            assert!(
                path.is_absolute() && !path.starts_with(&self.root),
                "{why}: chose {}",
                path.display()
            );
        }
    }
}

impl Drop for Scene {
    fn drop(&mut self) {
        let _ = std::env::set_current_dir(&self.cwd);
        for (var, value) in &self.saved {
            match value {
                Some(value) => unsafe { std::env::set_var(var, value) },
                None => unsafe { std::env::remove_var(var) },
            }
        }
        let _ = std::fs::remove_dir_all(&self.root);
    }
}

fn binary() -> String {
    format!("cua-driver{}", std::env::consts::EXE_SUFFIX)
}

fn found() -> Option<PathBuf> {
    Install::installed().map(|install| install.path)
}

#[test]
fn cua_driver_path_comes_first_and_is_skipped_unless_an_absolute_executable() {
    let scene = Scene::new("explicit");
    let explicit = scene.file("explicit/my-driver", 0o755);
    let bin = scene.dir("bin");
    let on_path = scene.driver("bin");
    scene.path(&[&bin]);

    scene.set("CUA_DRIVER_PATH", &explicit);
    assert_eq!(found(), Some(explicit), "CUA_DRIVER_PATH comes first");

    scene.set("CUA_DRIVER_PATH", scene.root.join("missing"));
    assert_eq!(found(), Some(on_path.clone()), "a missing CUA_DRIVER_PATH");

    scene.set("CUA_DRIVER_PATH", scene.dir("a-directory"));
    assert_eq!(
        found(),
        Some(on_path.clone()),
        "a directory CUA_DRIVER_PATH"
    );

    std::env::set_current_dir(&scene.root).unwrap();
    scene.set("CUA_DRIVER_PATH", "explicit/my-driver");
    assert_eq!(
        found(),
        Some(on_path),
        "a relative CUA_DRIVER_PATH is checked against cwd but spawned through PATH"
    );
}

#[test]
fn installed_finds_the_driver_without_home() {
    let scene = Scene::new("no-home");
    let explicit = scene.file("explicit/my-driver", 0o755);
    let empty = scene.dir("empty");
    let bin = scene.dir("bin");
    let on_path = scene.driver("bin");

    scene.set("CUA_DRIVER_PATH", &explicit);
    assert_eq!(found(), Some(explicit), "CUA_DRIVER_PATH without HOME");

    unsafe { std::env::remove_var("CUA_DRIVER_PATH") };
    scene.path(&[&empty, &bin]);
    assert_eq!(
        found(),
        Some(on_path),
        "the first PATH directory holding it"
    );

    #[cfg(windows)]
    {
        scene.path(&[&empty]);
        let profile = scene.file(".cua-driver/packages/current/cua-driver.exe", 0o755);
        scene.set("USERPROFILE", &scene.root);
        assert_eq!(found(), Some(profile), "%USERPROFILE% without HOME");
    }
}

#[test]
fn a_non_executable_file_is_passed_over_for_a_later_executable_one() {
    let scene = Scene::new("mode");
    let plain = scene.dir("plain");
    scene.file(&format!("plain/{}", binary()), 0o644);
    let bin = scene.dir("bin");
    let on_path = scene.driver("bin");
    scene.path(&[&plain, &bin]);
    let expected = if cfg!(unix) {
        on_path
    } else {
        plain.join(binary())
    };
    assert_eq!(found(), Some(expected));

    #[cfg(unix)]
    {
        let explicit = scene.file("explicit/my-driver", 0o644);
        scene.set("CUA_DRIVER_PATH", &explicit);
        assert_eq!(
            found(),
            Some(bin.join(binary())),
            "a non-executable CUA_DRIVER_PATH is skipped"
        );
    }
}

#[test]
fn relative_or_empty_path_entries_never_reach_the_working_directory() {
    let scene = Scene::new("path-cwd");
    scene.driver(".");
    scene.driver("sub");
    let bin = scene.dir("bin");
    let on_path = scene.driver("bin");
    std::env::set_current_dir(&scene.root).unwrap();

    let relative = [".", "./sub", "", "sub"].map(PathBuf::from);
    scene.set(
        "PATH",
        std::env::join_paths(relative.iter().chain([&bin])).unwrap(),
    );
    assert_eq!(found(), Some(on_path), "relative PATH entries are skipped");

    scene.set("PATH", std::env::join_paths(&relative).unwrap());
    scene.assert_not_planted("only relative PATH entries");
}

#[test]
fn empty_or_relative_base_dirs_never_reach_the_working_directory() {
    let scene = Scene::new("base-cwd");
    scene.file(".local/bin/cua-driver", 0o755);
    scene.file("Programs/Cua/cua-driver/bin/cua-driver.exe", 0o755);
    scene.file(".cua-driver/packages/current/cua-driver.exe", 0o755);
    scene.file("home/.local/bin/cua-driver", 0o755);
    std::env::set_current_dir(&scene.root).unwrap();
    scene.path(&[&scene.dir("empty")]);

    for base in ["", "home"] {
        for var in ["HOME", "LOCALAPPDATA", "USERPROFILE"] {
            scene.set(var, base);
        }
        scene.assert_not_planted(&format!("HOME, LOCALAPPDATA and USERPROFILE = {base:?}"));
    }
}

#[test]
fn windows_install_dirs_are_searched_only_on_windows() {
    let scene = Scene::new("windows");
    let local = scene.file("local/Programs/Cua/cua-driver/bin/cua-driver.exe", 0o755);
    let profile = scene.file("profile/.cua-driver/packages/current/cua-driver.exe", 0o755);
    scene.path(&[&scene.dir("empty")]);
    scene.set("HOME", scene.dir("home"));
    scene.set("USERPROFILE", scene.root.join("profile"));

    if cfg!(windows) {
        assert_eq!(
            found(),
            Some(profile),
            "%USERPROFILE%\\.cua-driver\\packages\\current"
        );
        scene.set("LOCALAPPDATA", scene.root.join("local"));
        assert_eq!(
            found(),
            Some(local),
            "%LOCALAPPDATA% comes before %USERPROFILE%"
        );
    } else {
        scene.set("LOCALAPPDATA", scene.root.join("local"));
        scene.assert_not_planted("Windows install dirs off Windows");
    }
}
