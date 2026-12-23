//! Per-attempt memory limit in a cgroup v2 (RF-113, ADR-033).
//!
//! A process task that names `resources.memory` runs in a child cgroup of
//! the cgroup the worker is in: `memory.max` is the task's bytes and
//! `memory.swap.max` is `0`, so swap cannot evade the limit. The files are
//! written with `std::fs`; there is no dependency, daemon or setuid helper.
//!
//! A host that cannot create or write that cgroup refuses the attempt
//! before the process starts: a task that named a limit never runs
//! unlimited. The host configures delegation; RustFlow does not enable a
//! controller for it (ADR-033 decision 6).

#[cfg(any(target_os = "linux", test))]
use std::path::Path;
use std::path::PathBuf;
#[cfg(any(target_os = "linux", test))]
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

/// Why a limit cannot be enforced where only Linux has cgroup v2.
#[cfg(not(target_os = "linux"))]
const NOT_LINUX: &str =
    "a per-task memory limit is a cgroup v2 on Linux and this host is not Linux";

/// How often the attempt's cgroup is removed before giving up on it.
const REMOVE_ATTEMPTS: u32 = 10;

/// Pause between removal attempts.
const REMOVE_PAUSE: Duration = Duration::from_millis(20);

/// The cgroup created for one attempt; removed when the value is dropped.
pub(crate) struct MemoryLimit {
    dir: PathBuf,
}

impl MemoryLimit {
    /// Create this attempt's child cgroup and write its limit.
    ///
    /// `Err` says why the host cannot enforce the limit; the task must not
    /// start. Linux only: elsewhere every task with a limit is refused.
    pub(crate) fn create(bytes: u64) -> Result<Self, String> {
        #[cfg(target_os = "linux")]
        {
            Self::create_linux(bytes)
        }
        #[cfg(not(target_os = "linux"))]
        {
            let _ = bytes;
            Err(NOT_LINUX.to_owned())
        }
    }

    /// Move the task's process group leader into the cgroup. The group was
    /// created by the caller before this is called, so any process the task
    /// starts afterwards is in the cgroup too.
    pub(crate) fn place(&self, pid: i32) -> Result<(), String> {
        let path = self.dir.join("cgroup.procs");
        std::fs::write(&path, pid.to_string()).map_err(|e| {
            format!(
                "could not move pid {pid} into the cgroup {}: {e}",
                self.dir.display()
            )
        })
    }

    #[cfg(target_os = "linux")]
    fn create_linux(bytes: u64) -> Result<Self, String> {
        let text = std::fs::read_to_string(PROC_SELF_CGROUP)
            .map_err(|e| format!("could not read {PROC_SELF_CGROUP}: {e}"))?;
        let own = own_cgroup(&text)
            .ok_or_else(|| format!("{PROC_SELF_CGROUP} has no cgroup v2 (unified) entry"))?;
        let base = cgroup_path(&own);
        Self::create_at(&base, &child_name(), bytes)
    }

    /// Create a cgroup named `name` under `base` with the attempt's limit.
    /// Separate from [`MemoryLimit::create`] so the file work can be tested
    /// on a directory that is not a cgroup.
    #[cfg(any(target_os = "linux", test))]
    fn create_at(base: &Path, name: &str, bytes: u64) -> Result<Self, String> {
        let controllers_path = base.join("cgroup.controllers");
        let controllers = std::fs::read_to_string(&controllers_path).map_err(|e| {
            format!(
                "could not read {}: {e}; the host has not delegated a cgroup v2 subtree",
                controllers_path.display()
            )
        })?;
        if !lists(&controllers, "memory") {
            return Err(format!(
                "the `memory` controller is not in {} ({})",
                controllers_path.display(),
                controllers.trim()
            ));
        }
        let subtree_path = base.join("cgroup.subtree_control");
        let subtree = std::fs::read_to_string(&subtree_path).unwrap_or_default();
        if !lists(&subtree, "memory") {
            return Err(format!(
                "the `memory` controller is not enabled for child cgroups in {} ({})",
                subtree_path.display(),
                subtree.trim()
            ));
        }
        let dir = base.join(name);
        std::fs::create_dir(&dir)
            .map_err(|e| format!("could not create the cgroup {}: {e}", dir.display()))?;
        // Dropping `limit` removes the directory if a write fails here.
        let limit = Self { dir };
        let max = limit.dir.join("memory.max");
        std::fs::write(&max, bytes.to_string())
            .map_err(|e| format!("could not write {}: {e}", max.display()))?;
        let swap = limit.dir.join("memory.swap.max");
        std::fs::write(&swap, "0")
            .map_err(|e| format!("could not write {}: {e}", swap.display()))?;
        Ok(limit)
    }
}

impl Drop for MemoryLimit {
    fn drop(&mut self) {
        // The attempt's process group is killed and reaped before this runs.
        // A process that moved itself to another group can still be in the
        // cgroup for a moment: `cgroup.kill` stops what is left, then the
        // directory is removed in a short retry loop. A cgroup that still
        // refuses to go is left for the worker's cgroup to account for.
        for attempt in 0..REMOVE_ATTEMPTS {
            if std::fs::remove_dir(&self.dir).is_ok() {
                return;
            }
            if attempt == 0 {
                let _ = std::fs::write(self.dir.join("cgroup.kill"), "1");
            }
            std::thread::sleep(REMOVE_PAUSE);
        }
    }
}

/// The cgroup v2 path of this process, from the `0::` line of
/// `/proc/self/cgroup`; `None` when there is no unified entry.
#[cfg(any(target_os = "linux", test))]
fn own_cgroup(text: &str) -> Option<String> {
    text.lines()
        .find_map(|line| line.strip_prefix("0::"))
        .map(|path| path.trim().to_owned())
}

/// Where cgroup v2 is mounted on Linux.
#[cfg(any(target_os = "linux", test))]
const CGROUP_ROOT: &str = "/sys/fs/cgroup";

/// The unified hierarchy entry of a process, as Linux writes it.
#[cfg(target_os = "linux")]
const PROC_SELF_CGROUP: &str = "/proc/self/cgroup";

/// `<CGROUP_ROOT>` followed by `own`, a path relative to the cgroup root
/// (`/` is the root itself).
#[cfg(any(target_os = "linux", test))]
fn cgroup_path(own: &str) -> PathBuf {
    let mut path = PathBuf::from(CGROUP_ROOT);
    for part in own.split('/').filter(|p| !p.is_empty()) {
        path.push(part);
    }
    path
}

/// Whether a cgroup file (`cgroup.controllers`, `cgroup.subtree_control`)
/// lists `name`.
#[cfg(any(target_os = "linux", test))]
fn lists(text: &str, name: &str) -> bool {
    text.split_whitespace().any(|entry| entry == name)
}

/// A directory name for one attempt, unique within this worker process.
#[cfg(any(target_os = "linux", test))]
fn child_name() -> String {
    static NEXT: AtomicU64 = AtomicU64::new(0);
    let n = NEXT.fetch_add(1, Ordering::Relaxed);
    format!("rustflow-{}-{n}", std::process::id())
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

    use super::*;

    /// A fake cgroup root with one delegated cgroup, removed on drop.
    struct FakeRoot {
        root: PathBuf,
        base: PathBuf,
    }

    impl FakeRoot {
        fn new(tag: &str, controllers: &str, subtree: &str) -> Self {
            static NEXT: AtomicU64 = AtomicU64::new(0);
            let n = NEXT.fetch_add(1, Ordering::Relaxed);
            let root = std::env::temp_dir().join(format!(
                "rustflow-cgroup-test-{}-{tag}-{n}",
                std::process::id()
            ));
            let base = root.join("delegated");
            std::fs::create_dir_all(&base).unwrap();
            std::fs::write(base.join("cgroup.controllers"), controllers).unwrap();
            std::fs::write(base.join("cgroup.subtree_control"), subtree).unwrap();
            Self { root, base }
        }
    }

    impl Drop for FakeRoot {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.root);
        }
    }

    #[test]
    fn the_unified_entry_of_proc_self_cgroup_is_read() {
        let text = "12:cpuset:/batch\n0::/system.slice/rustflow-worker.service\n4:memory:/legacy\n";
        assert_eq!(
            own_cgroup(text).as_deref(),
            Some("/system.slice/rustflow-worker.service")
        );
        assert_eq!(own_cgroup("0::/\n").as_deref(), Some("/"));
        assert_eq!(own_cgroup("12:cpuset:/batch\n"), None);
    }

    #[test]
    fn the_cgroup_path_joins_root_and_entry() {
        assert_eq!(cgroup_path("/"), PathBuf::from("/sys/fs/cgroup"));
        assert_eq!(
            cgroup_path("/user.slice/session-1.scope"),
            PathBuf::from("/sys/fs/cgroup/user.slice/session-1.scope")
        );
    }

    #[test]
    fn controller_lists_are_read_by_token() {
        assert!(lists("cpu memory pids\n", "memory"));
        assert!(!lists("cpu pids\n", "memory"));
        assert!(!lists("memory", "mem"));
    }

    #[test]
    fn attempt_names_are_unique() {
        assert_ne!(child_name(), child_name());
        assert!(child_name().starts_with("rustflow-"));
    }

    #[test]
    fn a_cgroup_gets_the_limit_and_is_removed_afterwards() {
        let fake = FakeRoot::new("limit", "cpu memory pids\n", "memory pids\n");
        let limit = MemoryLimit::create_at(&fake.base, "attempt-1", 512 << 20).unwrap();
        let dir = limit.dir.clone();
        assert_eq!(
            std::fs::read_to_string(dir.join("memory.max")).unwrap(),
            (512u64 << 20).to_string()
        );
        assert_eq!(
            std::fs::read_to_string(dir.join("memory.swap.max")).unwrap(),
            "0"
        );
        // A cgroup's files are not directory entries, so `rmdir` removes a
        // real cgroup with them in place; a directory in tmp has to be
        // emptied first.
        std::fs::remove_file(dir.join("memory.max")).unwrap();
        std::fs::remove_file(dir.join("memory.swap.max")).unwrap();
        drop(limit);
        assert!(
            !dir.exists(),
            "the cgroup is removed when the limit is dropped"
        );
    }

    #[test]
    fn the_leader_pid_is_written_to_cgroup_procs() {
        let fake = FakeRoot::new("procs", "memory\n", "memory\n");
        let limit = MemoryLimit::create_at(&fake.base, "attempt-2", 64 << 20).unwrap();
        limit.place(4242).unwrap();
        assert_eq!(
            std::fs::read_to_string(fake.base.join("attempt-2/cgroup.procs")).unwrap(),
            "4242"
        );
    }

    #[test]
    fn a_base_without_the_memory_controller_is_refused() {
        let fake = FakeRoot::new("no-memory", "cpu pids\n", "cpu pids\n");
        let why = MemoryLimit::create_at(&fake.base, "attempt-3", 64 << 20)
            .err()
            .expect("without memory the limit cannot be enforced");
        assert!(why.contains("`memory`"), "{why}");
        assert!(why.contains("cgroup.controllers"), "{why}");
        assert!(!fake.base.join("attempt-3").exists(), "nothing was created");
    }

    #[test]
    fn a_base_that_did_not_enable_memory_for_children_is_refused() {
        let fake = FakeRoot::new("no-subtree", "cpu memory\n", "cpu\n");
        let why = MemoryLimit::create_at(&fake.base, "attempt-4", 64 << 20)
            .err()
            .expect("without subtree_control the child has no memory file");
        assert!(why.contains("`memory`"), "{why}");
        assert!(why.contains("cgroup.subtree_control"), "{why}");
        assert!(!fake.base.join("attempt-4").exists());
    }

    #[test]
    fn a_base_that_cannot_be_read_is_refused() {
        let fake = FakeRoot::new("missing", "memory\n", "memory\n");
        let missing = fake.root.join("not-there");
        let why = MemoryLimit::create_at(&missing, "attempt-5", 64 << 20)
            .err()
            .expect("no base, no cgroup");
        assert!(why.contains("cgroup.controllers"), "{why}");
    }

    #[test]
    fn a_cgroup_that_cannot_be_created_is_refused() {
        let fake = FakeRoot::new("bad-name", "memory\n", "memory\n");
        let why = MemoryLimit::create_at(&fake.base, "a/b", 64 << 20)
            .err()
            .expect("a name with a separator is not a cgroup");
        assert!(why.contains("could not create the cgroup"), "{why}");
    }

    #[test]
    fn a_dropped_limit_leaves_nothing_behind() {
        let fake = FakeRoot::new("drop", "memory\n", "memory\n");
        let limit = MemoryLimit::create_at(&fake.base, "attempt-6", 6 << 20).unwrap();
        let dir = limit.dir.clone();
        std::fs::remove_file(dir.join("memory.max")).unwrap();
        std::fs::remove_file(dir.join("memory.swap.max")).unwrap();
        drop(limit);
        assert!(!dir.exists());
    }

    #[cfg(not(target_os = "linux"))]
    #[test]
    fn a_host_that_is_not_linux_refuses_every_limit() {
        let why = MemoryLimit::create(64 << 20)
            .err()
            .expect("only Linux enforces the limit");
        assert!(why.contains("Linux"), "{why}");
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn the_workers_own_cgroup_is_where_the_attempt_cgroup_goes() {
        let text = std::fs::read_to_string(PROC_SELF_CGROUP).unwrap();
        let own = own_cgroup(&text).expect("a cgroup v2 host");
        assert!(own.starts_with('/'), "{own}");
        assert!(cgroup_path(&own).starts_with(CGROUP_ROOT));
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn a_running_host_either_refuses_or_creates_the_cgroup() {
        // Whichever way this host is configured, the answer must be one of
        // the two contracts of ADR-033: a cgroup with the limit, or a
        // reason the limit cannot be enforced. Never a silent success.
        match MemoryLimit::create(6 << 20) {
            Ok(limit) => {
                assert!(limit.dir.join("memory.max").exists());
                assert!(limit.dir.join("memory.swap.max").exists());
            }
            Err(why) => assert!(!why.is_empty()),
        }
    }
}
