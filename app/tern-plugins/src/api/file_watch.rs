//! File watches for `tern.fs.watch` and the changes waiting for
//! `file_changed`.

pub use imp::{FileWatches, changed_files, next_changed_file, stop};
pub(super) use imp::{unwatch, watch};

use crate::vm::State;

#[cfg(any(target_os = "macos", target_os = "linux", windows))]
mod imp {
	use std::{
		collections::VecDeque,
		fs, io,
		path::{Path, PathBuf},
		sync::Arc,
		time::Duration,
	};

	use parking_lot::Mutex;
	use stencil_i18n::tr;
	use stencil_os::watch::{Event, FileWatch};
	use stencil_thread::{Qos, Wake, blocking};

	use super::State;
	use crate::api::fs::io_error;

	/// Most files one VM may watch.
	const MAX_FILE_WATCHES: usize = 64;
	/// How long changes are collected before the sink hears of them.
	const WATCH_LATENCY: Duration = Duration::from_millis(100);
	/// How many symlinks one watched path may follow.
	const MAX_SYMLINK_HOPS: usize = 40;

	/// A watched path and the file its final symlink points at, when it is a
	/// symlink.
	struct Watched {
		path:   PathBuf,
		target: Option<PathBuf>,
	}

	/// Watched files and the changes waiting for the VM's owner.
	struct Paths {
		watched: Vec<Watched>,
		changed: VecDeque<PathBuf>,
	}

	/// One VM's file watches and their sink.
	pub struct FileWatches {
		paths: Arc<Mutex<Paths>>,
		watch: Option<FileWatch>,
	}

	impl FileWatches {
		fn start(wake: Wake) -> io::Result<Self> {
			let paths = Arc::new(Mutex::new(Paths { watched: Vec::new(), changed: VecDeque::new() }));
			let sink_paths = Arc::clone(&paths);
			let watch = stencil_os::watch::files(WATCH_LATENCY, move |events| {
				let mut pushed = false;
				{
					let mut guard = sink_paths.lock();
					let Paths { watched, changed } = &mut *guard;
					for event in events {
						let path = match event {
							Event::File(path) | Event::Removed(path) => path,
							Event::Dir(_) | Event::Rescan(_) => continue,
						};
						for w in watched.iter() {
							if (w.path == path || w.target.as_deref() == Some(path.as_path()))
								&& !changed.contains(&w.path)
							{
								changed.push_back(w.path.clone());
								pushed = true;
							}
						}
					}
				}
				if pushed {
					wake.wake();
				}
			})?;
			Ok(Self { paths, watch: Some(watch) })
		}
	}

	impl Drop for FileWatches {
		fn drop(&mut self) {
			{
				let mut paths = self.paths.lock();
				paths.watched.clear();
				paths.changed.clear();
			}
			if let Some(watch) = self.watch.take() {
				// Its drop joins threads that may wait for the disk; the window
				// half drops a VM on the UI thread.
				let _ = blocking::run(Qos::Background, move || drop(watch));
			}
		}
	}

	fn used(watched: &[Watched], path: &Path) -> bool {
		watched
			.iter()
			.any(|w| w.path == path || w.target.as_deref() == Some(path))
	}

	fn raise(path: &Path, error: io::Error) -> mlua::Error {
		mlua::Error::runtime(io_error("watch", path, error))
	}

	fn limit_error() -> io::Error {
		io::Error::new(
			io::ErrorKind::InvalidInput,
			tr!("fs.watch_limit", limit = MAX_FILE_WATCHES.to_string()),
		)
	}

	/// `raw` resolved against the plugin directory, and that path made
	/// absolute.
	fn locate(state: &State, raw: &str) -> (PathBuf, io::Result<PathBuf>) {
		let resolved = state.resolve(raw);
		let absolute = std::path::absolute(&resolved);
		(resolved, absolute)
	}

	/// Follows a final symlink, also to a missing target. Relative links join
	/// the link's folder; paths stay absolute without canonicalizing.
	fn symlink_target(path: &Path) -> Option<PathBuf> {
		let mut current = path.to_path_buf();
		let mut target = None;
		for _ in 0..MAX_SYMLINK_HOPS {
			let Ok(meta) = fs::symlink_metadata(&current) else {
				break;
			};
			if !meta.file_type().is_symlink() {
				break;
			}
			let Ok(link) = fs::read_link(&current) else {
				break;
			};
			let next = if link.is_absolute() {
				link
			} else {
				current
					.parent()
					.map_or_else(|| link.clone(), |parent| parent.join(&link))
			};
			let next = std::path::absolute(&next).unwrap_or(next);
			target = Some(next.clone());
			current = next;
		}
		target
	}

	/// Starts watching `path`.
	///
	/// # Errors
	/// When the path is not a file, the watch limit is reached, or the watch
	/// cannot start.
	pub fn watch(state: &State, raw: &str) -> mlua::Result<()> {
		let (resolved, path) = locate(state, raw);
		let path = path.map_err(|e| raise(&resolved, e))?;
		let mut slot = state.file_watches.borrow_mut();
		if let Some(watches) = slot.as_ref() {
			let paths = watches.paths.lock();
			if paths.watched.iter().any(|w| w.path == path) {
				return Ok(());
			}
			if paths.watched.len() >= MAX_FILE_WATCHES {
				return Err(raise(&path, limit_error()));
			}
		}
		match fs::metadata(&path) {
			Ok(meta) if !meta.is_file() => {
				return Err(raise(
					&path,
					io::Error::new(io::ErrorKind::InvalidInput, tr!("fs.not_file")),
				));
			},
			Ok(_) => {},
			Err(error) if error.kind() == io::ErrorKind::NotFound => {},
			Err(error) => return Err(raise(&path, error)),
		}
		let target = symlink_target(&path);
		let watches = if let Some(watches) = slot.as_mut() {
			watches
		} else {
			let started = FileWatches::start(state.wake.clone()).map_err(|e| raise(&path, e))?;
			slot.insert(started)
		};
		watches
			.paths
			.lock()
			.watched
			.push(Watched { path: path.clone(), target: target.clone() });
		if let Some(watch) = watches.watch.as_ref() {
			watch.add(&path);
			if let Some(target) = &target {
				watch.add(target);
			}
		}
		Ok(())
	}

	/// Stops watching `path`; not watching it is a no-op.
	pub fn unwatch(state: &State, raw: &str) {
		let (resolved, path) = locate(state, raw);
		let path = path.unwrap_or(resolved);
		let slot = state.file_watches.borrow();
		let Some(watches) = slot.as_ref() else {
			return;
		};
		let mut paths = watches.paths.lock();
		let Some(index) = paths.watched.iter().position(|w| w.path == path) else {
			return;
		};
		let removed = paths.watched.remove(index);
		paths.changed.retain(|queued| *queued != removed.path);
		let mut remove = Vec::new();
		if !used(&paths.watched, &removed.path) {
			remove.push(removed.path);
		}
		if let Some(target) = removed.target
			&& !used(&paths.watched, &target)
		{
			remove.push(target);
		}
		drop(paths);
		if let Some(watch) = watches.watch.as_ref() {
			for path in &remove {
				watch.remove(path);
			}
		}
	}

	pub fn changed_files(state: &State) -> usize {
		state
			.file_watches
			.borrow()
			.as_ref()
			.map_or(0, |watches| watches.paths.lock().changed.len())
	}

	pub fn next_changed_file(state: &State) -> Option<String> {
		if state.pausing("file_changed") {
			return None;
		}
		let slot = state.file_watches.borrow();
		let watches = slot.as_ref()?;
		let path = watches.paths.lock().changed.pop_front()?;
		Some(path.to_string_lossy().into_owned())
	}

	pub fn stop(state: &State) {
		let watches = state.file_watches.borrow_mut().take();
		drop(watches);
	}
}

#[cfg(not(any(target_os = "macos", target_os = "linux", windows)))]
mod imp {
	use std::io;

	use stencil_i18n::tr;

	use super::State;
	use crate::api::fs::io_error;

	/// File watches are unavailable on this platform.
	pub struct FileWatches;

	pub fn watch(state: &State, raw: &str) -> mlua::Result<()> {
		let resolved = state.resolve(raw);
		let path = std::path::absolute(&resolved).unwrap_or(resolved);
		Err(mlua::Error::runtime(io_error(
			"watch",
			&path,
			io::Error::new(io::ErrorKind::Unsupported, tr!("fs.watch_unsupported")),
		)))
	}

	pub fn unwatch(_state: &State, _raw: &str) {}

	pub fn changed_files(_state: &State) -> usize {
		0
	}

	pub fn next_changed_file(_state: &State) -> Option<String> {
		None
	}

	pub fn stop(state: &State) {
		drop(state.file_watches.take());
	}
}

#[cfg(test)]
mod tests {
	use std::{
		fs,
		path::PathBuf,
		time::{Duration, Instant},
	};

	use stencil_i18n::Locale;
	use stencil_thread::Wake;

	use crate::{
		clock::Clock,
		vm::{Context, Failure, Owner, Profile, Setup, Vm},
	};

	const TIMEOUT: Duration = Duration::from_secs(10);

	struct Fixture {
		_tmp: tempfile::TempDir,
		dir:  PathBuf,
		vm:   Vm,
		wake: flume::Receiver<()>,
	}

	fn fixture() -> Fixture {
		let tmp = tempfile::tempdir().unwrap();
		let dir = tmp.path().join("plugin");
		fs::create_dir_all(&dir).unwrap();
		let (wake, rx) = flume::bounded(1);
		let vm = Vm::new(Setup {
			context: Context::Host,
			owner:   Owner {
				id: "watch-test".into(),
				name: "Watch Test".into(),
				dir: dir.clone(),
				..Owner::default()
			},
			profile: Profile::Plugin,
			data:    tmp.path().join("data"),
			wake:    Wake::Channel(wake),
			clock:   Clock::default(),
		})
		.unwrap();
		Fixture { _tmp: tmp, dir, vm, wake: rx }
	}

	fn call_watch(vm: &Vm, path: &str) {
		let path = serde_json::to_string(path).unwrap();
		vm.call("test", Duration::from_secs(5), |lua| {
			lua.load(format!("tern.fs.watch({path})"))
				.set_name("=test")
				.exec()
		})
		.unwrap();
	}

	fn call_unwatch(vm: &Vm, path: &str) {
		let path = serde_json::to_string(path).unwrap();
		vm.call("test", Duration::from_secs(5), |lua| {
			lua.load(format!("tern.fs.unwatch({path})"))
				.set_name("=test")
				.exec()
		})
		.unwrap();
	}

	fn wait_queued(vm: &Vm, wake: &flume::Receiver<()>) {
		let deadline = Instant::now() + TIMEOUT;
		loop {
			if vm.changed_files() > 0 {
				return;
			}
			let left = deadline.saturating_duration_since(Instant::now());
			assert!(!left.is_zero(), "no file change arrived");
			let _ = wake.recv_timeout(left);
		}
	}

	/// Waits for a change naming `expected`, skipping changes to other watched
	/// files.
	fn wait_for_change(vm: &Vm, wake: &flume::Receiver<()>, expected: &std::path::Path) {
		let deadline = Instant::now() + TIMEOUT;
		loop {
			while let Some(path) = vm.next_changed_file() {
				if PathBuf::from(path) == expected {
					return;
				}
			}
			let left = deadline.saturating_duration_since(Instant::now());
			assert!(!left.is_zero(), "no change for {}", expected.display());
			let _ = wake.recv_timeout(left);
		}
	}

	/// Drains changes until the watch has been quiet for a while.
	fn settle_changes(vm: &Vm, wake: &flume::Receiver<()>) {
		let quiet = Duration::from_millis(400);
		loop {
			while vm.next_changed_file().is_some() {}
			if wake.recv_timeout(quiet).is_err() {
				break;
			}
		}
	}

	/// Changes reported within `window`.
	fn changes_within(vm: &Vm, wake: &flume::Receiver<()>, window: Duration) -> Vec<PathBuf> {
		let deadline = Instant::now() + window;
		let mut changes = Vec::new();
		loop {
			while let Some(path) = vm.next_changed_file() {
				changes.push(PathBuf::from(path));
			}
			let left = deadline.saturating_duration_since(Instant::now());
			if left.is_zero() {
				return changes;
			}
			let _ = wake.recv_timeout(left);
		}
	}

	impl Fixture {
		fn eval(&self, code: &str) -> Result<(), Failure> {
			self
				.vm
				.call("test", Duration::from_secs(5), |lua| lua.load(code).set_name("=test").exec())
		}

		fn watch(&self, path: &str) {
			call_watch(&self.vm, path);
		}

		fn unwatch(&self, path: &str) {
			call_unwatch(&self.vm, path);
		}

		fn wait_queued(&self) {
			wait_queued(&self.vm, &self.wake);
		}

		fn wait_for(&self, expected: &std::path::Path) {
			wait_for_change(&self.vm, &self.wake, expected);
		}

		fn settle(&self) {
			settle_changes(&self.vm, &self.wake);
		}

		fn changes_for(&self, window: Duration) -> Vec<PathBuf> {
			changes_within(&self.vm, &self.wake, window)
		}
	}

	#[test]
	fn an_in_place_write_reports_the_resolved_absolute_path_without_an_initial_event() {
		let f = fixture();
		fs::write(f.dir.join("one.txt"), "one").unwrap();
		fs::write(f.dir.join("other.txt"), "other").unwrap();
		f.watch("one.txt");
		f.watch("other.txt");
		let other = f.dir.join("other.txt");
		fs::write(&other, "changed").unwrap();
		f.wait_queued();
		assert_eq!(f.vm.changed_files(), 1, "watching fired an initial event");
		assert_eq!(f.vm.next_changed_file(), Some(other.to_string_lossy().into_owned()));
		let one = f.dir.join("one.txt");
		fs::write(&one, "edited").unwrap();
		f.wait_for(&one);
		assert!(one.is_absolute());
	}

	#[test]
	fn atomic_replace_is_reported_and_later_writes_to_the_new_file_report_again() {
		let f = fixture();
		let path = f.dir.join("doc.txt");
		fs::write(&path, "v1").unwrap();
		f.watch("doc.txt");
		let tmp = f.dir.join("doc.tmp");
		fs::write(&tmp, "v2").unwrap();
		fs::rename(&tmp, &path).unwrap();
		f.wait_for(&path);
		f.settle();
		fs::write(&path, "v3").unwrap();
		f.wait_for(&path);
	}

	#[test]
	fn a_missing_file_and_a_file_in_a_missing_folder_report_when_created() {
		let f = fixture();
		f.watch("missing.txt");
		f.watch("missing-folder/inside.txt");
		let missing = f.dir.join("missing.txt");
		fs::write(&missing, "new").unwrap();
		f.wait_for(&missing);
		let inside = f.dir.join("missing-folder/inside.txt");
		fs::create_dir_all(inside.parent().unwrap()).unwrap();
		fs::write(&inside, "new").unwrap();
		f.wait_for(&inside);
	}

	#[test]
	fn a_removed_file_reports() {
		let f = fixture();
		let path = f.dir.join("gone.txt");
		fs::write(&path, "x").unwrap();
		f.watch("gone.txt");
		fs::remove_file(&path).unwrap();
		f.wait_for(&path);
		f.settle();
		fs::write(&path, "y").unwrap();
		f.wait_for(&path);
		f.settle();
		fs::write(&path, "z").unwrap();
		f.wait_for(&path);
	}

	#[cfg(unix)]
	#[test]
	fn a_symlink_reports_the_link_path_for_edits_replaces_removal_and_creation() {
		use std::os::unix::fs::symlink;

		let f = fixture();
		let targets = f.dir.join("targets");
		fs::create_dir_all(&targets).unwrap();

		// An edit through the target.
		let edit_real = targets.join("edit-real.txt");
		fs::write(&edit_real, "a").unwrap();
		let edit_link = f.dir.join("edit-link.txt");
		symlink("targets/edit-real.txt", &edit_link).unwrap();
		f.watch("edit-link.txt");
		fs::write(&edit_real, "b").unwrap();
		f.wait_for(&edit_link);
		f.unwatch("edit-link.txt");

		// An atomic replace of the target.
		let replace_real = targets.join("replace-real.txt");
		fs::write(&replace_real, "a").unwrap();
		let replace_link = f.dir.join("replace-link.txt");
		symlink("targets/replace-real.txt", &replace_link).unwrap();
		f.watch("replace-link.txt");
		let tmp = targets.join("replace.tmp");
		fs::write(&tmp, "b").unwrap();
		fs::rename(&tmp, &replace_real).unwrap();
		f.wait_for(&replace_link);
		f.unwatch("replace-link.txt");

		// The target deleted, then recreated, under one watch.
		let recreate_real = targets.join("recreate-real.txt");
		fs::write(&recreate_real, "a").unwrap();
		let recreate_link = f.dir.join("recreate-link.txt");
		symlink("targets/recreate-real.txt", &recreate_link).unwrap();
		f.watch("recreate-link.txt");
		fs::remove_file(&recreate_real).unwrap();
		f.wait_for(&recreate_link);
		f.settle();
		fs::write(&recreate_real, "b").unwrap();
		f.wait_for(&recreate_link);

		// A dangling link when its target appears.
		let dangling = f.dir.join("dangling.txt");
		symlink("targets/later.txt", &dangling).unwrap();
		f.watch("dangling.txt");
		fs::write(targets.join("later.txt"), "c").unwrap();
		f.wait_for(&dangling);
	}

	#[cfg(unix)]
	#[test]
	fn two_watched_names_of_one_target_both_report_and_unwatching_one_keeps_the_other() {
		use std::os::unix::fs::symlink;

		let f = fixture();
		let real = f.dir.join("real.txt");
		let link = f.dir.join("link.txt");
		fs::write(&real, "a").unwrap();
		symlink("real.txt", &link).unwrap();
		f.watch("real.txt");
		f.watch("link.txt");

		fs::write(&real, "b").unwrap();
		let deadline = Instant::now() + TIMEOUT;
		let mut got = std::collections::BTreeSet::new();
		loop {
			while let Some(path) = f.vm.next_changed_file() {
				got.insert(PathBuf::from(path));
			}
			if got.contains(&real) && got.contains(&link) {
				break;
			}
			let left = deadline.saturating_duration_since(Instant::now());
			assert!(!left.is_zero(), "both names never reported: {got:?}");
			let _ = f.wake.recv_timeout(left);
		}
		f.settle();

		f.unwatch("link.txt");
		fs::write(&real, "c").unwrap();
		f.wait_for(&real);
		let after = f.changes_for(Duration::from_millis(300));
		assert!(after.iter().all(|path| path != &link), "unwatched link reported: {after:?}");
	}

	#[test]
	fn a_directory_raises_not_a_file() {
		let f = fixture();
		fs::create_dir_all(f.dir.join("sub")).unwrap();
		let path = f.dir.join("sub");
		let code = format!("tern.fs.watch({})", serde_json::to_string("sub").unwrap());
		let failure = stencil_i18n::with_locale(Locale::EN, || f.eval(&code)).unwrap_err();
		let expected = format!("tern.fs.watch {}: not a file", path.display());
		assert_eq!(failure.first_line().trim_start_matches("runtime error: "), expected);
	}

	#[test]
	fn sixty_four_paths_work_and_the_next_raises_until_one_is_unwatched() {
		let f = fixture();
		for i in 0..64 {
			let name = format!("file-{i}.txt");
			fs::write(f.dir.join(&name), "x").unwrap();
			f.watch(&name);
		}
		f.watch("file-0.txt");
		let extra = "file-64.txt";
		fs::write(f.dir.join(extra), "x").unwrap();
		let code = format!("tern.fs.watch({})", serde_json::to_string(extra).unwrap());
		let failure = stencil_i18n::with_locale(Locale::EN, || f.eval(&code)).unwrap_err();
		let expected = format!(
			"tern.fs.watch {}: at most 64 files can be watched per plugin",
			f.dir.join(extra).display()
		);
		assert_eq!(failure.first_line().trim_start_matches("runtime error: "), expected);

		f.unwatch("file-0.txt");
		f.watch(extra);
	}

	#[test]
	fn a_burst_of_writes_becomes_one_queued_change() {
		let f = fixture();
		let path = f.dir.join("burst.txt");
		fs::write(&path, "").unwrap();
		f.watch("burst.txt");
		for i in 0..16 {
			fs::write(&path, format!("{i}")).unwrap();
		}
		f.wait_queued();
		assert_eq!(f.vm.changed_files(), 1);
		assert_eq!(f.vm.next_changed_file(), Some(path.to_string_lossy().into_owned()));
	}

	#[test]
	fn unwatch_drops_a_queued_change_and_nothing_comes_after() {
		let f = fixture();
		let watched = f.dir.join("watched.txt");
		let sentinel = f.dir.join("sentinel.txt");
		fs::write(&watched, "a").unwrap();
		fs::write(&sentinel, "a").unwrap();
		f.watch("watched.txt");
		f.watch("sentinel.txt");

		fs::write(&watched, "b").unwrap();
		f.wait_queued();
		assert_eq!(f.vm.changed_files(), 1);
		f.unwatch("watched.txt");
		assert_eq!(f.vm.changed_files(), 0);
		assert_eq!(f.vm.next_changed_file(), None);

		fs::write(&watched, "c").unwrap();
		fs::write(&sentinel, "b").unwrap();
		f.wait_for(&sentinel);
		let after = f.changes_for(Duration::from_millis(300));
		assert!(after.iter().all(|path| path != &watched), "unwatched file reported: {after:?}");
	}

	#[test]
	fn stopping_and_dropping_watches_stops_wakes() {
		let Fixture { _tmp, dir, vm, wake } = fixture();
		let path = dir.join("watched.txt");
		fs::write(&path, "a").unwrap();
		call_watch(&vm, "watched.txt");
		fs::write(&path, "b").unwrap();
		wait_for_change(&vm, &wake, &path);
		settle_changes(&vm, &wake);
		vm.stop_file_watches();
		while wake.try_recv().is_ok() {}
		fs::write(&path, "c").unwrap();
		assert_eq!(vm.changed_files(), 0);
		assert!(
			wake.recv_timeout(Duration::from_millis(300)).is_err(),
			"a stopped watch woke the VM"
		);

		call_watch(&vm, "watched.txt");
		fs::write(&path, "d").unwrap();
		wait_for_change(&vm, &wake, &path);
		settle_changes(&vm, &wake);
		drop(vm);
		fs::write(&path, "e").unwrap();
		assert!(wake.recv_timeout(Duration::from_millis(300)).is_err(), "a dropped VM was woken");
	}
}
