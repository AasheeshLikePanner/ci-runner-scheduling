//go:build linux || darwin

package placement

import (
	"errors"
	"os"
	"path/filepath"
	"syscall"
)

// Validate identity after flock. A racing opener of the old inode must not
// write to it after compaction. Symlink and hard-link aliases are unsupported.
func checkJournalPath(f *os.File, path string) error {
	st, err := f.Stat()
	if err != nil {
		return err
	}
	named, err := os.Lstat(path)
	if err != nil {
		return err
	}
	if !st.Mode().IsRegular() || !named.Mode().IsRegular() || !os.SameFile(st, named) {
		return errors.New("journal path identity changed")
	}
	if st.Mode().Perm()&0077 != 0 {
		return errors.New("journal permissions must deny group and other access")
	}
	if sys, ok := st.Sys().(*syscall.Stat_t); !ok || sys.Nlink != 1 {
		return errors.New("journal hard-link aliases are unsupported")
	}
	return nil
}

// Compact atomically replaces the log with a checksummed snapshot of its
// current state. It blocks admissions while encoding/syncing the snapshot.
// Both inodes are locked during replacement; the new directory entry must
// be durable before further commands can be acknowledged. Only a trusted
// process may manage the directory. Call periodically after retiring IDs.
func (j *Journal) Compact() error {
	j.mu.Lock()
	defer j.mu.Unlock()
	if err := j.available(); err != nil {
		return err
	}
	if err := checkJournalPath(j.f, j.path); err != nil {
		j.failed = err
		return j.available()
	}
	img := j.a.snapshot()
	dir := filepath.Dir(j.path)
	replacement, err := os.CreateTemp(dir, ".admission-compact-*")
	if err != nil {
		return err
	}
	tmp := replacement.Name()
	keep := false
	defer func() {
		if !keep {
			replacement.Close()
			os.Remove(tmp)
		}
	}()
	if err = lockJournal(replacement); err != nil {
		return err
	}
	if err = appendJournal(replacement, journalConfig{Format: 2, Image: &img}); err != nil {
		return err
	}
	d, err := os.Open(dir)
	if err != nil {
		return err
	}
	defer d.Close()
	if err = os.Rename(tmp, j.path); err != nil {
		return err
	}
	// After rename we must keep the new inode locked even if directory sync
	// fails. The old and new files contain equivalent acknowledged state.
	old := j.f
	j.f = replacement
	keep = true
	err = d.Sync()
	closeErr := old.Close()
	if err == nil {
		err = closeErr
	}
	if err != nil {
		j.failed = err
		return j.available()
	}
	return nil
}
