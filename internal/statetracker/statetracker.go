package statetracker

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"sync"

	"github.com/cenkalti/backoff/v4"
	"github.com/skibish/bunnysync/internal/bunnyclient"
	"golang.org/x/sync/errgroup"
)

const connectionsLimit = 25

type StateTracker struct {
	sync.RWMutex
	files map[string]string // key: filename, value: sha256 hash sum of file

	bc     *bunnyclient.BunnyClient
	w      io.Writer
	dryRun bool
	follow bool
}

func New(bc *bunnyclient.BunnyClient, w io.Writer, dryRun bool, follow bool) *StateTracker {
	return &StateTracker{
		files:  make(map[string]string),
		bc:     bc,
		w:      w,
		dryRun: dryRun,
		follow: follow,
	}
}

func (s *StateTracker) Initialize(ctx context.Context) error {
	s.Lock()
	defer s.Unlock()

	dirs := []string{"/"}

	for len(dirs) > 0 {
		dir := dirs[0]

		objects, err := s.bc.List(ctx, dir)
		if err != nil {
			return err
		}

		for _, object := range objects {
			if object.IsDirectory {
				dirs = append(dirs, object.CorrectedPath)
			} else {
				s.files[object.CorrectedPath] = object.Checksum
			}
		}

		dirs = dirs[1:]
	}

	return nil
}

func (s *StateTracker) Sync(ctx context.Context, srcDir string) error {
	err := verifyPath(srcDir)
	if err != nil {
		return err
	}

	g, gctx := errgroup.WithContext(ctx)
	paths := make(chan string, connectionsLimit)

	g.Go(func() error {
		defer close(paths)
		return s.walk(srcDir, func(path string, info os.FileInfo, err error) error {
			if err != nil {
				return err
			}
			if !info.Mode().IsRegular() {
				return nil
			}
			select {
			case paths <- path:
			case <-gctx.Done():
				return gctx.Err()
			}
			return nil
		})
	})

	numOfWorkers := 10
	for i := 0; i < numOfWorkers; i++ {
		g.Go(func() error {
			for path := range paths {
				b, err := os.ReadFile(path)
				if err != nil {
					return err
				}
				correctedFilePath := filepath.ToSlash(strings.TrimPrefix(path, srcDir)[1:])
				hash := getSha256Hash(b)
				remoteHash, ok := s.get(correctedFilePath)
				symbol := "~"
				if !ok {
					symbol = "+"
				}
				if !ok || hash != remoteHash {
					fmt.Fprintf(s.w, "%s %s\n", symbol, correctedFilePath)
					if !s.dryRun {
						op := func() error {
							return s.bc.Upload(ctx, correctedFilePath, b)
						}
						err = backoff.Retry(op, backoff.NewExponentialBackOff())
						if err != nil {
							return fmt.Errorf("failed to upload %q: %w", correctedFilePath, err)
						}
					}
				}

				s.delete(correctedFilePath)
				if gctx.Err() != nil {
					return gctx.Err()
				}
			}
			return nil
		})
	}

	if err := g.Wait(); err != nil {
		return fmt.Errorf("failed to upload: %w", err)
	}

	if err := s.cleanup(ctx); err != nil {
		return fmt.Errorf("failed to cleanup: %w", err)
	}

	return nil
}

func (s *StateTracker) cleanup(ctx context.Context) error {
	g, ctx := errgroup.WithContext(ctx)

	semaphore := make(chan struct{}, connectionsLimit)
	for k := range s.files {
		fname := k

		semaphore <- struct{}{}
		g.Go(func() error {
			defer func() {
				<-semaphore
			}()

			fmt.Fprintf(s.w, "- %s\n", fname)
			if !s.dryRun {
				op := func() error {
					return s.bc.Delete(ctx, fname)
				}
				err := backoff.Retry(op, backoff.NewExponentialBackOff())
				if err != nil {
					return fmt.Errorf("failed to delete %q: %w", fname, err)
				}
			}

			if ctx.Err() != nil {
				return ctx.Err()
			}

			return nil
		})
	}

	return g.Wait()
}

func (s *StateTracker) get(path string) (hash string, ok bool) {
	s.RLock()
	defer s.RUnlock()

	hash, ok = s.files[path]
	return
}

func (s *StateTracker) delete(path string) {
	s.Lock()
	defer s.Unlock()

	delete(s.files, path)
}

func verifyPath(path string) error {
	fi, err := os.Stat(path)
	if err != nil {
		return err
	}
	if !fi.IsDir() {
		return fmt.Errorf("%q is not a directory", path)
	}

	return nil
}

func getSha256Hash(b []byte) string {
	hash := sha256.Sum256(b)

	return strings.ToUpper(hex.EncodeToString(hash[:]))
}

const maxNestedLinks = 4

func (s *StateTracker) walk(root string, fn filepath.WalkFunc) error {
	if s.follow {
		return s.walkLinks(root, "", 0, fn)
	}
	return filepath.Walk(root, fn)
}

func (s *StateTracker) walkLinks(root string, symlink string, depth uint, fn filepath.WalkFunc) error {
	return filepath.Walk(root, func(path string, info os.FileInfo, err error) error {
		if err != nil {
			return err
		}

		// Handle symlink
		if (info.Mode() & os.ModeSymlink) != 0 {
			target, err := filepath.EvalSymlinks(path)
			if err != nil {
				return nil // Silently ignore broken links
			}

			info, err = os.Stat(target)
			if err != nil {
				return nil // Silently ignore broken links
			}

			if info.IsDir() {
				if depth < maxNestedLinks {
					if len(symlink) > 0 {
						path = filepath.Join(symlink, path[len(root):])
					}
					return s.walkLinks(target, path, depth+1, fn)
				}
				return nil
			}

			if !info.Mode().IsRegular() {
				return nil
			}
		}

		if len(symlink) > 0 {
			path = filepath.Join(symlink, path[len(root):])
		}

		return fn(path, info, err)
	})
}
