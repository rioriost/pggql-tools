//go:build simfault

// SPDX-License-Identifier: MIT
// Package simfault interrupts source I/O only in recovery drill builds.
package simfault

import (
	"errors"
	"io"
	"os"
	"path/filepath"
)

// readerOffline signals an injected reader failure, outside the service's
// transport retry policy. The Azure SDK recognizes the NonRetriable marker.
type readerOffline struct{}

func (readerOffline) Error() string  { return "source I/O unavailable during F2 recovery drill" }
func (readerOffline) NonRetriable()  {}
func IsReaderOffline(err error) bool { return errors.Is(err, readerOffline{}) }

type reader struct{ io.Reader }

func (r reader) Read(b []byte) (int, error) {
	if err := Check(); err != nil {
		return 0, err
	}
	return r.Reader.Read(b)
}

func Wrap(r io.Reader) io.Reader {
	if os.Getenv("PRODSIM_F2_JOB") == "" {
		return r
	}
	return reader{r}
}

// Check acknowledges only a read that actually encountered the outage.
func Check() error {
	job := os.Getenv("PRODSIM_F2_JOB")
	if job == "" {
		return nil
	}
	d := os.Getenv("PRODSIM_ROUTE_DIR")
	if d == "" {
		return errors.New("missing simulation route directory")
	}
	_, err := os.Stat(filepath.Join(d, "F2.offline"))
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	f, err := os.OpenFile(filepath.Join(d, "F2.blocked"), os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0600)
	if err == nil {
		_, err = f.WriteString(job)
		if closeErr := f.Close(); closeErr != nil {
			return closeErr
		}
	}
	if err != nil && !errors.Is(err, os.ErrExist) {
		return err
	}
	return readerOffline{}
}
