package output

import (
	"bufio"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
)

type WriteRequest struct {
	Filename string
	Lines    []string
}

type Writer struct {
	OutputDir string
	In        chan WriteRequest
}

func NewWriter(outputDir string) (*Writer, error) {
	if err := os.MkdirAll(outputDir, 0o755); err != nil {
		return nil, err
	}
	w := &Writer{
		OutputDir: outputDir,
		In:        make(chan WriteRequest),
	}
	return w, nil
}

func (w *Writer) Run() {
	for req := range w.In {
		if err := w.writeFile(req); err != nil {
			slog.Error("failed to write file",
				slog.String("error", err.Error()),
				slog.String("filename", req.Filename),
			)
		}
	}
}

func (w *Writer) writeFile(req WriteRequest) error {
	path := req.Filename
	if !filepath.IsAbs(req.Filename) {
		path = filepath.Join(w.OutputDir, req.Filename)
	}

	dir := filepath.Dir(path)
	if err := os.MkdirAll(dir, 0755); err != nil {
		return fmt.Errorf("failed to create directory %s: %w", dir, err)
	}

	f, err := os.Create(path)
	if err != nil {
		return fmt.Errorf("failed to create file %s: %w", path, err)
	}
	defer func() {
		if closeErr := f.Close(); closeErr != nil {
			slog.Error("failed to close file",
				slog.String("error", closeErr.Error()),
				slog.String("file", path),
			)
		}
	}()

	bw := bufio.NewWriter(f)
	for _, line := range req.Lines {
		if _, err := bw.WriteString(line); err != nil {
			return fmt.Errorf("failed to write line to %s: %w", path, err)
		}
		if err := bw.WriteByte('\n'); err != nil {
			return fmt.Errorf("failed to write newline to %s: %w", path, err)
		}
	}

	if err := bw.Flush(); err != nil {
		return fmt.Errorf("failed to flush buffer for %s: %w", path, err)
	}

	slog.Info("wrote file",
		slog.String("file", path),
		slog.Int("lines", len(req.Lines)),
	)
	return nil
}
