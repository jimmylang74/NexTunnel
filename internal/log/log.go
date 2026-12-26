package log

import (
	"fmt"
	"io"
	"log"
	"os"
	"path/filepath"
	"sync"
)

var (
	mu     sync.Mutex
	logger *log.Logger
	file   *os.File
)

// Init initializes the logger. It writes to both stdout and a fixed log file.
// If daemon is true, stdout output is suppressed (no console dependency).
// logPath is the fixed log file path.
func Init(logPath string, daemon bool) error {
	mu.Lock()
	defer mu.Unlock()

	// Ensure log directory exists
	dir := filepath.Dir(logPath)
	if err := os.MkdirAll(dir, 0755); err != nil {
		return fmt.Errorf("create log dir: %w", err)
	}

	// Open log file (append mode)
	f, err := os.OpenFile(logPath, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0644)
	if err != nil {
		return fmt.Errorf("open log file: %w", err)
	}

	var writers []io.Writer

	// Always write to file
	writers = append(writers, f)

	// Write to stdout only if not in daemon mode
	if !daemon {
		writers = append(writers, os.Stdout)
	}

	w := io.MultiWriter(writers...)
	logger = log.New(w, "", log.LstdFlags|log.Lmicroseconds)
	file = f

	return nil
}

// Close closes the log file.
func Close() {
	mu.Lock()
	defer mu.Unlock()
	if file != nil {
		file.Close()
		file = nil
	}
	logger = nil
}

func get() *log.Logger {
	mu.Lock()
	defer mu.Unlock()
	if logger == nil {
		// Fallback to stderr if not initialized
		return log.New(os.Stderr, "", log.LstdFlags)
	}
	return logger
}

func Infof(format string, v ...interface{}) {
	get().Output(2, "INFO  "+fmt.Sprintf(format, v...))
}

func Warnf(format string, v ...interface{}) {
	get().Output(2, "WARN  "+fmt.Sprintf(format, v...))
}

func Errorf(format string, v ...interface{}) {
	get().Output(2, "ERROR "+fmt.Sprintf(format, v...))
}

func Debugf(format string, v ...interface{}) {
	get().Output(2, "DEBUG "+fmt.Sprintf(format, v...))
}
