package core

import (
	"fmt"
	"sync/atomic"
	"time"
)

// 📌 Счётчик трафика (потокобезопасный)
type TrafficCounter struct {
	bytesDownloaded atomic.Uint64
	bytesUploaded   atomic.Uint64
	startTime       time.Time
}

// NewTrafficCounter создаёт новый счётчик
func NewTrafficCounter() *TrafficCounter {
	return &TrafficCounter{
		startTime: time.Now(),
	}
}

// AddDownload добавляет скачанные байты
func (tc *TrafficCounter) AddDownload(bytes uint64) {
	tc.bytesDownloaded.Add(bytes)
}

// AddUpload добавляет отправленные байты
func (tc *TrafficCounter) AddUpload(bytes uint64) {
	tc.bytesUploaded.Add(bytes)
}

// GetStats возвращает текущую статистику
func (tc *TrafficCounter) GetStats() (download, upload uint64, duration time.Duration) {
	return tc.bytesDownloaded.Load(), tc.bytesUploaded.Load(), time.Since(tc.startTime)
}

// FormatBytes форматирует байты в читаемый вид
func FormatBytes(bytes uint64) string {
	const unit = 1024
	if bytes < unit {
		return fmt.Sprintf("%d B", bytes)
	}
	div, exp := uint64(unit), 0
	for n := bytes / unit; n >= unit; n /= unit {
		div *= unit
		exp++
	}
	return fmt.Sprintf("%.2f %cB", float64(bytes)/float64(div), "KMGTPE"[exp])
}

// FormatSpeed форматирует скорость в читаемый вид
func FormatSpeed(bytesPerSecond float64) string {
	return FormatBytes(uint64(bytesPerSecond)) + "/s"
}