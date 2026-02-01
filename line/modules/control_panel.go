package modules

import (
	"fmt"
	"line/core"
	"os"
	"os/exec"
	"sync/atomic"
	"time"
)

// 📌 Панель управления
type ControlPanel struct {
	maxThreads     atomic.Int32
	currentThreads atomic.Int32
	downloadLimit  atomic.Uint64 // байт/сек
	uploadLimit    atomic.Uint64 // байт/сек
	paused         atomic.Bool

	// Команды
	increaseThreads  chan int
	decreaseThreads  chan int
	setDownloadLimit chan uint64
	setUploadLimit   chan uint64
	togglePause      chan bool
}

// NewControlPanel создаёт панель управления
func NewControlPanel(initialThreads int) *ControlPanel {
	cp := &ControlPanel{
		increaseThreads:  make(chan int, 10),
		decreaseThreads:  make(chan int, 10),
		setDownloadLimit: make(chan uint64, 10),
		setUploadLimit:   make(chan uint64, 10),
		togglePause:      make(chan bool, 10),
	}

	cp.maxThreads.Store(2000) // 🔥 УВЕЛИЧЕНО: до 2000 потоков
	cp.currentThreads.Store(int32(initialThreads))
	cp.downloadLimit.Store(0) // 0 = без лимита
	cp.uploadLimit.Store(0)
	cp.paused.Store(false)

	return cp
}

func (cp *ControlPanel) IncreaseThreads(amount int) {
	current := cp.currentThreads.Load()
	max := cp.maxThreads.Load()

	newValue := current + int32(amount)
	if newValue > max {
		newValue = max
	}

	cp.currentThreads.Store(newValue)
	cp.increaseThreads <- int(newValue - current)

	core.LogInfo("Потоки изменены: %d → %d", current, newValue)
}

// DecreaseThreads уменьшает количество потоков
func (cp *ControlPanel) DecreaseThreads(amount int) {
	current := cp.currentThreads.Load()

	newValue := current - int32(amount)
	if newValue < 10 {
		newValue = 10
	}

	cp.currentThreads.Store(newValue)
	cp.decreaseThreads <- int(current - newValue)
}

// SetDownloadLimit устанавливает лимит download (байт/сек)
func (cp *ControlPanel) SetDownloadLimit(bytesPerSec uint64) {
	cp.downloadLimit.Store(bytesPerSec)
}

// SetUploadLimit устанавливает лимит upload (байт/сек)
func (cp *ControlPanel) SetUploadLimit(bytesPerSec uint64) {
	cp.uploadLimit.Store(bytesPerSec)
}

// TogglePause переключает паузу
func (cp *ControlPanel) TogglePause() {
	current := cp.paused.Load()
	cp.paused.Store(!current)
}

// IsPaused проверяет на паузу
func (cp *ControlPanel) IsPaused() bool {
	return cp.paused.Load()
}

// GetCurrentThreads возвращает текущее количество потоков
func (cp *ControlPanel) GetCurrentThreads() int32 {
	return cp.currentThreads.Load()
}

// GetDownloadLimit возвращает лимит download
func (cp *ControlPanel) GetDownloadLimit() uint64 {
	return cp.downloadLimit.Load()
}

// GetUploadLimit возвращает лимит upload
func (cp *ControlPanel) GetUploadLimit() uint64 {
	return cp.uploadLimit.Load()
}

// ShouldThrottle проверяет нужно ли ограничить скорость
func (cp *ControlPanel) ShouldThrottle(currentSpeed, limit uint64) bool {
	if limit == 0 {
		return false
	}
	return currentSpeed >= limit
}

// DrawControlPanel рисует панель управления
func (cp *ControlPanel) DrawControlPanel(smartStatus string) string {
	current := cp.currentThreads.Load()
	max := cp.maxThreads.Load()
	percent := int(float64(current) / float64(max) * 100)

	downLimit := cp.downloadLimit.Load()
	upLimit := cp.uploadLimit.Load()
	paused := cp.paused.Load()

	panel := "╔═══════════════════════════════════════════════╗\n"
	panel += "║  🎮 ПАНЕЛЬ УПРАВЛЕНИЯ                         ║\n"
	panel += "║  [↑] +50  [↓] -50  [A] 🧠Авто  [P] Пауза     ║\n"
	panel += "║  [L] Лимиты  [Q] Выход                        ║\n"
	panel += "╠═══════════════════════════════════════════════╣\n"

	// Статус умной оптимизации
	if smartStatus != "" {
		panel += fmt.Sprintf("║  🧠 Умный режим: %-28s ║\n", smartStatus)
		panel += "╠═══════════════════════════════════════════════╣\n"
	}

	// Статус паузы
	if paused {
		panel += "║  ⏸️  ПАУЗА АКТИВНА                            ║\n"
	} else {
		panel += "║  ▶️  РАБОТАЕТ                                 ║\n"
	}

	// Потоки
	bar := cp.createProgressBar(percent, 30)
	panel += fmt.Sprintf("║  Потоки: %d/%d  [%s] %d%%   ║\n", current, max, bar, percent)

	// Лимиты
	if downLimit > 0 {
		panel += fmt.Sprintf("║  📥 Лимит Download: %-25s║\n", formatSpeed(downLimit))
	} else {
		panel += "║  📥 Лимит Download: БЕЗ ЛИМИТА               ║\n"
	}

	if upLimit > 0 {
		panel += fmt.Sprintf("║  📤 Лимит Upload:   %-25s║\n", formatSpeed(upLimit))
	} else {
		panel += "║  📤 Лимит Upload:   БЕЗ ЛИМИТА               ║\n"
	}

	panel += "╚═══════════════════════════════════════════════╝"

	return panel
}

// createProgressBar создаёт прогресс бар
func (cp *ControlPanel) createProgressBar(percent, width int) string {
	filled := (percent * width) / 100
	bar := ""
	for i := 0; i < width; i++ {
		if i < filled {
			bar += "█"
		} else {
			bar += "░"
		}
	}
	return bar
}

// formatSpeed форматирует скорость
func formatSpeed(bytesPerSec uint64) string {
	mbps := float64(bytesPerSec) / (1024 * 1024)
	return fmt.Sprintf("%.1f MB/s", mbps)
}

// StartKeyboardListener запускает слушатель клавиш
func (cp *ControlPanel) StartKeyboardListener(smartOptimizer *SmartOptimizer) {
	go func() {
		// Переключаем терминал в raw режим
		exec.Command("stty", "-F", "/dev/tty", "cbreak", "min", "1").Run()
		exec.Command("stty", "-F", "/dev/tty", "-echo").Run()

		defer func() {
			exec.Command("stty", "-F", "/dev/tty", "echo").Run()
			exec.Command("stty", "-F", "/dev/tty", "-cbreak").Run()
		}()

		var b []byte = make([]byte, 1)
		for {
			os.Stdin.Read(b)
			key := string(b[0])

			switch key {
			case "w", "W", "1":
				cp.IncreaseThreads(50) // 🔥 Увеличиваем сразу на 50
			case "s", "S", "2":
				cp.DecreaseThreads(50)
			case "a", "A":
				if smartOptimizer != nil {
					smartOptimizer.Toggle()
				}
			case "p", "P":
				cp.TogglePause()
			case "l", "L":
				cp.setLimitsInteractive()
			case "q", "Q":
				os.Exit(0)
			}

			time.Sleep(50 * time.Millisecond)
		}
	}()
}

// setLimitsInteractive интерактивная установка лимитов
func (cp *ControlPanel) setLimitsInteractive() {
	fmt.Print("\n📥 Лимит Download (MB/s, 0=без лимита): ")
	var downMB float64
	fmt.Scanln(&downMB)
	cp.SetDownloadLimit(uint64(downMB * 1024 * 1024))

	fmt.Print("📤 Лимит Upload (MB/s, 0=без лимита): ")
	var upMB float64
	fmt.Scanln(&upMB)
	cp.SetUploadLimit(uint64(upMB * 1024 * 1024))

	fmt.Println("✅ Лимиты установлены!")
}
