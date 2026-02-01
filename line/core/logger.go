package core

import (
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"time"
)

var logFile *os.File
var logMutex sync.Mutex

// InitLogger инициализирует систему логирования
func InitLogger() error {
	// Получаем путь к исполняемому файлу
	exePath, err := os.Executable()
	if err != nil {
		return fmt.Errorf("не удалось получить путь к программе: %w", err)
	}

	// Папка проекта (где находится исполняемый файл)
	projectDir := filepath.Dir(exePath)
	logPath := filepath.Join(projectDir, "line.log")

	// Удаляем старый лог файл если существует
	if _, err := os.Stat(logPath); err == nil {
		fmt.Printf("🗑️  Удаление старого лог-файла: %s\n", logPath)
		if err := os.Remove(logPath); err != nil {
			return fmt.Errorf("не удалось удалить старый лог: %w", err)
		}
	}

	// Создаём новый лог файл
	logFile, err = os.OpenFile(logPath, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0644)
	if err != nil {
		return fmt.Errorf("не удалось создать лог файл: %w", err)
	}

	// Записываем заголовок
	header := fmt.Sprintf("═══════════════════════════════════════════════\n")
	header += fmt.Sprintf("LINE - Network Load Generator\n")
	header += fmt.Sprintf("Запуск: %s\n", time.Now().Format("2006-01-02 15:04:05"))
	header += fmt.Sprintf("═══════════════════════════════════════════════\n\n")

	logFile.WriteString(header)

	fmt.Printf("✅ Лог-файл создан: %s\n\n", logPath)

	return nil
}

// Log записывает сообщение в лог
func Log(level, message string, args ...interface{}) {
	if logFile == nil {
		return
	}

	logMutex.Lock()
	defer logMutex.Unlock()

	timestamp := time.Now().Format("15:04:05")
	logMessage := fmt.Sprintf("[%s][%s] %s\n", timestamp, level, fmt.Sprintf(message, args...))

	// Записываем в файл
	logFile.WriteString(logMessage)

	// Принудительная запись на диск
	logFile.Sync()
}

// LogInfo записывает информационное сообщение
func LogInfo(message string, args ...interface{}) {
	Log("INFO", message, args...)
}

// LogWarning записывает предупреждение
func LogWarning(message string, args ...interface{}) {
	Log("WARN", message, args...)
}

// LogError записывает ошибку
func LogError(message string, args ...interface{}) {
	Log("ERROR", message, args...)
}

// LogDebug записывает отладочную информацию
func LogDebug(message string, args ...interface{}) {
	Log("DEBUG", message, args...)
}

// LogStats записывает статистику в компактном формате
func LogStats(down, up uint64, downSpeed, upSpeed float64, threads int32) {
	stats := fmt.Sprintf("D:%s(%s) U:%s(%s) T:%d",
		FormatBytes(down),
		FormatSpeed(downSpeed),
		FormatBytes(up),
		FormatSpeed(upSpeed),
		threads,
	)
	Log("STATS", stats)
}

// LogThreadChange логирует изменение потоков
func LogThreadChange(oldThreads, newThreads int32, reason string) {
	Log("THREAD", "%d→%d | %s", oldThreads, newThreads, reason)
}

// LogEfficiency логирует эффективность
func LogEfficiency(threads int32, speed uint64, efficiency uint64, status string) {
	Log("EFFICIENCY", "T:%d S:%s E:%s/t %s",
		threads,
		FormatSpeed(float64(speed)),
		FormatSpeed(float64(efficiency)),
		status)
}

// LogNetworkUsage логирует использование сети
func LogNetworkUsage(programDown, programUp, realDown, realUp uint64) {
	Log("NETWORK", "Program[D:%s U:%s] Real[D:%s U:%s]",
		FormatSpeed(float64(programDown)),
		FormatSpeed(float64(programUp)),
		FormatSpeed(float64(realDown)),
		FormatSpeed(float64(realUp)))
}

// LogThread логирует изменение количества потоков
func LogThread(oldValue, newValue int32, reason string) {
	logMutex.Lock()
	defer logMutex.Unlock()

	timestamp := time.Now().Format("15:04:05")
	message := fmt.Sprintf("[%s][THREAD] %d→%d | %s\n", timestamp, oldValue, newValue, reason)

	fmt.Print(message)

	if logFile != nil {
		logFile.WriteString(message)
		logFile.Sync()
	}
}

// CloseLogger закрывает лог файл
func CloseLogger() {
	if logFile != nil {
		logMutex.Lock()
		defer logMutex.Unlock()

		footer := fmt.Sprintf("\n═══════════════════════════════════════════════\n")
		footer += fmt.Sprintf("Завершение: %s\n", time.Now().Format("2006-01-02 15:04:05"))
		footer += fmt.Sprintf("═══════════════════════════════════════════════\n")

		logFile.WriteString(footer)
		logFile.Close()

		fmt.Println("\n📝 Логи сохранены в line.log")
	}
}
