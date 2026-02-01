package core

import (
	"os/exec"
	"strconv"
	"strings"
	"sync/atomic"
	"time"
)

// 📌 Монитор сети
type NetworkMonitor struct {
	prevBytesIn  atomic.Uint64
	prevBytesOut atomic.Uint64
	currentSpeedIn  atomic.Uint64  // байт/сек
	currentSpeedOut atomic.Uint64  // байт/сек
	isRunning    atomic.Bool
}

var globalNetMonitor *NetworkMonitor

// InitNetworkMonitor инициализирует монитор сети
func InitNetworkMonitor() *NetworkMonitor {
	if globalNetMonitor != nil {
		return globalNetMonitor
	}
	
	nm := &NetworkMonitor{}
	globalNetMonitor = nm
	
	// Первое измерение
	bytesIn, bytesOut := nm.getNetworkBytes()
	nm.prevBytesIn.Store(bytesIn)
	nm.prevBytesOut.Store(bytesOut)
	
	// Запуск мониторинга
	nm.isRunning.Store(true)
	go nm.monitor()
	
	return nm
}

// monitor постоянно измеряет скорость
func (nm *NetworkMonitor) monitor() {
	ticker := time.NewTicker(1 * time.Second)
	defer ticker.Stop()
	
	for nm.isRunning.Load() {
		<-ticker.C
		
		bytesIn, bytesOut := nm.getNetworkBytes()
		prevIn := nm.prevBytesIn.Load()
		prevOut := nm.prevBytesOut.Load()
		
		// Вычисление скорости (байт/сек)
		speedIn := bytesIn - prevIn
		speedOut := bytesOut - prevOut
		
		nm.currentSpeedIn.Store(speedIn)
		nm.currentSpeedOut.Store(speedOut)
		
		nm.prevBytesIn.Store(bytesIn)
		nm.prevBytesOut.Store(bytesOut)
	}
}

// getNetworkBytes получает текущие байты из сети (macOS)
func (nm *NetworkMonitor) getNetworkBytes() (uint64, uint64) {
	cmd := exec.Command("netstat", "-ib")
	output, err := cmd.Output()
	if err != nil {
		return 0, 0
	}
	
	lines := strings.Split(string(output), "\n")
	var totalBytesIn, totalBytesOut uint64
	
	for _, line := range lines {
		// Пропускаем заголовок и loopback интерфейсы
		if strings.Contains(line, "Name") || strings.Contains(line, "lo0") {
			continue
		}
		
		fields := strings.Fields(line)
		if len(fields) < 10 {
			continue
		}
		
		// Ищем активные интерфейсы (en0, en1 и т.д.)
		if strings.HasPrefix(fields[0], "en") {
			// Поле 7 = Ibytes (входящие), Поле 10 = Obytes (исходящие)
			if bytesIn, err := strconv.ParseUint(fields[6], 10, 64); err == nil {
				totalBytesIn += bytesIn
			}
			if bytesOut, err := strconv.ParseUint(fields[9], 10, 64); err == nil {
				totalBytesOut += bytesOut
			}
		}
	}
	
	return totalBytesIn, totalBytesOut
}

// GetCurrentSpeed возвращает текущую скорость (байт/сек)
func (nm *NetworkMonitor) GetCurrentSpeed() (download, upload uint64) {
	return nm.currentSpeedIn.Load(), nm.currentSpeedOut.Load()
}

// Stop останавливает мониторинг
func (nm *NetworkMonitor) Stop() {
	nm.isRunning.Store(false)
}

// GetGlobalNetMonitor возвращает глобальный монитор
func GetGlobalNetMonitor() *NetworkMonitor {
	if globalNetMonitor == nil {
		return InitNetworkMonitor()
	}
	return globalNetMonitor
}