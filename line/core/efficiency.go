package core

import (
	"sync/atomic"
	"time"
)

// 📌 Монитор эффективности
type EfficiencyMonitor struct {
	lastThreads     atomic.Int32
	lastSpeed       atomic.Uint64
	lastChangeTime  time.Time
	speedChange     atomic.Int32  // Процент изменения скорости
	recommendation  string
}

var globalEffMonitor *EfficiencyMonitor

// InitEfficiencyMonitor инициализирует монитор
func InitEfficiencyMonitor() *EfficiencyMonitor {
	if globalEffMonitor != nil {
		return globalEffMonitor
	}
	
	em := &EfficiencyMonitor{
		lastChangeTime: time.Now(),
		recommendation: "НАБОР ДАННЫХ... ⏳",
	}
	globalEffMonitor = em
	return em
}

// GetNetworkUsage вычисляет использование сети в %
func (em *EfficiencyMonitor) GetNetworkUsage(currentSpeed, maxSpeed uint64) int {
	if maxSpeed == 0 {
		return 0
	}
	usage := int((float64(currentSpeed) / float64(maxSpeed)) * 100)
	if usage > 100 {
		usage = 100
	}
	return usage
}

// GetEfficiency вычисляет эффективность на 1 поток
func (em *EfficiencyMonitor) GetEfficiency(threads int32, currentSpeed uint64) uint64 {
	if threads == 0 {
		return 0
	}
	return uint64(float64(currentSpeed) / float64(threads))
}

// GetStatus возвращает текущий статус эффективности
func (em *EfficiencyMonitor) GetStatus() string {
	speedDiff := em.speedChange.Load()
	
	if speedDiff > 50 {
		return "ОТЛИЧНО 📈"
	} else if speedDiff > 20 {
		return "ХОРОШО ✅"
	} else if speedDiff > 0 {
		return "НОРМА ⚠️"
	} else if speedDiff > -10 {
		return "ПРЕДЕЛ 🔴"
	} else {
		return "ПЕРЕГРУЗ 🔻"
	}
}

// GetRecommendation возвращает рекомендацию
func (em *EfficiencyMonitor) GetRecommendation() string {
	return em.recommendation
}

// UpdateThreads обновляет информацию о потоках
func (em *EfficiencyMonitor) UpdateThreads(threads int32, currentSpeed uint64) {
	lastThreads := em.lastThreads.Load()
	lastSpeed := em.lastSpeed.Load()
	
	// ВАЖНО: Обновляем ТОЛЬКО если количество потоков ИЗМЕНИЛОСЬ!
	if lastThreads != threads && lastThreads > 0 && lastSpeed > 0 {
		// Вычисляем изменение скорости в процентах
		var speedDiff int32
		if lastSpeed > 0 {
			speedDiff = int32(((float64(currentSpeed) - float64(lastSpeed)) / float64(lastSpeed)) * 100)
		}
		em.speedChange.Store(speedDiff)
		
		// Определяем рекомендацию
		if speedDiff > 50 {
			em.recommendation = "МОЖНО ДОБАВИТЬ ПОТОКИ"
		} else if speedDiff > 20 {
			em.recommendation = "ХОРОШАЯ ЭФФЕКТИВНОСТЬ ✅"
		} else if speedDiff > 0 {
			em.recommendation = "СЛАБЫЙ ПРИРОСТ ⚠️"
		} else if speedDiff > -10 {
			em.recommendation = "ПРЕДЕЛ ДОСТИГНУТ 🔴"
		} else {
			em.recommendation = "УБАВИТЬ ПОТОКИ"
		}
		
		// Логирование изменения
		efficiency := em.GetEfficiency(threads, currentSpeed)
		status := em.GetStatus()
		LogEfficiency(threads, currentSpeed, efficiency, status)
		LogThreadChange(lastThreads, threads, em.recommendation)
		
		// Сохраняем новые значения
		em.lastThreads.Store(threads)
		em.lastSpeed.Store(currentSpeed)
		em.lastChangeTime = time.Now()
	} else if lastThreads == 0 {
		// Первое измерение
		em.lastThreads.Store(threads)
		em.lastSpeed.Store(currentSpeed)
		em.lastChangeTime = time.Now()
		em.recommendation = "НАБОР ДАННЫХ... ⏳"
		LogInfo("Старт: T:%d S:%s", threads, FormatSpeed(float64(currentSpeed)))
	}
}

// getRecommendationShort возвращает короткую рекомендацию
func (em *EfficiencyMonitor) getRecommendationShort(speedDiff int32) string {
	if speedDiff > 50 {
		return "✅ ДОБАВИТЬ"
	} else if speedDiff > 20 {
		return "✅ ХОРОШО"
	} else if speedDiff > 0 {
		return "⚠️ СЛАБО"
	} else if speedDiff > -10 {
		return "🔴 ПРЕДЕЛ"
	} else {
		return "🔴 УБАВИТЬ"
	}
}

// GetGlobalEffMonitor возвращает глобальный монитор
func GetGlobalEffMonitor() *EfficiencyMonitor {
	if globalEffMonitor == nil {
		return InitEfficiencyMonitor()
	}
	return globalEffMonitor
}