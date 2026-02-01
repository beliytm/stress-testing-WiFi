package modules

import (
	"line/core"
	"sync/atomic"
	"time"
)

// 🧠 Умный автоматический оптимизатор потоков
type SmartOptimizer struct {
	enabled      atomic.Bool
	controlPanel *ControlPanel

	// История измерений
	lastSpeed        atomic.Uint64
	lastThreads      atomic.Int32
	measurementCount atomic.Int32

	// Состояние оптимизации
	consecutiveBad  atomic.Int32 // Сколько раз подряд было плохо
	consecutiveGood atomic.Int32 // Сколько раз подряд было хорошо
	isOptimized     atomic.Bool  // Достигнут ли оптимум

	// Конфигурация
	minThreads  int32
	maxThreads  int32
	initialStep int32 // Начальный шаг добавления
	currentStep atomic.Int32

	// Таймеры
	lastChangeTime time.Time
	stabilizeTime  time.Duration // Время ожидания после изменения
}

// NewSmartOptimizer создаёт умный оптимизатор
func NewSmartOptimizer(cp *ControlPanel, initialThreads int32) *SmartOptimizer {
	so := &SmartOptimizer{
		controlPanel:   cp,
		minThreads:     50,
		maxThreads:     2000,
		initialStep:    30, // Начинаем с +30 потоков
		lastChangeTime: time.Now(),
		stabilizeTime:  5 * time.Second, // Ждём 5 секунд после изменения
	}

	so.currentStep.Store(so.initialStep)
	so.lastThreads.Store(initialThreads)
	so.enabled.Store(false) // По умолчанию выключен

	return so
}

// Start запускает умную оптимизацию
func (so *SmartOptimizer) Start() {
	if so.enabled.Load() {
		return
	}

	so.enabled.Store(true)
	core.LogInfo("🧠 Умная оптимизация запущена")

	go so.optimizationLoop()
}

// Stop останавливает оптимизацию
func (so *SmartOptimizer) Stop() {
	so.enabled.Store(false)
	core.LogInfo("🧠 Умная оптимизация остановлена")
}

// IsEnabled проверяет включена ли оптимизация
func (so *SmartOptimizer) IsEnabled() bool {
	return so.enabled.Load()
}

// Toggle переключает режим
func (so *SmartOptimizer) Toggle() {
	if so.enabled.Load() {
		so.Stop()
	} else {
		so.Start()
	}
}

// optimizationLoop главный цикл оптимизации
func (so *SmartOptimizer) optimizationLoop() {
	ticker := time.NewTicker(2 * time.Second) // Проверяем каждые 2 секунды
	defer ticker.Stop()

	// Начальная задержка для стабилизации
	time.Sleep(10 * time.Second)

	for so.enabled.Load() {
		<-ticker.C

		// Если недавно были изменения - ждём стабилизации
		if time.Since(so.lastChangeTime) < so.stabilizeTime {
			continue
		}

		// Если уже оптимизировано - просто мониторим
		if so.isOptimized.Load() {
			so.monitorOptimal()
			continue
		}

		// Основная логика оптимизации
		so.optimizeThreads()
	}
}

// optimizeThreads умная оптимизация количества потоков
func (so *SmartOptimizer) optimizeThreads() {
	currentThreads := so.controlPanel.GetCurrentThreads()

	// Получаем текущую скорость из монитора эффективности
	effMonitor := core.GetGlobalEffMonitor()
	if effMonitor == nil {
		return
	}

	// Получаем данные о скорости из сетевого монитора
	netMonitor := core.GetGlobalNetMonitor()
	if netMonitor == nil {
		return
	}

	currentSpeed, _ := netMonitor.GetCurrentSpeed()
	lastSpeed := so.lastSpeed.Load()
	lastThreads := so.lastThreads.Load()

	// Первое измерение - просто сохраняем
	if lastSpeed == 0 || lastThreads == 0 {
		so.lastSpeed.Store(currentSpeed)
		so.lastThreads.Store(currentThreads)
		so.measurementCount.Add(1)
		return
	}

	// Вычисляем прирост скорости (в процентах)
	var speedGain float64
	if lastSpeed > 0 {
		speedGain = ((float64(currentSpeed) - float64(lastSpeed)) / float64(lastSpeed)) * 100
	}

	// Вычисляем эффективность на поток
	efficiency := effMonitor.GetEfficiency(currentThreads, currentSpeed)
	lastEfficiency := effMonitor.GetEfficiency(lastThreads, lastSpeed)

	var efficiencyChange float64
	if lastEfficiency > 0 {
		efficiencyChange = ((float64(efficiency) - float64(lastEfficiency)) / float64(lastEfficiency)) * 100
	}

	core.LogInfo("📊 Анализ: T:%d→%d | S:%s→%s | Прирост:%.1f%% | Эфф:%.1f%%",
		lastThreads, currentThreads,
		core.FormatSpeed(float64(lastSpeed)), core.FormatSpeed(float64(currentSpeed)),
		speedGain, efficiencyChange)

	// 🧠 УМНАЯ ЛОГИКА ПРИНЯТИЯ РЕШЕНИЙ

	// Ситуация 1: Отличный прирост (>30%) - агрессивно добавляем
	if speedGain > 30 {
		so.consecutiveGood.Add(1)
		so.consecutiveBad.Store(0)

		step := so.currentStep.Load()
		addThreads := step

		// Если несколько раз подряд хорошо - увеличиваем шаг
		if so.consecutiveGood.Load() >= 3 {
			addThreads = step * 2 // Удваиваем шаг
			core.LogInfo("🚀 Агрессивный режим: +%d потоков (было хорошо %d раз)", addThreads, so.consecutiveGood.Load())
		} else {
			core.LogInfo("✅ Хороший прирост: +%d потоков", addThreads)
		}

		so.addThreads(addThreads)
		return
	}

	// Ситуация 2: Хороший прирост (15-30%) - стандартное добавление
	if speedGain > 15 {
		so.consecutiveGood.Add(1)
		so.consecutiveBad.Store(0)

		step := so.currentStep.Load()
		core.LogInfo("✅ Стабильный рост: +%d потоков", step)
		so.addThreads(step)
		return
	}

	// Ситуация 3: Слабый прирост (5-15%) - осторожное добавление
	if speedGain > 5 {
		so.consecutiveGood.Store(0)
		so.consecutiveBad.Store(0)

		step := so.currentStep.Load() / 2 // Половина шага
		if step < 10 {
			step = 10
		}
		core.LogInfo("⚠️ Слабый прирост: +%d потоков (осторожно)", step)
		so.addThreads(step)
		return
	}

	// Ситуация 4: Минимальный прирост (0-5%) - почти предел
	if speedGain > 0 && speedGain <= 5 {
		so.consecutiveBad.Add(1)
		so.consecutiveGood.Store(0)

		// Если несколько раз подряд слабо - это предел
		if so.consecutiveBad.Load() >= 2 {
			core.LogInfo("🎯 ОПТИМУМ ДОСТИГНУТ! Потоков: %d, Скорость: %s",
				currentThreads, core.FormatSpeed(float64(currentSpeed)))
			so.isOptimized.Store(true)
			return
		}

		// Пробуем добавить минимально
		core.LogInfo("⚠️ Близко к пределу: +10 потоков (проверка)", 10)
		so.addThreads(10)
		return
	}

	// Ситуация 5: Падение скорости (<0%) - перебор!
	if speedGain <= 0 {
		so.consecutiveBad.Add(1)
		so.consecutiveGood.Store(0)

		removeThreads := so.currentStep.Load()

		core.LogInfo("🔴 ПЕРЕГРУЗ! Скорость упала на %.1f%%. Убираем %d потоков",
			speedGain, removeThreads)

		so.removeThreads(removeThreads)

		// После нескольких перегрузов - это точно предел
		if so.consecutiveBad.Load() >= 2 {
			core.LogInfo("🎯 ПРЕДЕЛ! Оптимально: %d потоков", currentThreads)
			so.isOptimized.Store(true)
		}
		return
	}

	// Ситуация 6: Эффективность на поток падает сильно (>20%)
	if efficiencyChange < -20 {
		core.LogInfo("📉 Эффективность упала на %.1f%%. Останавливаем рост", efficiencyChange)
		so.isOptimized.Store(true)
		return
	}
}

// monitorOptimal мониторинг в оптимальном режиме
func (so *SmartOptimizer) monitorOptimal() {
	netMonitor := core.GetGlobalNetMonitor()
	if netMonitor == nil {
		return
	}

	currentSpeed, _ := netMonitor.GetCurrentSpeed()
	lastSpeed := so.lastSpeed.Load()

	// Если скорость упала более чем на 20% - возможно условия изменились
	if lastSpeed > 0 {
		drop := ((float64(lastSpeed) - float64(currentSpeed)) / float64(lastSpeed)) * 100

		if drop > 20 {
			core.LogInfo("⚠️ Скорость упала на %.1f%%. Возобновляем оптимизацию", drop)
			so.isOptimized.Store(false)
			so.consecutiveBad.Store(0)
			so.consecutiveGood.Store(0)
		}
	}

	so.lastSpeed.Store(currentSpeed)
}

// addThreads добавляет потоки через панель управления
func (so *SmartOptimizer) addThreads(amount int32) {
	currentThreads := so.controlPanel.GetCurrentThreads()

	// Не превышаем максимум
	if currentThreads+amount > so.maxThreads {
		amount = so.maxThreads - currentThreads
	}

	if amount <= 0 {
		core.LogInfo("🔴 Достигнут максимум потоков: %d", so.maxThreads)
		so.isOptimized.Store(true)
		return
	}

	so.controlPanel.IncreaseThreads(int(amount))

	// Обновляем состояние
	netMonitor := core.GetGlobalNetMonitor()
	if netMonitor != nil {
		currentSpeed, _ := netMonitor.GetCurrentSpeed()
		so.lastSpeed.Store(currentSpeed)
	}
	so.lastThreads.Store(currentThreads)
	so.lastChangeTime = time.Now()

	// Увеличиваем счётчик измерений
	so.measurementCount.Add(1)
}

// removeThreads убирает потоки через панель управления
func (so *SmartOptimizer) removeThreads(amount int32) {
	currentThreads := so.controlPanel.GetCurrentThreads()

	// Не опускаемся ниже минимума
	if currentThreads-amount < so.minThreads {
		amount = currentThreads - so.minThreads
	}

	if amount <= 0 {
		return
	}

	so.controlPanel.DecreaseThreads(int(amount))

	// Обновляем состояние
	netMonitor := core.GetGlobalNetMonitor()
	if netMonitor != nil {
		currentSpeed, _ := netMonitor.GetCurrentSpeed()
		so.lastSpeed.Store(currentSpeed)
	}
	so.lastThreads.Store(currentThreads)
	so.lastChangeTime = time.Now()
}

// GetStatus возвращает текущий статус оптимизатора
func (so *SmartOptimizer) GetStatus() string {
	if !so.enabled.Load() {
		return "ВЫКЛЮЧЕН"
	}

	if so.isOptimized.Load() {
		return "🎯 ОПТИМУМ"
	}

	good := so.consecutiveGood.Load()
	bad := so.consecutiveBad.Load()

	if good > 0 {
		return "📈 РОСТ"
	}
	if bad > 0 {
		return "⚠️ ПРОВЕРКА"
	}

	return "🔍 АНАЛИЗ"
}

// GetMetrics возвращает метрики оптимизатора
func (so *SmartOptimizer) GetMetrics() (measurements, good, bad int32) {
	return so.measurementCount.Load(),
		so.consecutiveGood.Load(),
		so.consecutiveBad.Load()
}
